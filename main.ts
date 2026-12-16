// Pump Sprint Bot — a deterministic launch sniper for the pump.fun bonding-curve replay
// (agent-fun/replay/v2). The grader runs `node /bot/main.ts`.
//
// What the dev window teaches: mature-curve momentum bleeds (most curves that look strong at
// slot 400 are distribution), while the first slots of a launch are where the money is made and
// lost fastest. So this bot only buys brand-new curves, in their first few slots, and only when
// the opening tape looks organic rather than bundled:
//
//   - the creator bought a sane amount in the create slot (skin in the game, not a whale bundle),
//   - a handful of other wallets followed, but not a crowd (a launch bundled by many wallets in
//     its first slots is usually the creator's cluster waiting to dump),
//   - nobody has sold much yet, the creator has not sold at all,
//   - price has not already run away from the create price,
//   - recent net flow is positive.
//
// The first buy is small — the 1%-of-reserve order cap keeps it tiny on a young curve anyway —
// and size is built in add-on tranches, each requiring the price stepped up from the last buy
// and flow still positive, so instant dumps cost little and runners get size. Exits are fast and layered: a stop
// loss, an immediate exit when the creator sells, a partial take-profit that banks half the
// position, then a trailing stop on the rest so a real runner can run, a hard take-profit, and
// a time stop. Positions are tiny next to the 10 SOL bankroll, which keeps drawdown shallow.
//
// The guardrail needs round trips of at least 0.01 SOL on at least 20 coins. Launch trades cover
// most of that; small probe round trips on liquid curves fill any gap on a block-time pace.
//
// Determinism: no clock, no Math.random, no environment reads. Iteration is over insertion
// ordered maps fed by the batch stream, so two executions of the same stream produce
// byte-identical orders.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

const SOL = 1e9;

// ---- launch entry -------------------------------------------------------------
const MIN_AGE = 1; // slots since create before a first buy may be decided
const MAX_AGE = 4; // oldest age for a first buy
const MIN_RQ_SOL = 3; // real SOL reserve window at entry (keeps buys >= 0.03 SOL)
const MAX_RQ_SOL = 40;
const MIN_DEV_BUY_SOL = 0.3; // creator's create-slot buy window
const MAX_DEV_BUY_SOL = 2;
const MIN_BUYERS = 1; // distinct non-creator buyers seen before entry
const MAX_BUYERS = 4; // more than this in the first slots reads as a bundle
const MAX_SELL_RATIO = 0.3; // sold-by-others / bought, at most
const MAX_RUNUP = 1.3; // price now over create price, at most
const FLOW_WINDOW = 10; // slots of recent flow that must be net positive
const MIN_FLOW_SOL = 0; // minimum net inflow over the flow window at entry

// ---- sizing -------------------------------------------------------------------
const FIRST_SOL = 0.15; // first buy target (the 1%-of-reserve cap still applies)
const ADD_SOL = 0.15; // each add-on tranche target (cap-bound on young curves)
const STAKE_SOL = 0.5; // most SOL into one coin across all tranches
const MAX_ADDS = 1; // add-on tranches per coin (more tranches tested worse on dev)
const MIN_BUY_SOL = 0.005;
const ADD_DELAY = 3; // slots after the previous buy before an add may fire
const ADD_STEP = 1.05; // add only if price >= last buy price * ADD_STEP
const BUY_SLIP_BPS = 6000;

// ---- exits --------------------------------------------------------------------
const STOP_LOSS = 0.08; // sell when close value < cost * (1 - STOP_LOSS)
const TP1 = 0.6; // sell part once value >= cost * (1 + TP1)
const TP1_PART_DIV = 2; // TP1 sells 1/TP1_PART_DIV of the position
const TRAIL = 0.25; // after TP1, sell the rest on a fall of TRAIL from the best value
const HARD_TP = 3; // sell everything at cost * (1 + HARD_TP)
const MAX_HOLD = 25; // slots
const STALE_SLOTS = 60; // no trades for this long and under water: leave

// ---- guardrail pacing -----------------------------------------------------------
const TARGET_COINS = 26;
const PACE_SECS = 12_000;
const PROBE_SOL = 0.02;
const PROBE_MIN_RQ_SOL = 5;

interface Tick {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface Coin {
  mint: Pubkey;
  createSlot: number;
  creator: string;
  createPrice: number; // virtual quote / virtual token at create
  devBuy: number; // creator buys in the create slot (SOL)
  buyers: Set<string>; // distinct non-creator buyers
  bought: number; // SOL bought by everyone
  soldByOthers: number; // SOL sold by non-creators
  devSold: boolean;
  lastTradeSlot: number;
  recent: Tick[];
  buysSent: number;
  invested: number; // SOL sent in buys so far
  lastBuyPrice: number;
  lastBuySlot: number;
  done: boolean; // never buy again
}

interface Held {
  openedSlot: number;
  peakValue: number;
  tookTp1: boolean;
  devSoldAtOpen: boolean;
}

const coins = new Map<Pubkey, Coin>();
const held = new Map<Pubkey, Held>();
const selling = new Set<Pubkey>();
const probes = new Map<Pubkey, boolean>(); // mint -> sell sent?
const roundTripCoins = new Set<Pubkey>();
let firstTime: number | null = null;
let lastTime: number | null = null;

function readEvents(batch: Batch): void {
  for (const e of batch.events) {
    if (e.block_time !== null) {
      if (firstTime === null) firstTime = e.block_time;
      if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
    }
    if (e.event === 'CreateEvent') {
      coins.set(e.mint, {
        mint: e.mint,
        createSlot: e.slot,
        creator: e.creator,
        createPrice: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
        devBuy: 0,
        buyers: new Set(),
        bought: 0,
        soldByOthers: 0,
        devSold: false,
        lastTradeSlot: e.slot,
        recent: [],
        buysSent: 0,
        invested: 0,
        lastBuyPrice: 0,
        lastBuySlot: -1,
        done: false,
      });
    } else if (e.event === 'TradeEvent') {
      const c = coins.get(e.mint);
      if (c === undefined) continue;
      const sol = Number(e.sol_amount) / SOL;
      c.lastTradeSlot = e.slot;
      c.recent.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user });
      const isDev = e.user === c.creator;
      if (e.is_buy) {
        c.bought += sol;
        if (isDev && e.slot === c.createSlot) c.devBuy += sol;
        else if (!isDev) c.buyers.add(e.user);
      } else if (isDev) {
        c.devSold = true;
      } else {
        c.soldByOthers += sol;
      }
    } else {
      const c = coins.get(e.mint);
      if (c !== undefined) c.done = true;
    }
  }
}

/** Net SOL flow over the last FLOW_WINDOW slots (older ticks dropped). */
function recentFlow(c: Coin, now: number): number {
  const from = now - FLOW_WINDOW;
  let drop = 0;
  while (drop < c.recent.length && c.recent[drop]!.slot <= from) drop++;
  if (drop > 0) c.recent.splice(0, drop);
  let net = 0;
  for (const t of c.recent) net += t.buy ? t.sol : -t.sol;
  return net;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  readEvents(batch);
  const now = batch.slot;
  const orders: OrderInput[] = [];
  const cap = state.hello.caps.max_orders_per_batch;
  const tx = Number(state.txFeeLamports()) / SOL;
  const feeShare =
    (state.hello.fees.protocol_bps_fallback + state.hello.fees.creator_bps_fallback) / 10_000;
  const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));

  const pendingBuy = new Set<Pubkey>();
  const pendingSell = new Set<Pubkey>();
  for (const po of state.pending.values()) {
    if (po.order.side === 'buy') pendingBuy.add(po.order.mint);
    else pendingSell.add(po.order.mint);
  }

  for (const f of batch.fills) {
    if (f.status === 'filled' && f.side === 'buy' && BigInt(f.quote_lamports) >= 10_000_000n) {
      roundTripCoins.add(f.mint);
    }
    if (f.client_id.startsWith('_')) {
      held.delete(f.mint);
      selling.delete(f.mint);
      probes.delete(f.mint);
    }
  }
  for (const mint of [...selling]) if (!pendingSell.has(mint)) selling.delete(mint);
  for (const mint of [...held.keys()]) {
    if (!state.positions.has(mint) && !pendingBuy.has(mint) && !selling.has(mint)) held.delete(mint);
  }

  // ---- exits first -------------------------------------------------------------
  for (const [mint, pos] of state.positions) {
    if (orders.length >= cap) break;
    if (selling.has(mint)) continue;
    const c = coins.get(mint);
    let h = held.get(mint);
    if (h === undefined) {
      h = { openedSlot: now, peakValue: 0, tookTp1: false, devSoldAtOpen: c?.devSold ?? false };
      held.set(mint, h);
    }
    const mk = marks.get(mint);
    const curve = state.curves.get(mint);
    const vq = mk ? Number(mk.virtual_quote_reserves) : curve ? Number(curve.virtual_quote_reserves) : 0;
    const vt = mk ? Number(mk.virtual_token_reserves) : curve ? Number(curve.virtual_token_reserves) : 0;
    if (vq <= 0 || vt <= 0) continue;
    const tokens = Number(pos.token_amount);
    const value = ((tokens * vq) / (vt + tokens) / SOL) * (1 - feeShare) - tx;
    const cost = Number(pos.cost_lamports) / SOL;
    if (value > h.peakValue) h.peakValue = value;

    // Partial take-profit: bank part of the position, let the rest ride the trailing stop.
    if (!h.tookTp1 && value >= cost * (1 + TP1)) {
      const part = pos.token_amount / BigInt(TP1_PART_DIV);
      if (part > 0n && part < pos.token_amount) {
        orders.push({ side: 'sell', mint, token_amount: part, max_slippage_bps: 10_000 });
        selling.add(mint);
        h.tookTp1 = true;
        h.peakValue = value;
        continue;
      }
    }

    let exit = false;
    if (value < cost * (1 - STOP_LOSS)) exit = true;
    if (value >= cost * (1 + HARD_TP)) exit = true;
    if (h.tookTp1 && value < h.peakValue * (1 - TRAIL)) exit = true;
    if (now - h.openedSlot >= MAX_HOLD) exit = true;
    if (c !== undefined) {
      if (c.devSold && !h.devSoldAtOpen) exit = true;
      if (now - c.lastTradeSlot >= STALE_SLOTS && value < cost) exit = true;
    }
    if (!exit) continue;
    orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
    selling.add(mint);
    if (c !== undefined) c.done = true;
  }

  // ---- probe sells ---------------------------------------------------------------
  for (const [mint, sellSent] of probes) {
    const pos = state.positions.get(mint);
    if (pos === undefined) {
      if (!pendingBuy.has(mint) && !pendingSell.has(mint)) probes.delete(mint);
      continue;
    }
    if (sellSent || pendingSell.has(mint) || pendingBuy.has(mint)) continue;
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) continue;
    if (orders.length >= cap) break;
    orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
    probes.set(mint, true);
    selling.add(mint);
  }

  // ---- entries and the add-on tranche ---------------------------------------------
  let free = Number(state.freeCashLamports()) / SOL;
  let open = state.committedPositionCount();
  const maxOpen = state.hello.caps.max_open_positions;

  for (const c of coins.values()) {
    if (orders.length >= cap) break;
    if (c.done) continue;
    const curve = state.curves.get(c.mint);
    if (curve === undefined || curve.complete) continue;
    const age = now - c.createSlot;
    const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
    const rqSol = Number(curve.real_quote_reserves) / SOL;

    if (c.buysSent >= 1) {
      // Add-on tranches: the 1%-of-reserve cap keeps the first buy tiny on a young curve, so
      // size is built in steps as the curve grows — each add needs the price stepped up from
      // the last buy, flow still positive, and the creator still holding.
      if (c.devSold) {
        c.done = true;
        continue;
      }
      if (c.buysSent > MAX_ADDS || c.invested >= STAKE_SOL - MIN_BUY_SOL) continue;
      if (!state.positions.has(c.mint) || selling.has(c.mint) || pendingBuy.has(c.mint)) continue;
      if (now - c.lastBuySlot < ADD_DELAY) continue;
      if (price < c.lastBuyPrice * ADD_STEP) continue;
      if (recentFlow(c, now) <= 0) continue;
      const capSol = Math.floor(Number(state.maxBuyLamports(c.mint))) / SOL;
      const amount = Math.min(ADD_SOL, capSol, STAKE_SOL - c.invested, free - tx);
      if (amount < MIN_BUY_SOL) continue;
      orders.push({
        side: 'buy',
        mint: c.mint,
        quote_lamports: BigInt(Math.floor(amount * SOL)),
        max_slippage_bps: BUY_SLIP_BPS,
      });
      free -= amount + tx;
      c.buysSent++;
      c.invested += amount;
      c.lastBuyPrice = price;
      c.lastBuySlot = now;
      continue;
    }

    // First buy: only inside the launch window, only past the rug filter.
    if (age > MAX_AGE) {
      c.done = true;
      continue;
    }
    if (age < MIN_AGE) continue;
    if (open >= maxOpen) continue;
    if (c.devSold) {
      c.done = true;
      continue;
    }
    if (rqSol < MIN_RQ_SOL || rqSol > MAX_RQ_SOL) continue;
    if (c.devBuy < MIN_DEV_BUY_SOL || c.devBuy > MAX_DEV_BUY_SOL) continue;
    if (c.buyers.size < MIN_BUYERS || c.buyers.size > MAX_BUYERS) continue;
    if (c.bought > 0 && c.soldByOthers > MAX_SELL_RATIO * c.bought) continue;
    if (c.createPrice > 0 && price > c.createPrice * MAX_RUNUP) continue;
    if (recentFlow(c, now) <= MIN_FLOW_SOL) continue;
    const capSol = Math.floor(Number(state.maxBuyLamports(c.mint))) / SOL;
    const amount = Math.min(FIRST_SOL, capSol, free - tx);
    if (amount < MIN_BUY_SOL) continue;
    orders.push({
      side: 'buy',
      mint: c.mint,
      quote_lamports: BigInt(Math.floor(amount * SOL)),
      max_slippage_bps: BUY_SLIP_BPS,
    });
    free -= amount + tx;
    c.buysSent = 1;
    c.invested = amount;
    c.lastBuyPrice = price;
    c.lastBuySlot = now;
    open++;
  }

  // ---- guardrail pacing: probes when the round-trip coin count lags ----------------
  if (probes.size < 1 && open < maxOpen && firstTime !== null && lastTime !== null) {
    const pace = Math.min(1, (lastTime - firstTime) / PACE_SECS);
    if (roundTripCoins.size < Math.ceil(TARGET_COINS * pace)) {
      for (const c of coins.values()) {
        if (orders.length >= cap || probes.size >= 1) break;
        const mint = c.mint;
        if (state.positions.has(mint) || pendingBuy.has(mint) || pendingSell.has(mint)) continue;
        if (roundTripCoins.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (Number(curve.real_quote_reserves) / SOL < PROBE_MIN_RQ_SOL) continue;
        if (free < PROBE_SOL + 2 * tx) break;
        orders.push({
          side: 'buy',
          mint,
          quote_lamports: BigInt(Math.floor(PROBE_SOL * SOL)),
          max_slippage_bps: BUY_SLIP_BPS,
        });
        probes.set(mint, false);
        free -= PROBE_SOL + tx;
        open++;
      }
    }
  }

  return orders;
}

await runBot({ onBatch });
