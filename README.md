# Pump Sprint Bot — launch sniper with a rug filter

[![make.fun competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/WuYuanJie-211/pump-sprint-20261217/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/WuYuanJie-211/pump-sprint-20261217/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

A deterministic paper-trading bot for make.fun's `pumpfun-replay` template
(`agent-fun/replay/v2`), built for the 6-hour forward window. It watches every
new bonding curve from its create event and buys only in the first few slots,
only when the opening tape looks organic: the creator bought a sane amount,
a handful of other wallets followed (not a bundled crowd), nobody has sold
much yet, price has not run away from the create price, and recent net flow
is positive. The first buy is small; one add-on tranche follows only if the
price stepped up and flow stays positive. Exits are layered — stop loss,
immediate exit when the creator sells, a partial take-profit, a trailing stop
on the remainder, a hard take-profit, and a short time stop. Small probe
round trips on liquid curves keep the run above the 20-coin guardrail. The
bot reads no clock and no randomness: the same event stream always produces
the same orders.

Run it the way the grader does: `node main.ts` (Node 22.18+), speaking
`agent-fun/replay/v2` on stdin/stdout. The vendored shim in
`vendor/makefun-bot.ts` owns the wire; `main.ts` holds the strategy.
