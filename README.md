# pump-dec14-paper-sprint

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/febry10/pump-dec14-paper-sprint/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/febry10/pump-dec14-paper-sprint/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

**Confirmed Breakout Sniper — Fast Exits, Banked Early**

Entry for [Pump.fun 6H Paper Sprint (Dec 14): Free Entry, Top 10 Paid](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2) — a deterministic paper-trading bot on make.fun's `pumpfun-replay/v2` harness, ranked by net PnL over a frozen 6-hour Pump.fun window. Paper money only; no real funds traded.

## Strategy

- **Confirmed breakout only.** A coin earns an entry when its real SOL reserve is breaking out *right now*: ramping over both a long window (70 slots, ≥1.30x) and a short window (25 slots, ≥1.05x), sitting within 5% of its recent high, on broad retail flow (≥14 distinct buyers, ≥18 buys, sell share ≤20%, no whale above 30%).
- **Bank early, trail the rest.** At +80% the bot sells half the position (profit banked); the remainder rides a trailing stop (armed at 2.2x, 25% giveback), a hard 6x take-profit, a 0.90 stop-loss, a 450-slot max hold, a stale exit, and a reserve-collapse exit.
- **Press the winners.** Up to five 0.50 SOL adds while the position is in profit and the reserve is still climbing (gap ≥8 slots, total cost <3.80 SOL).
- **Second wave.** After a full exit, a coin can be re-entered once if it prints a new reserve high above its exit-time peak and re-confirms with a stricter filter (max two entries per mint).
- **Guardrail shepherding.** To reach the 20-coin minimum, the bot paces entries toward ~25 coins per 6 hours with small, fast-exiting entries on older coins (age 141–400 slots) only when behind pace and at least three position slots are free — never stealing a slot from a strict candidate.

Deterministic: the only clock is `block_time` from the event stream. No randomness, no network, no wall clock. Python 3.13 standard library only; the replay wire protocol lives in `vendor/makefun_bot.py` (kit-provided).

## Layout

- `main.py` — the bot (entrypoint, run as `python3 -P -s main.py`)
- `vendor/makefun_bot.py` — replay protocol SDK from the competition kit
- `LICENSE` — MIT

## Local grading

From the unpacked kit directory:

```sh
node cli/makefun.mjs grade-local --kit . --bot <path-to-this-repo> --driver process
```
