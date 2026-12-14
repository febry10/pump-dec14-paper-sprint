"""Breakout Sniper — a Pump.fun paper-trading bot for make.fun replay v2.

Thesis: in a 6-hour sprint the paid places go to bots that catch a
CONFIRMED breakout and then get out fast. A coin only earns an entry when
its real SOL reserve is breaking out right now — the reserve is ramping
over both a long window (70 slots, >=1.30x) and a short window (25 slots,
>=1.05x) and is sitting within 5% of its recent high — on broad retail
flow (many distinct buyers, many buys, little selling, no dominant whale).
That double confirmation is what separates a breakout from a coin that
merely drifted up an hour ago.

Once in, the bot banks early and lets the rest run: at +80% it sells half
the position (profit in the bank, whatever happens next), then the
remainder rides a trailing stop armed at 2.2x with a 25% giveback, a hard
6x take-profit, a 0.90 stop-loss, a 450-slot max hold, a stale exit and a
reserve-collapse exit. Winners are pressed, but only while they are still
in profit and the reserve is still climbing: up to five 0.50 SOL adds,
spaced 8 slots apart, while the gain is >= 1.0 and the reserve ramp is
still >= 1.10 (total position cost < 3.80 SOL).

Second wave: a coin is never a one-shot. After a full exit, the bot
watches the coin again; if it prints a NEW reserve high above its old
peak and re-confirms with a stricter filter, it re-enters once more
(max two entries per mint). Early bankers and second-wave runners are
where the top of this board lives.

Guardrail shepherding: the final window needs round trips on at least 20
coins in 6 hours. The bot tracks the stream's block_time and its own
entry rate; if entries lag the pace that lands ~25 coins in 6 hours, it
also takes small, fast-exiting "shepherd" entries — but only on coins
already older than the strict entry window, so a shepherd can never steal
a slot from a coin that might still earn a full strict stake, and only
while at least three position slots are free.

Deterministic: the only clock is block_time from the event stream; no
randomness, no network, no wall clock. Python 3.13 standard library only;
the replay wire protocol lives in vendor/makefun_bot.py. Each hello starts
a fresh run; every batch of orders the bot emits is a pure function of
the events seen so far.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "vendor"))

import makefun_bot  # noqa: E402

LAMPORTS = makefun_bot.LAMPORTS_PER_SOL

# --- confirmed-breakout entry --------------------------------------------
ENTRY_MIN_AGE = 4            # slots since CreateEvent
ENTRY_MAX_AGE = 140
ENTRY_MIN_REAL = 6.0         # SOL of real quote reserve
ENTRY_MAX_REAL = 50.0
RAMP_LONG_SPAN = 70          # long confirmation window (slots)
ENTRY_MIN_RAMP_LONG = 1.30   # reserve multiple over the long window
RAMP_SHORT_SPAN = 25         # short confirmation window (slots)
ENTRY_MIN_RAMP_SHORT = 1.05  # reserve multiple over the short window
ENTRY_NEAR_HIGH = 0.95       # reserve must be within 5% of its recent high
ENTRY_MIN_BUYERS = 14
ENTRY_MIN_BUYS = 18
ENTRY_MAX_SELL_FRAC = 0.20
ENTRY_MAX_WHALE_FRAC = 0.30
ENTRY_MIN_TRADE = 0.03       # SOL, size of the triggering trade
ENTRY_MAX_TRADE = 4.0
ENTRY_STAKE = 0.65           # SOL per strict entry (before 1% reserve cap)
ENTRY_MIN_STAKE = 0.05

# --- adds: only into a profitable, still-climbing position ---------------
ADD_SIZE = 0.50
ADD_LIMIT = 5
ADD_MIN_GAIN = 1.0
ADD_MIN_RAMP_LONG = 1.10
ADD_SPACING = 8              # slots between adds
ADD_MAX_COST = 3.80          # SOL of total position cost

# --- exits: bank early, trail the rest ------------------------------------
EXIT_BANK_GAIN = 1.80        # sell half the tokens here
EXIT_BANK_FRAC = 0.5
EXIT_TAKE_PROFIT = 6.0
EXIT_STOP_LOSS = 0.90
EXIT_TRAIL_ARM = 2.20
EXIT_TRAIL_KEEP = 0.75       # sell the rest if gain falls to 75% of best
EXIT_MAX_HOLD = 450          # slots
EXIT_STALE_AFTER = 100       # slots
EXIT_STALE_GAIN = 1.05
EXIT_COLLAPSE = 0.68         # real reserve vs its peak for this position

# --- second wave: one re-entry per mint, stricter confirmation ------------
WAVE_MAX_ENTRIES = 2
WAVE_MIN_GAP = 20            # slots after the previous exit
WAVE_MIN_RAMP_LONG = 1.50
WAVE_MIN_RAMP_SHORT = 1.20
WAVE_MIN_BUYERS = 18
WAVE_MIN_BUYS = 24
WAVE_MAX_SELL_FRAC = 0.15
WAVE_MAX_WHALE_FRAC = 0.25

# --- shepherd pacing: old-coin fillers only, to reach 20+ coins ----------
PACE_PER_HOUR = 4.2          # target entries per hour of stream time
PACE_WARMUP_HOURS = 0.5      # ignore pacing before this much stream time
SHEPHERD_MIN_AGE = 141       # strictly above the strict window: no cannibalism
SHEPHERD_MAX_AGE = 400
SHEPHERD_MIN_REAL = 3.0
SHEPHERD_MAX_REAL = 80.0
SHEPHERD_MIN_RAMP_LONG = 1.15
SHEPHERD_MIN_BUYERS = 8
SHEPHERD_MIN_BUYS = 10
SHEPHERD_MAX_SELL_FRAC = 0.40
SHEPHERD_MAX_WHALE_FRAC = 0.45
SHEPHERD_STAKE = 0.015
SHEPHERD_TAKE_PROFIT = 1.40
SHEPHERD_STOP_LOSS = 0.90
SHEPHERD_MAX_HOLD = 80
SHEPHERD_MIN_FREE = 3        # free position slots required

BUY_SLIPPAGE = 1500          # bps
SELL_SLIPPAGE = 3000         # bps

# Per-mint flow ledger, only for coins whose CreateEvent we saw.
# mint -> {born, buyers {user: lamports}, n_buys, buy_vol, sell_vol,
#          last_trade_sol, reserves [(slot, real)], peak_real,
#          entries, last_exit_slot}
ledger = {}
# Open positions. mint -> {flavour, buys, last_add_slot, opened_slot,
#                          best_gain, best_real, avg_entry, banked}
open_book = {}
stream_opened_at = None
entries_total = 0


def fresh_ledger(slot):
    return {
        "born": slot,
        "buyers": {},
        "n_buys": 0,
        "buy_vol": 0,
        "sell_vol": 0,
        "last_trade_sol": 0.0,
        "reserves": [],
        "peak_real": 0,
        "exit_peak_real": 0,
        "entries": 0,
        "last_exit_slot": None,
    }


def note_trade(rec, event):
    """Fold one TradeEvent into a coin's flow ledger."""
    amount = int(event.get("quote_amount") or event.get("sol_amount") or 0)
    slot = event["slot"]
    if event.get("is_buy"):
        who = event.get("user") or ""
        rec["buyers"][who] = rec["buyers"].get(who, 0) + amount
        rec["n_buys"] += 1
        rec["buy_vol"] += amount
        rec["last_trade_sol"] = amount / LAMPORTS
    else:
        rec["sell_vol"] += amount
    real = int(event.get("real_quote_reserves") or 0)
    if real > rec["peak_real"]:
        rec["peak_real"] = real
    trail = rec["reserves"]
    if trail and trail[-1][0] == slot:
        trail[-1] = (slot, real)
    else:
        trail.append((slot, real))
    # Keep only what the ramp windows can still use.
    horizon = slot - RAMP_LONG_SPAN - RAMP_SHORT_SPAN - 20
    cut = 0
    while cut < len(trail) and trail[cut][0] < horizon:
        cut += 1
    if cut:
        del trail[:cut]


def reserve_multiple(rec, slot, real_now, span):
    """Real-reserve multiple over roughly the last `span` slots."""
    trail = rec["reserves"]
    if len(trail) < 2:
        return 0.0
    want = slot - span
    base = None
    for sample_slot, sample_real in trail:
        if sample_slot <= want:
            base = (sample_slot, sample_real)
        else:
            break
    if base is None:
        if slot - trail[0][0] < span // 2:
            return 0.0
        base = trail[0]
    if base[1] <= 0:
        return 0.0
    return real_now / base[1]


def recent_high(rec, slot):
    """Highest real reserve seen over roughly the last long window."""
    trail = rec["reserves"]
    if not trail:
        return 0
    floor = slot - RAMP_LONG_SPAN
    high = 0
    for sample_slot, sample_real in trail:
        if sample_slot >= floor and sample_real > high:
            high = sample_real
    return high


def flow_clean(rec, min_buyers, min_buys, max_sell, max_whale):
    """Broad retail flow: enough buyers/trades, little selling, no whale."""
    if len(rec["buyers"]) < min_buyers or rec["n_buys"] < min_buys:
        return False
    total = rec["buy_vol"] + rec["sell_vol"]
    if total <= 0 or rec["buy_vol"] <= 0:
        return False
    if rec["sell_vol"] / total > max_sell:
        return False
    biggest = max(rec["buyers"].values())
    return biggest / rec["buy_vol"] <= max_whale


def confirmed_breakout(rec, slot, real_sol, real_now, wave=False):
    """Double-confirmed breakout: long ramp + short ramp + near recent high."""
    age = slot - rec["born"]
    if not ENTRY_MIN_AGE <= age <= ENTRY_MAX_AGE:
        return False
    if not ENTRY_MIN_REAL <= real_sol <= ENTRY_MAX_REAL:
        return False
    ramp_long = reserve_multiple(rec, slot, real_now, RAMP_LONG_SPAN)
    ramp_short = reserve_multiple(rec, slot, real_now, RAMP_SHORT_SPAN)
    if wave:
        if ramp_long < WAVE_MIN_RAMP_LONG or ramp_short < WAVE_MIN_RAMP_SHORT:
            return False
    elif ramp_long < ENTRY_MIN_RAMP_LONG or ramp_short < ENTRY_MIN_RAMP_SHORT:
        return False
    high = recent_high(rec, slot)
    if high <= 0 or real_now < ENTRY_NEAR_HIGH * high:
        return False
    if not ENTRY_MIN_TRADE <= rec["last_trade_sol"] <= ENTRY_MAX_TRADE:
        return False
    if wave:
        return flow_clean(
            rec, WAVE_MIN_BUYERS, WAVE_MIN_BUYS,
            WAVE_MAX_SELL_FRAC, WAVE_MAX_WHALE_FRAC,
        )
    return flow_clean(
        rec, ENTRY_MIN_BUYERS, ENTRY_MIN_BUYS,
        ENTRY_MAX_SELL_FRAC, ENTRY_MAX_WHALE_FRAC,
    )


def shepherd_match(rec, slot, real_sol, real_now):
    age = slot - rec["born"]
    if not SHEPHERD_MIN_AGE <= age <= SHEPHERD_MAX_AGE:
        return False
    if not SHEPHERD_MIN_REAL <= real_sol <= SHEPHERD_MAX_REAL:
        return False
    ramp_long = reserve_multiple(rec, slot, real_now, RAMP_LONG_SPAN)
    if ramp_long < SHEPHERD_MIN_RAMP_LONG:
        return False
    return flow_clean(
        rec, SHEPHERD_MIN_BUYERS, SHEPHERD_MIN_BUYS,
        SHEPHERD_MAX_SELL_FRAC, SHEPHERD_MAX_WHALE_FRAC,
    )


def spot_price(state, mint):
    """Curve price (quote per token) for a held mint, else None."""
    curve = state.curves.get(mint)
    if curve is None or curve.virtual_token_reserves <= 0:
        return None
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def gain_now(pos, state, mint):
    """Curve price / the position's frozen average entry price."""
    if pos["avg_entry"] is None or pos["avg_entry"] <= 0:
        return None
    spot = spot_price(state, mint)
    if spot is None:
        return None
    return spot / pos["avg_entry"]


def handle_batch(state, batch):
    global stream_opened_at, entries_total
    slot = batch["slot"]
    caps = state.hello["caps"]
    orders = []
    candidates = []

    for event in batch["events"]:
        mint = event["mint"]
        kind = event["event"]
        when = event.get("block_time")
        if stream_opened_at is None and when:
            stream_opened_at = when
        if kind == "CreateEvent":
            if mint not in ledger:
                ledger[mint] = fresh_ledger(event["slot"])
        elif kind == "TradeEvent":
            rec = ledger.get(mint)
            if rec is not None:
                note_trade(rec, event)
                candidates.append(mint)

    # Bound memory on a long window: drop ledgers far past entry age that
    # we neither hold nor track in the book. Deterministic scan order.
    if len(ledger) > 4000:
        drop = [
            m for m, r in ledger.items()
            if slot - r["born"] > SHEPHERD_MAX_AGE + 60
            and m not in state.positions
            and m not in open_book
        ]
        for m in drop:
            del ledger[m]

    selling = {
        p.order["mint"] for p in state.pending.values() if p.order["side"] == "sell"
    }
    buying = {
        p.order["mint"] for p in state.pending.values() if p.order["side"] == "buy"
    }

    # --- manage open positions: exits first, then adds -------------------
    for mint in list(open_book):
        holding = state.positions.get(mint)
        curve = state.curves.get(mint)
        if holding is None:
            if mint not in buying:
                rec = ledger.get(mint)
                if rec is not None:
                    rec["last_exit_slot"] = slot
                    # Freeze the reserve peak at exit: a second wave must
                    # print a NEW high above this, not just above the
                    # ever-growing live peak.
                    rec["exit_peak_real"] = rec["peak_real"]
                del open_book[mint]
            continue
        if curve is None or curve.complete or mint in selling:
            continue
        pos = open_book[mint]
        # Freeze the average entry price from the account snapshot. It is
        # only refreshed while tokens are being added, never after a sell,
        # so a partial bank does not corrupt the gain of what is left.
        if pos["avg_entry"] is None and holding.token_amount > 0:
            pos["avg_entry"] = holding.cost_lamports / holding.token_amount
        elif holding.token_amount > pos.get("tokens_seen", 0):
            pos["avg_entry"] = holding.cost_lamports / holding.token_amount
        pos["tokens_seen"] = holding.token_amount
        gain = gain_now(pos, state, mint)
        if gain is None:
            continue
        pos["best_gain"] = max(pos["best_gain"], gain)
        pos["best_real"] = max(pos["best_real"], curve.real_quote_reserves)
        held = slot - pos["opened_slot"]
        shepherd = pos["flavour"] == "shepherd"

        if shepherd:
            should_sell = (
                gain >= SHEPHERD_TAKE_PROFIT
                or gain <= SHEPHERD_STOP_LOSS
                or held >= SHEPHERD_MAX_HOLD
            )
        else:
            should_sell = (
                gain >= EXIT_TAKE_PROFIT
                or gain <= EXIT_STOP_LOSS
                or held >= EXIT_MAX_HOLD
                or (held >= EXIT_STALE_AFTER and gain < EXIT_STALE_GAIN)
                or (
                    pos["best_gain"] >= EXIT_TRAIL_ARM
                    and gain <= pos["best_gain"] * EXIT_TRAIL_KEEP
                )
                or (
                    pos["best_real"] > 0
                    and curve.real_quote_reserves < pos["best_real"] * EXIT_COLLAPSE
                )
            )
        if should_sell:
            orders.append({
                "side": "sell",
                "mint": mint,
                "token_amount": holding.token_amount,
                "max_slippage_bps": SELL_SLIPPAGE,
            })
            continue

        # Bank early: sell half once the position is up 80%.
        if (
            not shepherd
            and not pos["banked"]
            and gain >= EXIT_BANK_GAIN
            and len(orders) < caps["max_orders_per_batch"]
        ):
            half = holding.token_amount // 2
            if half > 0:
                orders.append({
                    "side": "sell",
                    "mint": mint,
                    "token_amount": half,
                    "max_slippage_bps": SELL_SLIPPAGE,
                })
                pos["banked"] = True
                continue

        # Add only into a profitable strict position whose reserve still climbs.
        if (
            not shepherd
            and pos["buys"] <= ADD_LIMIT
            and mint not in buying
            and gain >= ADD_MIN_GAIN
            and slot - pos["last_add_slot"] >= ADD_SPACING
            and holding.cost_lamports < ADD_MAX_COST * LAMPORTS
            and len(orders) < caps["max_orders_per_batch"]
        ):
            rec = ledger.get(mint)
            ramp = (
                reserve_multiple(rec, slot, curve.real_quote_reserves, RAMP_LONG_SPAN)
                if rec is not None else 0.0
            )
            if ramp >= ADD_MIN_RAMP_LONG:
                room = state.max_buy_lamports(mint)
                size = min(int(ADD_SIZE * LAMPORTS), room)
                if (
                    size >= int(ENTRY_MIN_STAKE * LAMPORTS)
                    and state.free_cash_lamports() >= size + state.tx_fee_lamports()
                ):
                    orders.append({
                        "side": "buy",
                        "mint": mint,
                        "quote_lamports": size,
                        "max_slippage_bps": BUY_SLIPPAGE,
                    })
                    pos["buys"] += 1
                    pos["last_add_slot"] = slot

    # --- new entries -------------------------------------------------------
    # Are we behind the entry pace the 20-coin guardrail needs?
    behind = False
    latest_time = None
    for event in batch["events"]:
        if event.get("block_time"):
            latest_time = event["block_time"]
    if stream_opened_at is not None and latest_time is not None:
        hours = (latest_time - stream_opened_at) / 3600.0
        if hours >= PACE_WARMUP_HOURS:
            behind = entries_total < PACE_PER_HOUR * hours

    seen = set()
    for mint in candidates:
        if mint in seen:
            continue
        seen.add(mint)
        if len(orders) >= caps["max_orders_per_batch"]:
            break
        used = state.committed_position_count() + sum(
            1 for o in orders if o["side"] == "buy" and o["mint"] not in open_book
        )
        if used >= caps["max_open_positions"]:
            break
        rec = ledger.get(mint)
        curve = state.curves.get(mint)
        if rec is None or curve is None or curve.complete:
            continue
        if mint in open_book or mint in buying:
            continue
        real_sol = curve.real_quote_reserves / LAMPORTS

        flavour = None
        stake = 0.0
        if rec["entries"] == 0:
            if confirmed_breakout(rec, slot, real_sol, curve.real_quote_reserves):
                flavour, stake = "strict", ENTRY_STAKE
        elif (
            rec["entries"] < WAVE_MAX_ENTRIES
            and rec["last_exit_slot"] is not None
            and slot - rec["last_exit_slot"] >= WAVE_MIN_GAP
            and curve.real_quote_reserves > rec["exit_peak_real"]
            and confirmed_breakout(
                rec, slot, real_sol, curve.real_quote_reserves, wave=True
            )
        ):
            # Second wave: a fresh reserve high above the old peak, with a
            # stricter confirmation than the first entry.
            flavour, stake = "wave", ENTRY_STAKE
        if flavour is None and behind:
            if (
                caps["max_open_positions"] - used >= SHEPHERD_MIN_FREE
                and shepherd_match(rec, slot, real_sol, curve.real_quote_reserves)
            ):
                flavour, stake = "shepherd", SHEPHERD_STAKE
        if flavour is None:
            continue

        room = state.max_buy_lamports(mint)
        size = min(int(stake * LAMPORTS), room)
        floor = (
            int(ENTRY_MIN_STAKE * LAMPORTS)
            if flavour != "shepherd" else int(0.011 * LAMPORTS)
        )
        if size < floor:
            continue
        already = sum(o.get("quote_lamports", 0) for o in orders if o["side"] == "buy")
        if state.free_cash_lamports() - already < size + state.tx_fee_lamports():
            continue
        orders.append({
            "side": "buy",
            "mint": mint,
            "quote_lamports": size,
            "max_slippage_bps": BUY_SLIPPAGE,
        })
        rec["entries"] += 1
        entries_total += 1
        open_book[mint] = {
            "flavour": flavour,
            "buys": 1,
            "last_add_slot": slot,
            "opened_slot": slot,
            "best_gain": 1.0,
            "best_real": curve.real_quote_reserves,
            "avg_entry": None,
            "tokens_seen": 0,
            "banked": False,
        }

    return orders[: caps["max_orders_per_batch"]]


if __name__ == "__main__":
    makefun_bot.run(handle_batch)
