#!/usr/bin/env python3
"""
Backtest for strategy.py on 1-minute NIFTY candles.

    python3 strategy_backtest.py DATA [--from 2017-01-01] [--to 2026-12-31]
                                 [--setups orb,pullback,level_break] [--lots 1]
                                 [--options OPTION_DIR] [--market SENSEX] [--zone-room]

DATA holds CSV files (searched recursively) with the columns Timestamp
(IST), Open, High, Low, Close, for example a clone of
https://github.com/technovusin/nifty50-historical-data

It calls the same strategy.analyze() as the live bot. A trade enters at the
open of the minute after the signal candle closes, buys the at-the-money
option of the nearest weekly expiry, and leaves by the bot's rules: stop,
target, stop to cost at 1R, trail by 1R, or 15:20. If a minute touches both the
stop and the target, the stop is assumed to have come first.

With --options, trades are priced from REAL 1-minute option candles (last traded
prices): one parquet file per expiry named YYYY-MM-DD.parquet, as in the NIFTY
folder of https://huggingface.co/datasets/thetrademarkk/india-index-options-1m
(non-commercial licence; needs pandas and pyarrow). Trades whose contract has no
candle at the entry minute are skipped and counted.

Without it, option prices are ESTIMATED with Black-Scholes from recent index
volatility, which misses volatility jumps. Neither shows the live bid-ask spread
or missed fills, so 0.5% slippage is charged each way.
"""

import argparse
import csv
import math
from collections import defaultdict
from datetime import date, datetime
from functools import lru_cache
from multiprocessing import Pool
from pathlib import Path

import strategy

EXIT_MIN = 15 * 60 + 20
SLIPPAGE = 0.005           # each way, of premium, at least 0.10
STT_SELL = 0.0015
EXCHANGE = 0.0003553
GST = 0.18
STAMP_BUY = 0.00003
MARKETS = {"NIFTY": (50, 65), "SENSEX": (100, 20)}    # strike step, today's lot (used for every year)
STEP, LOT = MARKETS["NIFTY"]


def set_market(name: str) -> None:
    global STEP, LOT
    STEP, LOT = MARKETS[name]

TUESDAY_EXPIRY_FROM = date(2025, 9, 1)


def load(folder: str) -> list:
    """[(date, [(minute, o, h, l, c), ...])], normal full sessions only."""
    days = defaultdict(dict)
    for path in sorted(Path(folder).rglob("*1min*.csv")):
        with open(path, newline="") as fh:
            for row in csv.DictReader(fh):
                ts = datetime.fromisoformat(row["Timestamp"])
                m = ts.hour * 60 + ts.minute
                if strategy.SESSION_START <= m < 15 * 60 + 30:
                    days[ts.date()][m] = tuple(float(row[k]) for k in ("Open", "High", "Low", "Close"))
    return [(d, [(m, *days[d][m]) for m in sorted(days[d])]) for d in sorted(days) if len(days[d]) >= 360]


def load_parquet(path: str) -> list:
    """Same as load(), from an index file of the option dataset, such as index/SENSEX.parquet."""
    import pandas as pd
    d = pd.read_parquet(path)
    d["m"] = d["timestamp"].dt.hour * 60 + d["timestamp"].dt.minute
    d = d[(d["m"] >= strategy.SESSION_START) & (d["m"] < 15 * 60 + 30)].drop_duplicates("timestamp")
    out = []
    for day, g in d.sort_values("timestamp").groupby("trading_day"):
        if len(g) >= 360:
            out.append((date.fromisoformat(day), list(zip(*(g[k].tolist() for k in ("m", "open", "high", "low", "close"))))))
    return out


def five_minute(minutes: list) -> list:
    out = []
    for m, o, h, l, c in minutes:
        start = m - m % strategy.BAR_MIN
        if out and out[-1]["m"] == start:
            b = out[-1]
            b["h"], b["l"], b["c"] = max(b["h"], h), min(b["l"], l), c
        else:
            out.append({"m": start, "o": o, "h": h, "l": l, "c": c})
    return out


def minutes_to_expiry(day: date, minute: int) -> int:
    weekday = 1 if day >= TUESDAY_EXPIRY_FROM else 3
    return max(1, (weekday - day.weekday()) % 7 * 1440 + 15 * 60 + 30 - minute)


def estimate_vol(closes: list) -> float:
    r = [math.log(b / a) for a, b in zip(closes[-61:], closes[-60:])]
    w = [0.94 ** i for i in range(len(r))][::-1]
    return math.sqrt(sum(x * x * k for x, k in zip(r, w)) / sum(w) * 252)


@lru_cache(maxsize=2)
def _expiry_file(path: str):
    import pandas as pd
    d = pd.read_parquet(path, columns=["timestamp", "open", "high", "low", "close", "trading_day",
                                       "strike", "option_type"])
    d["m"] = d["timestamp"].dt.hour * 60 + d["timestamp"].dt.minute
    return {k: g for k, g in d.groupby("trading_day")}


def real_candles(folder: str, day: date, strike: int, side: str) -> tuple:
    """(expiry date, {minute: (o, h, l, c)}) for the nearest expiry."""
    for path in sorted(Path(folder).glob("*.parquet")):
        expiry = date.fromisoformat(path.stem)
        if expiry < day:
            continue
        if (expiry - day).days > 7:
            break
        g = _expiry_file(str(path)).get(day.isoformat())
        if g is None:
            break
        g = g[(g["strike"] == strike) & (g["option_type"] == side)]
        return expiry, {int(m): (o, h, l, c) for m, o, h, l, c in
                        zip(g["m"], g["open"], g["high"], g["low"], g["close"])}
    return None, {}


def trade(day: date, minutes: list, sig: dict, vol: float, options: str | None = None,
          wallet: float = 0) -> dict | None:
    i = next((j for j, x in enumerate(minutes) if x[0] >= sig["features"]["minute"]), None)
    if i is None:
        return None
    side = "CE" if sig["action"] == "BUY_CE" else "PE"
    up = side == "CE"
    spot = minutes[i][1]
    strike = round(spot / STEP) * STEP
    if wallet:      # like the bot: the strike closest to the money that one lot can afford
        for step in range(60):
            k = strike + (STEP if up else -STEP) * step
            _, quotes = real_candles(options, day, k, side)
            q = quotes.get(minutes[i][0])
            if q and q[0] * LOT <= wallet * 0.95:
                strike = k
                break
        else:
            return {"skipped": True, "exit_min": minutes[i][0]}

    start = minutes[i][0]
    to_expiry = minutes_to_expiry(day, start)
    if options:
        expiry, quotes = real_candles(options, day, strike, side)
        if start not in quotes:
            return {"skipped": True, "exit_min": start}
        to_expiry = (expiry - day).days * 1440 + 15 * 60 + 30 - start
        path = [(m, *quotes[m]) for m in sorted(quotes) if m >= start]
    else:
        def price(s, m):
            return strategy.option_price(s, strike, minutes_to_expiry(day, m) / (365 * 1440), vol, side)
        path = [(m, price(o, m), price(h if up else l, m), price(l if up else h, m), price(c, m))
                for m, o, h, l, c in minutes[i:]]

    mid = path[0][1]
    exits = strategy.premium_exits(spot, strike, mid, side, to_expiry, sig["stop_points"], sig["target_points"])
    stop, target = mid * (1 - exits["sl_pct"] / 100), mid * (1 + exits["tp_pct"] / 100)
    risk, best, out, how = mid - stop, mid, None, "time"
    for m, opened, high, low, last in path:
        if m >= EXIT_MIN:
            out = opened
            break
        if low <= stop:
            out, how = min(stop, opened), "stop"
            break
        if high >= target:
            out, how = max(target, opened), "target"
            break
        best = max(best, high)
        if best - mid >= risk:
            stop = max(stop, mid, best - risk)
    if out is None:
        out = last
    buy = mid + max(0.10, mid * SLIPPAGE)
    sell = max(0.05, out - max(0.10, out * SLIPPAGE))
    charges = STT_SELL * sell + EXCHANGE * (1 + GST) * (buy + sell) + STAMP_BUY * buy
    return {"day": day, "setup": sig["setup"], "side": side, "day_type": sig["day_type"], "exit": how,
            "exit_min": m, "premium": buy, "points": sell - buy - charges, "ret": (sell - buy - charges) / buy,
            "gross": out / mid - 1, "expiry_day": to_expiry < 1440, "sl_pct": exits["sl_pct"],
            "otm": abs(strike - round(spot / STEP) * STEP)}


def run_day(job: tuple) -> tuple:
    day, minutes, history, vol, params, options, wallet = job
    ctx = strategy.build_context(history)
    bars, trades, free, noon, skipped = five_minute(minutes), [], 0, None, 0
    for i in range(2, len(bars) + 1):
        end = bars[i - 1]["m"] + strategy.BAR_MIN
        if end > params.last_entry_min:
            break
        if end < free or len(trades) >= params.max_trades_per_day:
            if end != 720:
                continue
        sig = strategy.analyze(bars[:i], ctx, params)
        if end == 720:
            noon = sig["day_type"]
        if sig["action"] != "WAIT" and end >= free and len(trades) < params.max_trades_per_day:
            t = trade(day, minutes, sig, vol, options, wallet)
            if t and t.get("skipped"):
                skipped += 1
            elif t:
                trades.append(t)
                free = t["exit_min"] + 1
    return day, noon, trades, skipped


def backtest(data: list, params, start: date, end: date, options: str | None = None,
             wallet: float = 0, market: str = "NIFTY") -> list:
    set_market(market)
    bars = [five_minute(m) for _, m in data]
    closes = [m[-1][4] for _, m in data]
    jobs = []
    for i in range(20, len(data)):
        day, minutes = data[i]
        if start <= day <= end:
            vol = 0.05 + 0.9 * estimate_vol(closes[:i])
            if minutes_to_expiry(day, 555) < 1440:
                vol *= 1.7        # real expiry-day options carry much higher volatility
            jobs.append((day, minutes, bars[i - 14:i] if i >= 14 else bars[:i], vol, params, options, wallet))
    with Pool(initializer=set_market, initargs=(market,)) as pool:
        return pool.map(run_day, jobs, chunksize=20)


def report(results: list, lots: int) -> None:
    trades = [t for _, _, ts, _ in results for t in ts]
    if not trades:
        print("no trades")
        return
    qty = lots * LOT

    def line(name, ts):
        if not ts:
            return
        r = [t["ret"] for t in ts]
        mean = sum(r) / len(r)
        sd = math.sqrt(sum((x - mean) ** 2 for x in r) / max(1, len(r) - 1))
        print(f"{name:16s} trades {len(ts):5d}  winners {sum(x > 0 for x in r) / len(r):4.0%}  "
              f"avg {mean:+6.2%} of premium (t {mean / sd * math.sqrt(len(r)) if sd else 0:+.1f})  "
              f"total Rs {sum(t['points'] for t in ts) * qty:+10,.0f}")

    line("ALL", trades)
    for key in ("setup", "expiry_day", "day_type", "exit"):
        for v in sorted({t[key] for t in trades}):
            line(f"{key[:7]}={v}"[:16], [t for t in trades if t[key] == v])
    for y in sorted({t["day"].year for t in trades}):
        line(str(y), [t for t in trades if t["day"].year == y])

    daily = [sum(t["points"] for t in ts) * qty for _, _, ts, _ in results]
    active = [x for x, (_, _, ts, _) in zip(daily, results) if ts]
    total = peak = worst = 0.0
    losing = streak = 0
    for x in active:
        streak = streak + 1 if x < 0 else 0
        losing = max(losing, streak)
    for x in daily:
        total += x
        peak = max(peak, total)
        worst = max(worst, peak - total)
    print(f"\n{lots} lot(s) of {LOT}, after costs, over {len(daily)} days:")
    print(f"  no trade {len(daily) - len(active)}, winning {sum(x > 0 for x in active)}, losing {sum(x < 0 for x in active)}"
          f"  ({sum(x > 0 for x in active) / len(active):.0%} of traded days won)")
    print(f"  total Rs {total:+,.0f}, worst fall from a peak Rs {worst:,.0f}, worst day Rs {min(daily):,.0f}, "
          f"best day Rs {max(daily):,.0f}, longest losing run {losing} traded days")
    print(f"  average cost of one lot Rs {sum(t['premium'] for t in trades) / len(trades) * LOT:,.0f}")
    if skipped := sum(r[3] for r in results):
        print(f"  signals skipped because the option had no candle: {skipped}")
    kinds = defaultdict(int)
    for _, noon, _, _ in results:
        if noon:
            kinds[noon] += 1
    n = sum(kinds.values())
    print("  kind of day at noon: " + ", ".join(f"{k} {v / n:.0%}" for k, v in sorted(kinds.items(), key=lambda x: -x[1])))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("data", metavar="DATA", help="folder of 1-minute CSV files, or an index .parquet file")
    ap.add_argument("--from", dest="start", type=date.fromisoformat, default=date(2000, 1, 1))
    ap.add_argument("--to", dest="end", type=date.fromisoformat, default=date(2100, 1, 1))
    ap.add_argument("--setups", default=",".join(strategy.Params().setups),
                    help="comma separated, from: " + ", ".join(strategy.ALL_SETUPS))
    ap.add_argument("--options", help="folder of real option candles, one parquet per expiry")
    ap.add_argument("--market", choices=MARKETS, default="NIFTY", help="SENSEX needs --options")
    ap.add_argument("--zone-room", action="store_true",
                    help="skip trades with a support or resistance zone closer than the stop")
    ap.add_argument("--wallet", type=float, default=0,
                    help="with --options: buy the nearest strike this many rupees can afford, not at-the-money")
    ap.add_argument("--lots", type=int, default=1)
    a = ap.parse_args()
    if (a.wallet or a.market != "NIFTY") and not a.options:
        ap.error("--wallet and --market SENSEX need --options")
    print("Option prices are " + ("real 1-minute candles.\n" if a.options else
          "ESTIMATED, not real history. See the note at the top of this file.\n"))
    history = load_parquet(a.data) if a.data.endswith(".parquet") else load(a.data)
    params = strategy.Params(setups=tuple(a.setups.split(",")), zone_room=a.zone_room)
    report(backtest(history, params, a.start, a.end, a.options, a.wallet, a.market), a.lots)
