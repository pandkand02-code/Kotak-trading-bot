"""
Chart strategy: work out what kind of day it is, then trade only the setups
that suit that kind of day.

Pure functions on 5-minute candles. No network, no clock, no broker. The live
bot (main.py) and the backtest (strategy_backtest.py) both call analyze(), so
what is tested is what runs.

There is no volume input: NSE does not publish traded volume for the index
itself, so "VWAP" here is a time-weighted average price (TWAP).

A candle is {"m": minute of day in IST when it STARTS, "o", "h", "l", "c"}.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

BAR_MIN = 5
SESSION_START = 9 * 60 + 15

# Kinds of day
OPENING = "OPENING"          # first 30 minutes, not enough information yet
TREND_UP = "TREND_UP"
TREND_DOWN = "TREND_DOWN"
RANGE = "RANGE"              # clean two-sided range, edges hold
CHOPPY = "CHOPPY"            # keeps crossing its average, no follow-through
QUIET = "QUIET"              # hardly moving, option decay wins
VOLATILE = "VOLATILE"        # abnormally large swings without direction


@dataclass
class Params:
    # Which setups may trade. range_fade, gap_fade and failed_break are written
    # below but switched off: they lost money in testing. See STRATEGY.md.
    setups: tuple = ("orb", "pullback", "level_break")
    first_entry_min: int = 9 * 60 + 45
    last_entry_min: int = 14 * 60 + 30
    max_trades_per_day: int = 3
    # Day-type thresholds
    trend_er: float = 0.35       # efficiency ratio: 1 = straight line, 0 = noise
    trend_adx: float = 22.0
    chop_crosses: int = 5        # crossings of the day's average in the last 90 minutes
    quiet_range: float = 0.55    # range so far / usual range by this time
    wild_range: float = 1.9
    # Stops and targets, in multiples of the 5-minute ATR
    stop_atr: float = 2.0
    ema_stack: bool = True       # the 9, 20 and 50 EMAs must be in order with the trade
    zone_room: bool = False      # skip trades with a zone closer than the stop; see STRATEGY.md
    target_r: float = 3.0        # target distance / stop distance


@dataclass
class Context:
    """What was known before today's open."""
    prev_high: float
    prev_low: float
    prev_close: float
    avg_day_range: float                      # mean high-low of recent sessions
    warmup: list = field(default_factory=list)       # earlier 5-minute candles, oldest first
    usual_range: dict = field(default_factory=dict)  # minute -> mean range so far by then
    turns: list = field(default_factory=list)        # prices where recent sessions turned


ALL_SETUPS = ("orb", "pullback", "level_break", "range_fade", "gap_fade", "failed_break")


ZONE_SESSIONS = 10     # earlier sessions searched for turning points
TURN_BARS = 6          # a turn is the extreme of the 30 minutes either side
ZONE_WIDTH = 0.08      # widest zone, as a share of the usual day's range
ZONE_TOUCHES = 3


def turning_points(session: list) -> list:
    """Prices where one session turned. A turn is only known 30 minutes later,
    so nothing here looks ahead of the candles it is given."""
    out, k = [], TURN_BARS
    for i in range(k, len(session) - k):
        near = session[i - k:i + k + 1]
        if session[i]["h"] >= max(b["h"] for b in near):
            out.append(session[i]["h"])
        if session[i]["l"] <= min(b["l"] for b in near):
            out.append(session[i]["l"])
    return out


def zones(bars: list, ctx: Context, touches: int = ZONE_TOUCHES) -> list:
    """Support and resistance zones, lowest first: [(low, high, touches)]."""
    width, out, group = ZONE_WIDTH * ctx.avg_day_range, [], []
    for price in sorted(ctx.turns + turning_points(bars)) + [math.inf]:
        if group and price - group[0] > width:
            if len(group) >= touches:
                out.append((group[0], group[-1], len(group)))
            group = []
        group.append(price)
    return out


def room_to_zone(price: float, direction: int, found: list) -> float:
    """Points to the nearest zone ahead of a trade, infinite if there is none."""
    ahead = [z[0] - price if direction > 0 else price - z[1] for z in found]
    return min((x for x in ahead if x > 0), default=math.inf)


def build_context(sessions: list) -> Context | None:
    """Context from earlier complete sessions, oldest first. Each is a list of candles."""
    recent = [s for s in sessions if s][-14:]
    if not recent:
        return None
    last_close = recent[-1][-1]["c"]
    day_ranges, by_minute = [], {}
    for s in recent:
        hi, lo, scale = -math.inf, math.inf, last_close / s[-1]["c"]
        for b in s:
            hi, lo = max(hi, b["h"]), min(lo, b["l"])
            by_minute.setdefault(b["m"] + BAR_MIN, []).append((hi - lo) * scale)
        day_ranges.append((hi - lo) * scale)
    return Context(
        prev_high=max(b["h"] for b in recent[-1]), prev_low=min(b["l"] for b in recent[-1]),
        prev_close=last_close, avg_day_range=sum(day_ranges) / len(day_ranges),
        warmup=[b for s in recent[-2:] for b in s][-100:],
        usual_range={m: sum(v) / len(v) for m, v in by_minute.items()},
        turns=[t for s in recent[-ZONE_SESSIONS:] for t in turning_points(s)],
    )


# ── indicators ───────────────────────────────────────────────────────────

def ema_series(values: list, period: int) -> list:
    k, out, e = 2 / (period + 1), [], None
    for v in values:
        e = v if e is None else v * k + e * (1 - k)
        out.append(e)
    return out


def true_ranges(bars: list) -> list:
    return [b["h"] - b["l"] if i == 0 else
            max(b["h"], bars[i - 1]["c"]) - min(b["l"], bars[i - 1]["c"])
            for i, b in enumerate(bars)]


def rsi(closes: list, period: int = 14) -> float | None:
    if len(closes) <= period:
        return None
    up = down = 0.0
    for i in range(1, len(closes)):
        d = closes[i] - closes[i - 1]
        u, dn = max(d, 0.0), max(-d, 0.0)
        if i <= period:
            up += u / period
            down += dn / period
        else:
            up = (up * (period - 1) + u) / period
            down = (down * (period - 1) + dn) / period
    return 100.0 if down == 0 else 100 - 100 / (1 + up / down)


def atr_adx(bars: list, period: int = 14) -> tuple:
    """Wilder ATR, ADX, +DI and -DI."""
    if len(bars) < 2 * period:
        return None, None, None, None
    tr = pdm = ndm = adx = 0.0
    dxs = []
    pdi = ndi = 0.0
    trs = true_ranges(bars)
    for i in range(1, len(bars)):
        up = bars[i]["h"] - bars[i - 1]["h"]
        dn = bars[i - 1]["l"] - bars[i]["l"]
        p = up if up > dn and up > 0 else 0.0
        n = dn if dn > up and dn > 0 else 0.0
        if i <= period:
            tr += trs[i]; pdm += p; ndm += n
            if i < period:
                continue
        else:
            tr += trs[i] - tr / period
            pdm += p - pdm / period
            ndm += n - ndm / period
        pdi = 100 * pdm / tr if tr else 0.0
        ndi = 100 * ndm / tr if tr else 0.0
        dx = 100 * abs(pdi - ndi) / (pdi + ndi) if pdi + ndi else 0.0
        if len(dxs) < period:
            dxs.append(dx)
            adx = sum(dxs) / len(dxs)
        else:
            adx = (adx * (period - 1) + dx) / period
    return tr / period, adx, pdi, ndi


def efficiency(closes: list) -> float:
    path = sum(abs(closes[i] - closes[i - 1]) for i in range(1, len(closes)))
    return abs(closes[-1] - closes[0]) / path if path else 0.0


def features(bars: list, ctx: Context) -> dict:
    """Everything the classifier and setups look at. bars = today, completed only."""
    hist = (ctx.warmup + bars)[-160:]
    closes = [b["c"] for b in hist]
    atr, adx, pdi, ndi = atr_adx(hist[-60:])
    e9, e20, e50 = (ema_series(closes, n) for n in (9, 20, 50))
    fast, slow = ema_series(closes, 12), ema_series(closes, 26)
    macd = [a - b for a, b in zip(fast, slow)]
    hist_macd = macd[-1] - ema_series(macd, 9)[-1]

    twap, total = [], 0.0
    for i, b in enumerate(bars):
        total += (b["h"] + b["l"] + b["c"]) / 3
        twap.append(total / (i + 1))
    crosses, side = 0, 0
    for b, t in list(zip(bars, twap))[-18:]:
        s = 1 if b["c"] > t else -1
        crosses += bool(side and s != side)
        side = s

    hi, lo = max(b["h"] for b in bars), min(b["l"] for b in bars)
    end = bars[-1]["m"] + BAR_MIN
    usual = ctx.usual_range.get(end) or ctx.avg_day_range
    opening = [b for b in bars if b["m"] < SESSION_START + 15]
    return {
        "minute": end, "price": bars[-1]["c"], "open": bars[0]["o"], "high": hi, "low": lo,
        "atr": atr, "adx": adx, "plus_di": pdi, "minus_di": ndi,
        "rsi": rsi(closes[-100:]), "macd_hist": hist_macd,
        "ema9": e9[-1], "ema20": e20[-1], "ema50": e50[-1],
        "ema20_slope": e20[-1] - e20[-4] if len(e20) > 3 else 0.0,
        "twap": twap[-1], "twap_crosses": crosses,
        "efficiency": efficiency([bars[0]["o"]] + [b["c"] for b in bars][-24:]),
        "range_ratio": (hi - lo) / usual if usual else 1.0,
        "or_high": max(b["h"] for b in opening) if opening else hi,
        "or_low": min(b["l"] for b in opening) if opening else lo,
        "gap": (bars[0]["o"] - ctx.prev_close) / ctx.avg_day_range if ctx.avg_day_range else 0.0,
    }


# ── kind of day ──────────────────────────────────────────────────────────

def classify(f: dict, p: Params) -> tuple:
    """Returns (kind of day, plain-English reason)."""
    if f["minute"] < SESSION_START + 30 or f["atr"] is None:
        return OPENING, "waiting for the first 30 minutes"
    er, adx = f["efficiency"], f["adx"]
    if f["range_ratio"] < p.quiet_range:
        return QUIET, f"range is only {f['range_ratio']:.0%} of usual for this time"
    if er >= p.trend_er and adx >= p.trend_adx:
        if f["price"] > f["twap"] and f["ema9"] > f["ema20"]:
            return TREND_UP, f"moving up steadily (ADX {adx:.0f}, efficiency {er:.2f})"
        if f["price"] < f["twap"] and f["ema9"] < f["ema20"]:
            return TREND_DOWN, f"moving down steadily (ADX {adx:.0f}, efficiency {er:.2f})"
    if f["range_ratio"] > p.wild_range:
        return VOLATILE, f"range is {f['range_ratio']:.1f}x usual without a clean direction"
    if f["twap_crosses"] >= p.chop_crosses:
        return CHOPPY, f"crossed its average {f['twap_crosses']} times in 90 minutes"
    return RANGE, f"two-sided (ADX {adx:.0f}, efficiency {er:.2f})"


# ── setups ───────────────────────────────────────────────────────────────

def _setup(bars: list, f: dict, ctx: Context, day: str, p: Params) -> dict | None:
    b, a = bars[-1], bars[-2]
    c, atr = b["c"], f["atr"]
    on = p.setups
    up_bar, down_bar = b["c"] > b["o"], b["c"] < b["o"]
    trend = {TREND_UP: 1, TREND_DOWN: -1}.get(day, 0)

    if day in (OPENING, QUIET, CHOPPY, VOLATILE):
        return None

    # Opening range breakout, in the morning, in the direction of the trend.
    if "orb" in on and f["minute"] <= 11 * 60 + 30:
        if trend > 0 and c > f["or_high"] >= a["c"]:
            return {"name": "orb", "dir": 1, "why": "closed above the opening range on an up-trending day"}
        if trend < 0 and c < f["or_low"] <= a["c"]:
            return {"name": "orb", "dir": -1, "why": "closed below the opening range on a down-trending day"}

    # Break of yesterday's high or low with the trend.
    if "level_break" in on:
        if trend > 0 and c > ctx.prev_high >= a["c"]:
            return {"name": "level_break", "dir": 1, "why": "broke yesterday's high with the trend"}
        if trend < 0 and c < ctx.prev_low <= a["c"]:
            return {"name": "level_break", "dir": -1, "why": "broke yesterday's low with the trend"}

    # Trend pullback: dipped to the 20 EMA, then closed back in the trend's direction.
    if "pullback" in on and trend:
        if trend > 0 and min(a["l"], b["l"]) <= f["ema20"] and c > f["ema9"] and up_bar and f["ema20_slope"] > 0:
            return {"name": "pullback", "dir": 1, "why": "bounced off the 20 EMA in an up-trend"}
        if trend < 0 and max(a["h"], b["h"]) >= f["ema20"] and c < f["ema9"] and down_bar and f["ema20_slope"] < 0:
            return {"name": "pullback", "dir": -1, "why": "rejected at the 20 EMA in a down-trend"}

    if day == RANGE:
        # Poked through yesterday's level and closed back inside.
        if "failed_break" in on:
            if b["h"] > ctx.prev_high and c < ctx.prev_high and down_bar:
                return {"name": "failed_break", "dir": -1, "why": "failed to hold above yesterday's high"}
            if b["l"] < ctx.prev_low and c > ctx.prev_low and up_bar:
                return {"name": "failed_break", "dir": 1, "why": "failed to hold below yesterday's low"}
        # Large opening gap that is not being followed: trade back towards yesterday's close.
        if "gap_fade" in on and abs(f["gap"]) >= 0.4 and f["minute"] <= 11 * 60 + 30:
            if f["gap"] > 0 and c < f["or_low"] <= a["c"]:
                return {"name": "gap_fade", "dir": -1, "why": "gap up is failing"}
            if f["gap"] < 0 and c > f["or_high"] >= a["c"]:
                return {"name": "gap_fade", "dir": 1, "why": "gap down is failing"}
        # Fade the edges of the day's range on a rejection candle.
        if "range_fade" in on and f["high"] - f["low"] >= 5 * atr and f["rsi"] is not None:
            edge = 0.5 * atr
            if b["h"] >= f["high"] - edge and down_bar and f["rsi"] < 68 and c < b["h"] - 0.5 * (b["h"] - b["l"]):
                return {"name": "range_fade", "dir": -1, "why": "rejected at the top of the day's range"}
            if b["l"] <= f["low"] + edge and up_bar and f["rsi"] > 32 and c > b["l"] + 0.5 * (b["h"] - b["l"]):
                return {"name": "range_fade", "dir": 1, "why": "held the bottom of the day's range"}
    return None


def _clock(minute: int) -> str:
    return f"{minute // 60:02d}:{minute % 60:02d}"


def ema_order(f: dict) -> int:
    """1 when the 9, 20 and 50 EMAs are stacked for a rise, -1 for a fall, else 0."""
    if f["ema9"] > f["ema20"] > f["ema50"]:
        return 1
    return -1 if f["ema9"] < f["ema20"] < f["ema50"] else 0


def checks(f: dict, ctx: Context, found: list) -> list:
    """Every technical looked at, for display. view is up, down or flat. used says
    whether it can change the decision; the others did not help in testing."""
    if f.get("atr") is None:
        return []
    price = f["price"]
    pivot = (ctx.prev_high + ctx.prev_low + ctx.prev_close) / 3
    levels = {"yesterday's high": ctx.prev_high, "yesterday's low": ctx.prev_low, "pivot": pivot,
              "R1": 2 * pivot - ctx.prev_low, "S1": 2 * pivot - ctx.prev_high}
    above = min(((v, k) for k, v in levels.items() if v > price), default=None)
    below = max(((v, k) for k, v in levels.items() if v <= price), default=None)

    def zone(z):
        return f"{z[0]:.0f} to {z[1]:.0f} ({z[2]} turns)" if z else "none nearby"

    inside = next((z for z in found if z[0] <= price <= z[1]), None)
    zone_above = next((z for z in found if z[0] > price), None)
    zone_below = next((z for z in reversed(found) if z[1] < price), None)

    def view(x):
        return "up" if x > 0 else "down" if x < 0 else "flat"

    def row(name, value, side, used):
        return {"name": name, "value": value, "view": view(side), "used": used}

    breakout = 1 if price > f["or_high"] else -1 if price < f["or_low"] else 0
    beyond = 1 if price > ctx.prev_high else -1 if price < ctx.prev_low else 0
    rsi_now = f["rsi"] if f["rsi"] is not None else 50.0
    return [
        row("Trend strength (ADX)", f"{f['adx']:.0f}", 0, True),
        row("Straightness of move", f"{f['efficiency']:.2f}", 0, True),
        row("EMA 9 / 20 / 50", f"{f['ema9']:.0f} / {f['ema20']:.0f} / {f['ema50']:.0f}", ema_order(f), True),
        row("Day's average price", f"{f['twap']:.0f}", price - f["twap"], True),
        row("Opening range", f"{f['or_low']:.0f} to {f['or_high']:.0f}", breakout, True),
        row("Yesterday's range", f"{ctx.prev_low:.0f} to {ctx.prev_high:.0f}", beyond, True),
        row("Day's range vs usual", f"{f['range_ratio']:.0%}", 0, True),
        row("Volatility (ATR, 5 min)", f"{f['atr']:.0f} points", 0, True),
        row("RSI (14)", f"{rsi_now:.0f}", 1 if rsi_now >= 55 else -1 if rsi_now <= 45 else 0, False),
        row("MACD histogram", f"{f['macd_hist']:+.1f}", f["macd_hist"], False),
        row("Resistance zone", zone(zone_above), 0, False),
        row("Support zone", zone(zone_below), 0, False),
        *([row("Price is inside a zone", zone(inside), 0, False)] if inside else []),
        row("Resistance level", f"{above[0]:.0f} ({above[1]})" if above else "none above", 0, False),
        row("Support level", f"{below[0]:.0f} ({below[1]})" if below else "none below", 0, False),
    ]


def _waiting_for(day: str, why: str, f: dict, ctx: Context) -> str:
    if day in (TREND_UP, TREND_DOWN):
        up = day == TREND_UP
        name, buy = ("Up-trend", "CE") if up else ("Down-trend", "PE")
        order = ema_order(f)
        if order != (1 if up else -1):
            return f"{name}, but the 9, 20 and 50 EMAs do not agree yet, so not buying {buy}"
        ways = [f"dip to about {f['ema20']:.0f} (20 EMA) that turns back up" if up else
                f"bounce to about {f['ema20']:.0f} (20 EMA) that turns back down"]
        # Only levels the price has not already passed can still be broken.
        level = ctx.prev_high if up else ctx.prev_low
        if f["price"] < level if up else f["price"] > level:
            ways.append(f"close past yesterday's {'high' if up else 'low'} ({level:.0f})")
        edge = f["or_high"] if up else f["or_low"]
        if f["minute"] < 11 * 60 + 30 and (f["price"] < edge if up else f["price"] > edge):
            ways.append(f"close past the opening range ({edge:.0f})")
        return f"{name}, but not chasing the move. Buys {buy} on a " + ", or a ".join(ways)
    if day == OPENING:
        return why
    return f"{day.capitalize()} day, {why}. Not trading: no method tested on such days held up"


def analyze(bars: list, ctx: Context, p: Params | None = None) -> dict:
    """Decision at the close of the latest candle.

    action is BUY_CE, BUY_PE or WAIT. stop_points and target_points are index
    points from entry; the caller converts them to option premium.
    """
    p = p or Params()
    if len(bars) < 2:
        return {"action": "WAIT", "day_type": OPENING, "day_reason": "waiting for candles",
                "setup": None, "reason": "waiting for candles", "features": {}, "checks": [], "zones": []}
    f = features(bars, ctx)
    day, why = classify(f, p)
    found = zones(bars, ctx)
    out = {"action": "WAIT", "day_type": day, "day_reason": why, "setup": None,
           "reason": _waiting_for(day, why, f, ctx), "features": f, "checks": checks(f, ctx, found),
           "zones": found}
    if not p.first_entry_min <= f["minute"] <= p.last_entry_min:
        out["reason"] = f"New trades only from {_clock(p.first_entry_min)} to {_clock(p.last_entry_min)}"
        return out
    s = _setup(bars, f, ctx, day, p)
    if not s:
        return out
    if p.ema_stack and ema_order(f) != s["dir"]:
        out["reason"] = f"{s['why']}, but the 9, 20 and 50 EMAs do not agree yet"
        return out
    stop = p.stop_atr * f["atr"]
    if p.zone_room and room_to_zone(f["price"], s["dir"], found) < stop:
        out["reason"] = f"{s['why']}, but a zone is in the way, closer than the stop"
        return out
    out.update(action="BUY_CE" if s["dir"] > 0 else "BUY_PE", setup=s["name"], reason=s["why"],
               stop_points=stop, target_points=stop * p.target_r)
    return out


# ── index points to option premium ───────────────────────────────────────

RATE = 0.06


def option_price(spot: float, strike: float, years: float, vol: float, side: str) -> float:
    cp = 1 if side == "CE" else -1
    if years <= 0 or vol <= 0:
        return max(0.0, (spot - strike) * cp)
    n = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))
    q = vol * math.sqrt(years)
    d1 = (math.log(spot / strike) + (RATE + vol * vol / 2) * years) / q
    return max(0.0, cp * (spot * n(cp * d1) - strike * math.exp(-RATE * years) * n(cp * (d1 - q))))


def premium_exits(spot: float, strike: float, premium: float, side: str,
                  minutes_to_expiry: float, stop_points: float, target_points: float) -> dict:
    """Stop and target as % of the option premium, for an index stop and target."""
    years = max(minutes_to_expiry, 1) / (365 * 1440)
    lo, hi = 0.01, 3.0
    for _ in range(40):  # implied volatility that matches the live premium
        vol = (lo + hi) / 2
        if option_price(spot, strike, years, vol, side) < premium:
            lo = vol
        else:
            hi = vol
    cp = 1 if side == "CE" else -1
    base = option_price(spot, strike, years, vol, side) or premium
    at_stop = option_price(spot - cp * stop_points, strike, years, vol, side)
    at_target = option_price(spot + cp * target_points, strike, years, vol, side)
    return {"sl_pct": round(min(90.0, max(3.0, (1 - at_stop / base) * 100)), 1),
            "tp_pct": round(max(5.0, (at_target / base - 1) * 100), 1)}
