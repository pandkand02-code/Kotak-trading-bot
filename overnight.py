"""
Practice record for the overnight idea in STRATEGY.md. It never sends an order:
main.py gives it functions that read prices, and nothing that can trade.

The rule, exactly as tested:
  15:20  price in the top fifth of the day's range    -> note a CE purchase
         price in the bottom fifth of the day's range -> note a PE purchase
         anything else                                -> no trade
         (at the money, nearest weekly expiry after today, one lot)
  09:20  on the next trading day                      -> note the sale

Each trade is valued twice: at Kotak's real best buying and selling prices when
it supplies them, and with the 0.5% slippage the test assumed. The gap between
the two shows whether the test was realistic.

A price that could not be read on time is recorded as missed, never filled in
later, because a late price would not be the trade that was tested.
"""

from __future__ import annotations
import asyncio
import json
import logging
import os
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from statefile import write_json
from strategy_backtest import EXCHANGE, GST, MARKETS, SLIPPAGE, STAMP_BUY, STT_SELL

logger = logging.getLogger(__name__)
IST = ZoneInfo("Asia/Kolkata")

EDGE = 0.2                          # top or bottom fifth of the day's range
PRELOAD = 15 * 60 + 10              # fetch the contract list before it is needed
SELL_WATCH, SELL, SELL_END = 9 * 60 + 17, 9 * 60 + 20, 9 * 60 + 25
BUY_WATCH, BUY, BUY_END = 15 * 60 + 17, 15 * 60 + 20, 15 * 60 + 23
CLOSED_MARKET_POLLS = 6             # this many identical index prices: a holiday
EPOCH_1980 = 315511200              # Kotak counts NSE expiries from 1980


def side_for(price: float, high: float, low: float) -> str | None:
    place = (price - low) / max(1.0, high - low)
    return "CE" if place > 1 - EDGE else "PE" if place < EDGE else None


def expiry_date(value, today: date) -> date | None:
    s = str(value).strip()
    if s.isdigit():
        d = datetime.fromtimestamp(int(s), IST).date()
        return datetime.fromtimestamp(int(s) + EPOCH_1980, IST).date() if d < today - timedelta(days=2) else d
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d%b%Y", "%d-%b-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            pass
    return None


def pick_contract(options: list[dict], strike: float, side: str, today: date) -> dict | None:
    found = []
    for o in options:
        if o["strike"] == strike and o["option_type"] == side:
            d = expiry_date(o["expiry"], today)
            if d and today < d <= today + timedelta(days=10):
                found.append((d, o))
    if not found:
        return None
    d, o = min(found, key=lambda x: x[0])
    return {**o, "expiry": d.isoformat()}


def profit(buy: float, sell: float, qty: int) -> float:
    """After taxes and exchange charges. Kotak's API brokerage is zero."""
    charges = STT_SELL * sell + EXCHANGE * (1 + GST) * (buy + sell) + STAMP_BUY * buy
    return round((sell - buy - charges) * qty, 2)


def value(t: dict) -> dict:
    a, b, qty = t["buy"], t["sell"], t["qty"]
    out = {"pnl_test": profit(a["ltp"] + max(0.10, a["ltp"] * SLIPPAGE),
                              max(0.05, b["ltp"] - max(0.10, b["ltp"] * SLIPPAGE)), qty),
           "pnl_real": None}
    if a.get("ask") and b.get("bid"):
        out["pnl_real"] = profit(a["ask"], b["bid"], qty)
    return out


class OvernightPractice:
    """`feed` supplies prices and must have:
        index() -> {instrument: {"ltp", "high", "low"}}   raises if unreadable
        options(instrument) -> contract list
        quote(instrument, token) -> {"ltp", "bid", "ask"}   bid and ask may be None
    """

    def __init__(self, feed, path: str, clock=lambda: datetime.now(IST)):
        self.feed, self.path, self.clock = feed, path, clock
        self.rows: list[dict] = []          # one per instrument and day
        self.closed_days: list[str] = []    # weekdays the market was seen not to move
        self._seen: dict = {}               # index prices seen in the current window
        self._window = None
        self._problem: dict = {}
        self._preloaded = None
        self._task: asyncio.Task | None = None
        self._load()

    def _load(self) -> None:
        if not os.path.exists(self.path):
            return
        try:
            with open(self.path) as f:
                d = json.load(f)
            self.rows, self.closed_days = d["rows"], d["closed_days"]
        except (OSError, ValueError, KeyError, TypeError) as e:
            keep = f"{self.path}.unreadable-{self.clock():%Y%m%d%H%M%S}"
            logger.error(f"overnight practice: {self.path} unreadable ({e}), kept as {keep}")
            try:
                os.replace(self.path, keep)
            except OSError:
                pass

    def _save(self) -> None:
        try:
            write_json(self.path, {"rows": self.rows, "closed_days": self.closed_days[-60:]})
        except OSError as e:
            logger.error(f"overnight practice: could not save: {e}")

    # ── running ──────────────────────────────────────────────────────────
    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.get_running_loop().create_task(self._run(), name="overnight-practice")

    def stop(self) -> None:
        if self._task:
            self._task.cancel()

    async def _run(self) -> None:
        while True:
            try:
                busy = await self.tick()
            except Exception:
                logger.exception("overnight practice")
                busy = False
            await asyncio.sleep(10 if busy else 20)

    async def tick(self) -> bool:
        """One look at the clock. True while inside a buying or selling window."""
        now = self.clock()
        minute, today = now.hour * 60 + now.minute, now.date().isoformat()
        if PRELOAD <= minute < BUY and self._preloaded != today and now.weekday() < 5:
            self._preloaded = today
            for inst in MARKETS:
                try:
                    await self.feed.options(inst)
                except Exception as e:
                    logger.warning(f"overnight practice: {inst} contract list: {e}")
        window = ("sell" if SELL_WATCH <= minute < SELL_END else
                  "buy" if BUY_WATCH <= minute < BUY_END else None)
        if self._window and self._window != (today, window):
            self._finish(*self._window)
        if window is None:
            self._window = None
            return False
        if self._window != (today, window):
            self._window, self._seen, self._problem = (today, window), {}, {}

        try:
            index = await self.feed.index()
        except Exception as e:
            index = {}
            for inst in MARKETS:
                self._problem[inst] = str(e) or type(e).__name__
        for inst in MARKETS:
            q = index.get(inst)
            if not q or q["ltp"] <= 0:
                self._problem.setdefault(inst, "no index price from Kotak")
                continue
            seen = self._seen.setdefault(inst, [])
            seen.append(q["ltp"])
            if len(set(seen)) < 2:       # not moving: a holiday, or too early to tell
                continue
            try:
                if window == "sell":
                    await self._sell(inst, now, minute)
                else:
                    await self._buy(inst, q, now, minute)
            except Exception as e:
                self._problem[inst] = str(e) or type(e).__name__
                logger.warning(f"overnight practice: {inst} {window}: {self._problem[inst]}")
        return True

    def _finish(self, day: str, window: str) -> None:
        """The window has passed: record what could not be done in it."""
        weekday = date.fromisoformat(day).weekday() < 5
        for inst in MARKETS:
            seen = self._seen.get(inst, [])
            moved = len(set(seen)) > 1
            still = len(seen) >= CLOSED_MARKET_POLLS and not moved
            if still and weekday and day not in self.closed_days:
                self.closed_days.append(day)
            if window == "sell":
                t = self._open(inst)
                if t and moved and t["date"] < day:
                    self._miss(t, f"no option price at 09:20 on {day}: {self._problem.get(inst, 'unknown')}")
            elif (moved or weekday) and not still and day not in self.closed_days and not self._row(inst, day):
                self.rows.append({"date": day, "instrument": inst, "status": "not_checked",
                                  "reason": self._problem.get(inst, "too few index prices")})
        self._save()

    # ── the trade ────────────────────────────────────────────────────────
    def _row(self, inst: str, day: str) -> dict | None:
        return next((r for r in reversed(self.rows) if r["date"] == day and r["instrument"] == inst), None)

    def _open(self, inst: str) -> dict | None:
        return next((r for r in reversed(self.rows) if r["instrument"] == inst and r["status"] == "open"), None)

    def _miss(self, t: dict, why: str) -> None:
        t.update(status="no_sale_price", reason=why)
        logger.warning(f"overnight practice: {t['instrument']} {t['date']}: {why}")
        self._save()

    def _day_skipped(self, bought: str, today: date) -> date | None:
        """A weekday in between that was not seen to be a holiday."""
        d = date.fromisoformat(bought) + timedelta(days=1)
        while d < today:
            if d.weekday() < 5 and d.isoformat() not in self.closed_days:
                return d
            d += timedelta(days=1)
        return None

    async def _sell(self, inst: str, now: datetime, minute: int) -> None:
        t = self._open(inst)
        if not t or minute < SELL or t["date"] >= now.date().isoformat():
            return
        if gap := self._day_skipped(t["date"], now.date()):
            self._miss(t, f"prices were not read on {gap}")
            return
        q = await self.feed.quote(inst, t["token"])
        if q["ltp"] <= 0:
            raise RuntimeError("Kotak gave no price for the option")
        t["sell"] = {**q, "at": now.isoformat(timespec="seconds")}
        t.update(status="closed", **value(t))
        logger.info(f"overnight practice: sold {t['symbol']} at {q['ltp']}, {t['pnl_test']:+.0f}")
        self._save()

    async def _buy(self, inst: str, q: dict, now: datetime, minute: int) -> None:
        today = now.date()
        t = self._open(inst)
        if t and t["date"] < today.isoformat():
            self._miss(t, f"no option price at 09:20 on {today}")
        if minute < BUY or self._row(inst, today.isoformat()):
            return
        if not q["high"] or not q["low"]:
            raise RuntimeError("no day high and low")
        high, low = max(q["high"], q["ltp"]), min(q["low"], q["ltp"])
        side = side_for(q["ltp"], high, low)
        row = {"date": today.isoformat(), "instrument": inst, "index": q["ltp"], "high": high, "low": low,
               "place": round((q["ltp"] - low) / max(1.0, high - low), 3)}
        if side is None:
            self.rows.append({**row, "status": "no_trade"})
            self._save()
            return
        step, lot = MARKETS[inst]
        strike = round(q["ltp"] / step) * step
        o = pick_contract(await self.feed.options(inst), strike, side, today)
        if not o:
            raise RuntimeError(f"no {strike} {side} contract for the next expiry")
        p = await self.feed.quote(inst, o["p_symbol"])
        if p["ltp"] <= 0:
            raise RuntimeError("Kotak gave no price for the option")
        self.rows.append({**row, "status": "open", "side": side, "strike": strike, "expiry": o["expiry"],
                          "symbol": o["p_trd_symbol"], "token": o["p_symbol"], "qty": o["lot_size"] or lot,
                          "buy": {**p, "at": now.isoformat(timespec="seconds")}})
        logger.info(f"overnight practice: noted {o['p_trd_symbol']} at {p['ltp']}")
        self._save()

    # ── reporting ────────────────────────────────────────────────────────
    def report(self) -> dict:
        out = {}
        for inst in MARKETS:
            rows = [r for r in self.rows if r["instrument"] == inst]
            done = [r for r in rows if r["status"] == "closed"]
            real = [r for r in done if r["pnl_real"] is not None]
            out[inst] = {
                "trades": len(done), "won": sum(r["pnl_test"] > 0 for r in done),
                "pnl_test": round(sum(r["pnl_test"] for r in done), 2),
                # Same trades on both sides, so the two can be compared.
                "real_trades": len(real), "pnl_real": round(sum(r["pnl_real"] for r in real), 2),
                "pnl_test_same": round(sum(r["pnl_test"] for r in real), 2),
                "missed": sum(r["status"] in ("not_checked", "no_sale_price") for r in rows),
                "days": len(rows)}
        return {"summary": out, "rows": self.rows[::-1][:200]}
