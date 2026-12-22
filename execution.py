"""
Live order execution and account sync.

Kotak's own order book and position book are the only source of truth here:

  - A trade opens only for the quantity Kotak reports as filled, at the average
    price Kotak reports. An accepted order is not treated as a filled one.
  - An exit never sells more than the trade still holds, nor more than Kotak
    says the account holds, so it cannot open a short option position.
  - Stops, targets, trailing and the 15:20 exit run on the server, and trades
    are saved to disk, so closing the browser or restarting the server does
    not drop them.
  - If an order request times out, it is looked up by its tag before anything
    is sent again, so a lost reply cannot cause a duplicate order.

This module knows nothing about HTTP. main.py supplies a broker object with:
    place(sess, order) -> dict      outcome: "accepted" | "rejected" | "unknown"
    cancel(sess, order_no) -> None
    order_book(sess) -> list | None     None means "could not be read"
    positions(sess) -> list | None      None means "could not be read"
    quotes(sess, [(segment, token)]) -> {token: ltp}
"""

from __future__ import annotations
import asyncio
import glob
import json
import logging
import math
import os
import time
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

from statefile import write_json

logger = logging.getLogger(__name__)
IST = ZoneInfo("Asia/Kolkata")

TICK = 0.05
ENTRY_TIMEOUT_S = 8.0      # cancel whatever part of an entry hasn't filled by now
TARGET_TIMEOUT_S = 1.5   # how long a target exit holds out for the target price
EXIT_TIMEOUT_S = 2.5       # re-price an exit that hasn't filled by now
CANCEL_RETRY_S = 3.0
UNKNOWN_ORDER_S = 6.0      # an untraceable order this old never reached Kotak
ORDER_MISSING_S = 20.0
FLAT_CONFIRM_S = 2.0       # "position is gone" must be seen twice, this far apart
POSITION_LAG_S = 10.0      # the position book can trail the order book after a fill
POSITION_CHECK_S = 5.0
POSITION_BLIND_S = 5.0     # how long an exit waits for an unreadable position book
STALE_QUOTE_S = 10.0
PROBLEM_SHOWN_S = 24 * 3600
RISK_SYNC_S = 10.0
BOOKS_DOWN_S = 15.0
AUTO_EXIT_MIN = 15 * 60 + 20
MARKET_OPEN_MIN = 9 * 60 + 15
MARKET_CLOSE_MIN = 15 * 60 + 30

PENDING, OPEN, EXITING = "PENDING", "OPEN", "EXITING"
CLOSED, NOT_FILLED = "CLOSED", "NOT_FILLED"
ACTIVE = (PENDING, OPEN, EXITING)


# ── reading Kotak's data ─────────────────────────────────────────────────────

def num(v) -> float:
    try:
        f = float(str(v).replace(",", "").strip())
        return f if math.isfinite(f) else 0.0
    except (TypeError, ValueError):
        return 0.0


def order_state(status: str) -> str:
    """Map Kotak's order status text to working / filled / cancelled / rejected."""
    s = (status or "").strip().lower()
    if "reject" in s:
        return "rejected"
    if s in ("complete", "completed", "traded", "filled", "fully executed"):
        return "filled"
    if s in ("cancelled", "canceled", "cancelled after market order", "expired", "lapsed"):
        return "cancelled"
    return "working"


def parse_order(row: dict) -> dict:
    qty = int(num(row.get("qty")))
    filled = int(num(row.get("fldQty")))
    if qty > 0:
        filled = min(filled, qty)
    state = order_state(row.get("ordSt") or row.get("stat"))
    if state == "filled" and filled == 0:
        filled = qty
    if state == "working" and qty > 0 and filled >= qty:
        state = "filled"
    reason = str(row.get("rejRsn") or "").strip()
    return {
        "order_no": str(row.get("nOrdNo") or ""),
        "tag": str(row.get("GuiOrdId") or "").strip(),
        "symbol": str(row.get("trdSym") or ""),
        "side": str(row.get("trnsTp") or "").upper()[:1],
        "qty": qty,
        "filled": filled,
        "price": num(row.get("prc")),
        "avg": num(row.get("avgPrc")),
        "state": state,
        "status": str(row.get("ordSt") or row.get("stat") or ""),
        "reason": "" if reason in ("--", "NA") else reason,
        "time": str(row.get("ordDtTm") or row.get("hsUpTm") or ""),
    }


def parse_position(row: dict, ltp: float = 0.0) -> dict:
    """One position with Kotak's P&L formula:

        (sell amount - buy amount) + net quantity x LTP x contract factor

    split into the part already booked and the part still open. An open
    position's cost is therefore never mistaken for a loss.
    """
    seg = str(row.get("exSeg") or "").lower()
    buy_q = num(row.get("cfBuyQty")) + num(row.get("flBuyQty"))
    sell_q = num(row.get("cfSellQty")) + num(row.get("flSellQty"))
    buy_a = num(row.get("cfBuyAmt")) + num(row.get("buyAmt"))
    sell_a = num(row.get("cfSellAmt")) + num(row.get("sellAmt"))

    factor = 1.0
    for n, d in (("genNum", "genDen"), ("prcNum", "prcDen")):
        top, bottom = num(row.get(n)), num(row.get(d))
        if top > 0 and bottom > 0:
            factor *= top / bottom
    # NSE/BSE quantities are in units, so one unit moves one rupee per rupee of
    # premium. Commodity quantities are in lots with a separate multiplier.
    if seg not in ("nse_fo", "bse_fo", "nse_cm", "bse_cm"):
        factor *= (num(row.get("multiplier")) or 1.0) / (num(row.get("lotSz")) or 1.0)

    matched = min(buy_q, sell_q)
    buy_avg = buy_a / (buy_q * factor) if buy_q > 0 else 0.0
    sell_avg = sell_a / (sell_q * factor) if sell_q > 0 else 0.0
    net = buy_q - sell_q
    realised = (sell_avg - buy_avg) * matched * factor
    avg = buy_avg if net > 0 else sell_avg if net < 0 else 0.0
    priced = net == 0 or ltp > 0
    unrealised = (ltp - avg) * net * factor if net and ltp > 0 else 0.0
    return {
        "symbol": str(row.get("trdSym") or row.get("sym") or ""),
        "token": str(row.get("tok") or ""),
        "segment": seg,
        "product": str(row.get("prod") or ""),
        "net_qty": int(round(net)),
        "avg_price": round(avg, 4),
        "ltp": ltp,
        "realised": round(realised, 2),
        "unrealised": round(unrealised, 2),
        "pnl": round(realised + unrealised, 2),
        "priced": priced,
    }


def open_cost(positions) -> float:
    """Premium tied up in positions still held."""
    return sum(p["net_qty"] * p["avg_price"] for p in positions if p["net_qty"] > 0)


# ── prices ───────────────────────────────────────────────────────────────────

def protection_pct(ltp: float) -> float:
    """Kotak's published market-order protection bands for options, in percent."""
    if ltp < 1:
        return 10.0 / ltp      # a fixed 0.10
    if ltp < 5:
        return 10.0
    if ltp < 10:
        return 5.0
    if ltp < 100:
        return 3.0
    if ltp < 500:
        return 2.0
    return 1.0


def exit_price(ltp: float, attempt: int) -> float:
    """Marketable SELL limit. SEBI doesn't allow market orders from algos and
    Kotak converts them to a limit near LTP anyway, so send that limit directly
    and reach further below LTP each time it doesn't fill."""
    band = min(protection_pct(ltp) * (1 + attempt), 50.0)
    raw = ltp * (1 - band / 100.0)
    return max(TICK, round(math.floor(raw / TICK + 1e-9) * TICK, 2))


def target_price(avg: float, tp_pct: float) -> float:
    """The target, on a price the exchange accepts and always above the entry."""
    ticks = max(round(avg * (1 + tp_pct / 100.0) / TICK), math.floor(avg / TICK + 1e-9) + 1)
    return round(ticks * TICK, 2)


def ist_minutes(ts: float) -> int:
    t = datetime.fromtimestamp(ts, IST)
    return t.hour * 60 + t.minute


def market_open(ts: float) -> bool:
    t = datetime.fromtimestamp(ts, IST)
    return t.weekday() < 5 and MARKET_OPEN_MIN <= ist_minutes(ts) < MARKET_CLOSE_MIN


def ist_date(ts: float) -> str:
    return datetime.fromtimestamp(ts, IST).date().isoformat()


# ── trade manager ────────────────────────────────────────────────────────────

class TradeManager:
    def __init__(self, broker, risk, sessions: dict, path: str,
                 notify=None, clock=time.time):
        self.broker = broker
        self.risk = risk
        self.sessions = sessions
        self.path = path
        self.notify = notify
        self.clock = clock
        self.trades: dict[str, dict] = {}
        self.alerts: list[dict] = []
        self._task: asyncio.Task | None = None
        self._entry_lock = asyncio.Lock()
        self._step_lock = asyncio.Lock()
        self._cache: dict[tuple[str, str], tuple[float, object]] = {}
        self._cache_locks: dict[tuple[str, str], asyncio.Lock] = {}
        self._background: set[asyncio.Task] = set()
        self._risk_synced: dict[str, float] = {}
        self._read_error = ""      # what Kotak last said when a book couldn't be read
        self._books_down: dict[str, float] = {}   # sid -> since when, negative once alerted
        self.problem = ""          # shown on the page until it is old
        self._save_failed = False
        self._load()

    # ── persistence ──────────────────────────────────────────────────────
    def _load(self) -> None:
        if os.path.exists(self.path):
            try:
                with open(self.path) as f:
                    self.trades = {t["id"]: t for t in json.load(f)
                                   if (t["state"], t["symbol"], t["sid"])}
            except (OSError, ValueError, KeyError, TypeError) as e:
                # Keep the unreadable file: it may be the only record of an open trade.
                logger.error(f"[exec] saved trades unreadable: {e}")
                try:
                    os.replace(self.path, f"{self.path}.unreadable-{int(self.clock())}")
                except OSError:
                    pass
        # Look for set-aside files rather than remembering this failure, so the
        # warning isn't lost if the server restarts again before anyone sees it.
        for old in glob.glob(glob.escape(self.path) + ".unreadable-*"):
            try:
                age = self.clock() - int(old.rsplit("-", 1)[1])
            except ValueError:
                continue
            if age < PROBLEM_SHOWN_S:
                self.problem = ("The bot's saved trades were damaged, so any trade it had open has NO STOP LOSS. "
                                "Check the Kotak app now and close or protect open positions yourself.")

    def announce_problem(self) -> None:
        """Once the server is up, so that the Telegram message can be sent."""
        if self.problem:
            self.alert(self.problem)

    def _save(self) -> None:
        today = ist_date(self.clock())
        keep = [t for t in self.trades.values()
                if t["state"] in ACTIVE or ist_date(t["closed_at"]) == today]
        self.trades = {t["id"]: t for t in keep}
        try:
            write_json(self.path, keep)
            self._save_failed = False
        except OSError as e:
            if not self._save_failed:
                self._save_failed = True
                self.alert(f"Trades can't be saved to disk ({e}). Stops still run, but a restart "
                           f"would drop them. Check the server's free disk space.")

    # ── messages ─────────────────────────────────────────────────────────
    def alert(self, text: str, level: str = "error", telegram: bool = True) -> None:
        self.alerts.append({"id": uuid.uuid4().hex[:8], "ts": self.clock(),
                            "level": level, "text": text})
        del self.alerts[:-50]
        (logger.error if level == "error" else logger.info)(f"[exec] {text}")
        if telegram and self.notify:
            try:
                task = asyncio.get_running_loop().create_task(self.notify(text))
            except RuntimeError:
                return
            self._background.add(task)
            task.add_done_callback(self._background.discard)

    # ── cached broker reads ──────────────────────────────────────────────
    async def _read(self, kind: str, sid: str, max_age: float):
        """Share one Kotak read between the monitor and any open pages. Failed
        reads return None and are not cached."""
        key = (kind, sid)
        lock = self._cache_locks.setdefault(key, asyncio.Lock())
        async with lock:
            hit = self._cache.get(key)
            if hit and self.clock() - hit[0] <= max_age:
                return hit[1]
            sess = self.sessions.get(sid)
            if not sess:
                return None
            started = self.clock()
            try:
                value = await getattr(self.broker, kind)(sess)
            except Exception as e:
                self._read_error = str(e) or type(e).__name__
                logger.warning(f"[exec] {kind} read failed: {type(e).__name__}: {e}")
                value = None
            if value is not None:
                self._cache[key] = (started, value)
                if self._books_down.pop(sid, 0.0) < 0:
                    self.alert("Kotak's order and position books are readable again.", level="success")
            else:
                self._books_down.setdefault(sid, started)
            return value

    async def order_book(self, sid: str, max_age: float = 0.0) -> list[dict] | None:
        rows = await self._read("order_book", sid, max_age)
        return None if rows is None else [parse_order(r) for r in rows]

    async def net_qty(self, sid: str, symbol: str, max_age: float = 0.0) -> int | None:
        rows = await self._read("positions", sid, max_age)
        if rows is None:
            return None
        return sum(parse_position(r)["net_qty"] for r in rows
                   if str(r.get("trdSym") or "") == symbol)

    async def sync_risk(self, sid: str, max_age: float = 0.0) -> float | None:
        """Give the risk engine Kotak's booked P&L for the day."""
        rows = await self._read("positions", sid, max_age)
        if rows is None:
            return None
        realised = round(sum(parse_position(r)["realised"] for r in rows), 2)
        self.risk.sync_realised_pnl(realised, open_cost(map(parse_position, rows)))
        self._risk_synced[sid] = self.clock()
        return realised

    # ── entries ──────────────────────────────────────────────────────────
    def active(self, sid: str | None = None) -> list[dict]:
        return [t for t in self.trades.values()
                if t["state"] in ACTIVE and (sid is None or t["sid"] == sid)]

    async def enter(self, sid: str, *, symbol: str, segment: str, token: str, side: str,
                    qty: int, lot_size: int, price: float, tp_pct: float, sl_pct: float,
                    product: str = "NRML", auto: bool = False) -> dict:
        """Send a BUY limit and track it. Returns as soon as Kotak answers; the
        monitor then follows the fill."""
        if sid not in self.sessions:
            return {"success": False, "error": "session expired, log in again"}
        if not (math.isfinite(price) and price > 0 and qty > 0 and token and symbol):
            return {"success": False, "error": "invalid order details"}
        if not (0 < sl_pct < 100 and tp_pct > 0):
            return {"success": False, "error": "a stop loss and target are required"}
        async with self._entry_lock:
            if auto and self.active():
                return {"success": False, "error": "a position is already open or pending"}
            if any(t["symbol"] == symbol for t in self.active()):
                # Two trades in one contract share one Kotak position, which would
                # make it impossible to tell whose units are left to sell.
                return {"success": False, "error": f"{symbol} already has an open trade"}
            if await self.sync_risk(sid, 5.0) is None:
                return {"success": False, "error": "Kotak's position book could not be read, "
                        f"so today's P&L can't be checked. Kotak said: {self._read_error or 'nothing'}"}
            ok, reason = self.risk.can_trade(price * qty)
            if not ok:
                return {"success": False, "error": reason}
            now = self.clock()
            t = {
                "id": "T" + uuid.uuid4().hex[:12], "sid": sid,
                "account": self.sessions[sid].get("ucc", ""),
                "symbol": symbol, "segment": segment, "token": str(token), "side": side,
                "product": product, "lot_size": lot_size, "auto": auto,
                "tp_pct": tp_pct, "sl_pct": sl_pct,
                "state": PENDING, "requested": qty, "filled": 0, "entry_avg": 0.0,
                "exited": 0, "exit_value": 0.0, "exit_reason": "", "attempt": 0, "rejects": 0,
                "ltp": 0.0, "ltp_at": 0.0, "max_ltp": 0.0, "sl": 0.0, "tp": 0.0,
                "initial_sl": 0.0, "trail_stage": 0, "order": None, "order_nos": [],
                "next_try": 0.0, "blind_since": 0.0, "short_seen": 0.0, "checked_at": 0.0,
                "stale_alerted": False, "note": "", "pnl": 0.0,
                "created_at": now, "opened_at": 0.0, "closed_at": 0.0,
            }
            self.trades[t["id"]] = t
            await self._send(t, "B", qty, price)
        order = t["order"]
        if order["state"] == "rejected":
            self._finish_unfilled(t, order["reason"])
            return {"success": False, "error": order["reason"], "trade": self.view(t)}
        self.ensure_running()
        return {"success": True, "trade": self.view(t)}

    def adopt_filled(self, sid: str, *, symbol: str, segment: str, token: str, side: str,
                     order: dict, lot_size: int, tp_pct: float, sl_pct: float) -> dict:
        """Protect a position that filled outside enter(), such as a test order."""
        now = self.clock()
        t = {
            "id": "T" + uuid.uuid4().hex[:12], "sid": sid,
            "account": self.sessions.get(sid, {}).get("ucc", ""),
            "symbol": symbol, "segment": segment, "token": str(token), "side": side,
            "product": "NRML", "lot_size": lot_size, "auto": False,
            "tp_pct": tp_pct, "sl_pct": sl_pct,
            "state": PENDING, "requested": order["qty"], "filled": 0, "entry_avg": 0.0,
            "exited": 0, "exit_value": 0.0, "exit_reason": "", "attempt": 0, "rejects": 0,
            "ltp": 0.0, "ltp_at": 0.0, "max_ltp": 0.0, "sl": 0.0, "tp": 0.0,
            "initial_sl": 0.0, "trail_stage": 0, "order_nos": [order["order_no"]],
            "next_try": 0.0, "blind_since": 0.0, "short_seen": 0.0, "checked_at": 0.0,
            "stale_alerted": False, "note": "test order filled", "pnl": 0.0,
            "created_at": now, "opened_at": 0.0, "closed_at": 0.0,
            "order": {"tag": "", "side": "B", "qty": order["qty"], "price": order["price"],
                      "order_no": order["order_no"], "state": "working", "sent_at": now,
                      "cancel_at": now, "filled": 0, "avg": 0.0, "reason": ""},
        }
        self.trades[t["id"]] = t
        self._save()
        self.ensure_running()
        return self.view(t)

    async def request_exit(self, trade_id: str | None = None,
                           reason: str = "MANUAL") -> list[str]:
        """Ask for one trade, or all of them, to be closed at market."""
        hit = []
        for t in self.active():
            if trade_id not in (None, t["id"]):
                continue
            t["exit_reason"] = t["exit_reason"] or reason
            t["next_try"] = 0.0
            hit.append(t["id"])
        if hit:
            self._save()
            self.ensure_running()
        return hit

    # ── sending orders ───────────────────────────────────────────────────
    async def _send(self, t: dict, side: str, qty: int, price: float, at_target: bool = False) -> None:
        now = self.clock()
        order = {"tag": "nx" + uuid.uuid4().hex[:14], "side": side, "qty": qty,
                 "price": price, "order_no": "", "state": "unknown", "sent_at": now, "at_target": at_target,
                 "cancel_at": 0.0, "filled": 0, "avg": 0.0, "reason": ""}
        t["order"] = order
        self._save()   # before the request, so a crash here can still be reconciled
        try:
            res = await self.broker.place(self.sessions[t["sid"]], {
                "symbol": t["symbol"], "segment": t["segment"], "product": t["product"],
                "side": side, "qty": qty, "price": price, "lot_size": t["lot_size"],
                "tag": order["tag"]})
        except Exception as e:
            res = {"outcome": "unknown", "reason": f"{type(e).__name__}: {e}"}
        order["reason"] = res.get("reason") or ""
        if res["outcome"] == "accepted":
            order["order_no"] = str(res.get("order_no") or "")
            order["qty"] = int(res.get("qty") or qty)
            order["state"] = "working" if order["order_no"] else "unknown"
            if order["order_no"]:
                t["order_nos"].append(order["order_no"])
        elif res["outcome"] == "rejected":
            order["state"] = "rejected"
        for kind in ("order_book", "positions"):
            self._cache.pop((kind, t["sid"]), None)
        self._save()

    async def _track_order(self, t: dict) -> None:
        """Bring t['order'] up to date from Kotak's order book, cancelling it if
        it has been waiting too long."""
        o, now = t["order"], self.clock()
        if o["state"] not in ("working", "unknown"):
            return
        book = await self.order_book(t["sid"], 0.4)
        if book is None:
            return
        row = None
        if o["order_no"]:
            row = next((r for r in book if r["order_no"] == o["order_no"]), None)
        else:
            tagged = [r for r in book if o["tag"] and r["tag"] == o["tag"]]
            # A freeze-quantity retry reuses the tag, so prefer the live order.
            row = next((r for r in tagged if r["state"] != "rejected"), None) \
                or (tagged[0] if tagged else None)
            if row:
                o["order_no"], o["qty"] = row["order_no"], row["qty"]
                o["state"] = "working"
                t["order_nos"].append(row["order_no"])
        if row is None:
            if ist_date(o["sent_at"]) != ist_date(now):
                o["state"] = "cancelled"   # the order book only covers today
            elif not o["order_no"] and now - o["sent_at"] > UNKNOWN_ORDER_S:
                lookalike = next((r for r in book if not r["tag"]
                                  and r["symbol"] == t["symbol"] and r["side"] == o["side"]
                                  and r["qty"] == o["qty"] and r["state"] != "rejected"
                                  and not self._known(r["order_no"])), None)
                if lookalike:
                    # Kotak didn't echo the tag. Following this order is safer than
                    # sending a second one.
                    if t["note"] != "unconfirmed order":
                        t["note"] = "unconfirmed order"
                        self.alert(f"{t['symbol']}: Kotak never confirmed an order, but order "
                                   f"{lookalike['order_no']} looks like it. Treating it as this trade's.")
                    o["order_no"], o["state"] = lookalike["order_no"], "working"
                    t["order_nos"].append(lookalike["order_no"])
                else:
                    o["state"] = "rejected"
                    o["reason"] = o["reason"] or "the order never reached Kotak"
            elif now - o["sent_at"] > ORDER_MISSING_S and not o.get("missing_alerted"):
                o["missing_alerted"] = True
                self.alert(f"{t['symbol']}: Kotak accepted order {o['order_no']} but it isn't in the "
                           f"order book. Check this order in the Kotak app.")
            return
        o["filled"], o["avg"] = row["filled"], row["avg"]
        o["reason"] = row["reason"] or o["reason"]
        if row["state"] != "working":
            if row["filled"] and not row["avg"] and now - o["sent_at"] < UNKNOWN_ORDER_S:
                return   # filled, but the average price hasn't landed yet
            o["state"] = row["state"]
            return
        limit = (ENTRY_TIMEOUT_S if o["side"] == "B"
                 else TARGET_TIMEOUT_S if o.get("at_target") else EXIT_TIMEOUT_S)
        wants_out = o["side"] == "B" and t["exit_reason"]
        if (now - o["sent_at"] > limit or wants_out) and now - o["cancel_at"] > CANCEL_RETRY_S:
            o["cancel_at"] = now
            self._save()
            try:
                await self.broker.cancel(self.sessions[t["sid"]], o["order_no"])
            except Exception as e:
                logger.warning(f"[exec] cancel {o['order_no']} failed: {e}")
            self._cache.pop(("order_book", t["sid"]), None)

    def _known(self, order_no: str) -> bool:
        return any(order_no in t["order_nos"] for t in self.trades.values())

    # ── finishing ────────────────────────────────────────────────────────
    def _finish_unfilled(self, t: dict, reason: str) -> None:
        t.update(state=NOT_FILLED, closed_at=self.clock(), order=None, note=reason)
        self._save()
        self.alert(f"Entry not filled: {t['symbol']} ({reason or 'cancelled'}). No position was opened.",
                   level="warn")

    def _finish(self, t: dict) -> None:
        exit_avg = t["exit_value"] / t["exited"] if t["exited"] else 0.0
        t.update(state=CLOSED, closed_at=self.clock(), order=None,
                 pnl=round((exit_avg - t["entry_avg"]) * t["exited"], 2))
        self._save()
        self.risk.book_trade(t["pnl"])
        self._cache.pop(("positions", t["sid"]), None)
        self._risk_synced[t["sid"]] = 0.0
        self.alert(f"EXIT ({t['exit_reason']}) {t['symbol']}: {t['exited']} at {exit_avg:.2f}, "
                   f"entry {t['entry_avg']:.2f}, P&L {t['pnl']:+.2f} before charges.",
                   level="success" if t["pnl"] >= 0 else "warn")

    # ── one step of one trade ────────────────────────────────────────────
    async def _step(self, t: dict, ltps: dict[str, float]) -> None:
        now = self.clock()
        ltp = ltps.get(t["token"], 0.0)
        if ltp > 0:
            t["ltp"], t["ltp_at"] = ltp, now
            if t["stale_alerted"]:
                t["stale_alerted"] = False
                self.alert(f"{t['symbol']}: price feed is back, stop loss is active again.", level="success")

        if t["state"] == PENDING:
            await self._track_order(t)
            o = t["order"]
            if o["state"] in ("filled", "cancelled", "rejected"):
                if o["filled"] <= 0:
                    self._finish_unfilled(t, o["reason"])
                    return
                self._open(t, o)
            else:
                return

        if t["state"] == OPEN:
            if market_open(now) and now - max(t["ltp_at"], t["opened_at"]) > STALE_QUOTE_S \
                    and not t["stale_alerted"]:
                t["stale_alerted"] = True
                self.alert(f"{t['symbol']}: no price from Kotak for {STALE_QUOTE_S:.0f}s, so the stop "
                           f"loss can't be checked. Watch this position in the Kotak app.")
            await self._check_external_close(t)
            if t["state"] != OPEN:
                return
            reason = t["exit_reason"] or self._exit_signal(t, ltp, now)
            if not reason or not market_open(now):
                return
            t.update(state=EXITING, exit_reason=reason, order=None, attempt=0, rejects=0,
                     next_try=0.0, target_tried=False)
            self._save()

        if t["state"] == EXITING:
            await self._work_exit(t)

    def _open(self, t: dict, o: dict) -> None:
        avg = o["avg"] or o["price"]
        t.update(state=OPEN, filled=o["filled"], entry_avg=avg, opened_at=self.clock(),
                 order=None, max_ltp=avg,
                 tp=target_price(avg, t["tp_pct"]),
                 sl=round(avg * (1 - t["sl_pct"] / 100.0), 2))
        t["initial_sl"] = t["sl"]
        self._save()
        part = "" if o["filled"] >= t["requested"] else f" (partly filled, {t['requested']} requested)"
        self.alert(f"ENTRY {t['symbol']}: {t['filled']} at {avg:.2f}{part}. "
                   f"Target {t['tp']:.2f}, stop {t['sl']:.2f}.", level="success")

    def _exit_signal(self, t: dict, ltp: float, now: float) -> str:
        if ist_minutes(now) >= AUTO_EXIT_MIN:
            return "15:20 CLOSE"
        if ltp <= 0:
            return ""
        t["max_ltp"] = max(t["max_ltp"], ltp)
        risk = t["entry_avg"] - t["initial_sl"]
        if risk > 0:
            before = t["sl"]
            if t["trail_stage"] == 0 and ltp - t["entry_avg"] >= risk:
                t["trail_stage"], t["sl"] = 1, max(t["sl"], t["entry_avg"])
            elif t["trail_stage"] >= 1:
                t["sl"] = max(t["sl"], round(t["max_ltp"] - risk, 2))
            if t["sl"] != before:
                self._save()
        if ltp >= t["tp"]:
            return "TARGET"
        if ltp <= t["sl"]:
            return "TRAILING STOP" if t["trail_stage"] else "STOP LOSS"
        return ""

    async def _held(self, t: dict, max_age: float) -> int | None:
        """How many of this trade's units Kotak still shows, or None if unsure."""
        now, left = self.clock(), t["filled"] - t["exited"]
        net = await self.net_qty(t["sid"], t["symbol"], max_age)
        if net is None:
            return None
        if net >= left:
            t["short_seen"] = 0.0
            return left
        if now - t["opened_at"] < POSITION_LAG_S:
            # The position book may not show a fresh fill yet. Trust the order
            # book, unless it shows a sale this trade didn't make.
            book = await self.order_book(t["sid"], 0.4)
            if book is None:
                return None
            bought = sum(r["filled"] for r in book if r["symbol"] == t["symbol"] and r["side"] == "B")
            sold = sum(r["filled"] for r in book if r["symbol"] == t["symbol"] and r["side"] == "S")
            if bought - sold >= left:
                return left
        if not t["short_seen"]:
            t["short_seen"] = now
            return None
        if now - t["short_seen"] < FLAT_CONFIRM_S:
            return None
        return max(0, net)

    async def _settle_external(self, t: dict, held: int) -> None:
        """The user closed some or all of this position in the Kotak app."""
        gone = t["filled"] - t["exited"] - held
        book = await self.order_book(t["sid"], 0.4) or []
        sells = [r for r in book if r["symbol"] == t["symbol"] and r["side"] == "S"
                 and r["filled"] and r["avg"] and not self._known(r["order_no"])]
        qty = sum(r["filled"] for r in sells)
        price = sum(r["filled"] * r["avg"] for r in sells) / qty if qty else (t["ltp"] or t["entry_avg"])
        t["exited"] += gone
        t["exit_value"] += gone * price
        t["short_seen"] = 0.0
        self._save()
        self.alert(f"{t['symbol']}: {gone} already closed outside the bot.", level="warn")
        if held == 0:
            t["exit_reason"] = "CLOSED IN KOTAK"
            self._finish(t)

    async def _check_external_close(self, t: dict) -> None:
        now = self.clock()
        due = 0.5 if t["short_seen"] else POSITION_CHECK_S
        if now - t["checked_at"] < due:
            return
        t["checked_at"] = now
        held = await self._held(t, 1.0)
        if held is not None and held < t["filled"] - t["exited"]:
            await self._settle_external(t, held)

    async def _work_exit(self, t: dict) -> None:
        now = self.clock()
        o = t["order"]
        if o:
            await self._track_order(t)
            if o["state"] in ("working", "unknown"):
                return
            if o["filled"]:
                t["exited"] += o["filled"]
                t["exit_value"] += o["filled"] * (o["avg"] or o["price"])
            t["order"] = None
            if not o.get("at_target"):
                t["attempt"] += 1      # the first ordinary exit starts at the normal band
            if o["state"] == "rejected":
                # A price further from LTP could be the reason, so start again
                # at the normal band.
                t["attempt"] = 0
                t["rejects"] += 1
                t["next_try"] = now + min(10.0, 2.0 ** min(t["rejects"], 5) / 2)
                self.alert(f"EXIT REJECTED for {t['symbol']}: {o['reason'] or 'no reason given'}. "
                           f"Retrying; check the Kotak app.", telegram=t["rejects"] in (1, 5, 20))
            if t["exited"] >= t["filled"]:
                self._finish(t)
                return
            self._save()
        if now < t["next_try"]:
            return
        if not market_open(now):
            return   # still EXITING, so it goes out at the next open
        left = t["filled"] - t["exited"]
        held = await self._held(t, 0.0)
        if held is None:
            t["blind_since"] = t["blind_since"] or now
            readable = await self.net_qty(t["sid"], t["symbol"], 1.0) is not None
            # Never sell when Kotak says the units are gone. If the position book
            # just can't be read, honour the stop after a short wait: the order
            # book confirmed this fill.
            if readable or now - t["blind_since"] < POSITION_BLIND_S:
                return
            held = left
        t["blind_since"] = 0.0
        if held < left:
            await self._settle_external(t, held)
            if t["state"] != EXITING:
                return
            left = held
        if t["exit_reason"] == "TARGET" and not t.get("target_tried"):
            # Ask for the target price itself: the exchange fills at that or
            # better. If buyers have already gone, take the next best price
            # rather than let the profit slip.
            t["target_tried"] = True
            await self._send(t, "S", left, t["tp"], at_target=True)
            return
        await self._send(t, "S", left, exit_price(t["ltp"] or t["entry_avg"], t["attempt"]))

    # ── loop ─────────────────────────────────────────────────────────────
    def ensure_running(self) -> None:
        if self._task is None or self._task.done():
            if self.active():
                self._task = asyncio.get_running_loop().create_task(self._run(), name="trade-manager")

    async def _run(self) -> None:
        while self.active():
            started = time.monotonic()
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("[exec] monitor step failed")
            # Follow a live order closely; otherwise check prices twice a second.
            busy = any(t["order"] or t["state"] == EXITING for t in self.active())
            await asyncio.sleep(max(0.05, (0.3 if busy else 0.5) - (time.monotonic() - started)))

    async def tick(self) -> None:
        async with self._step_lock:
            by_sid: dict[str, list[dict]] = {}
            for t in self.active():
                by_sid.setdefault(t["sid"], []).append(t)
            await asyncio.gather(*[self._tick_session(s, ts) for s, ts in by_sid.items()])

    async def _tick_session(self, sid: str, trades: list[dict]) -> None:
        if sid not in self.sessions:
            for t in trades:
                if not t["stale_alerted"]:
                    t["stale_alerted"] = True
                    self.alert(f"{t['symbol']} is open but the Kotak login has expired, so its stop "
                               f"loss is not running. Log in again or close it in the Kotak app.")
            return
        try:
            ltps = await self.broker.quotes(
                self.sessions[sid], sorted({(t["segment"], t["token"]) for t in trades}))
        except Exception as e:
            logger.warning(f"[exec] quote read failed: {type(e).__name__}: {e}")
            ltps = {}
        results = await asyncio.gather(*[self._step(t, ltps) for t in trades], return_exceptions=True)
        for t, r in zip(trades, results):
            if isinstance(r, Exception):
                logger.error(f"[exec] {t['symbol']} step failed", exc_info=r)
        now = self.clock()
        if now - self._risk_synced.get(sid, 0.0) > RISK_SYNC_S:
            await self.sync_risk(sid, 1.0)
        down = self._books_down.get(sid, 0.0)
        if down > 0 and now - down > BOOKS_DOWN_S and market_open(now):
            self._books_down[sid] = -down
            self.alert("Kotak's order and position books can't be read. The login may have expired, "
                       "so exits may not go through. Log in again and check the Kotak app.")

    def adopt_session(self, sid: str) -> None:
        """After a new login, hand trades from an expired session to it. Trades
        from a different Kotak account are left alone."""
        account = self.sessions.get(sid, {}).get("ucc", "")
        for t in self.active():
            if t["account"] and account and t["account"] != account:
                continue
            if t["sid"] != sid:
                t["sid"], t["stale_alerted"] = sid, False
        self._save()
        self.ensure_running()

    # ── account view ─────────────────────────────────────────────────────
    async def account(self, sid: str, max_age: float = 1.5) -> dict:
        orders, rows = await asyncio.gather(
            self.order_book(sid, max_age), self._read("positions", sid, max_age))
        if rows is None:
            return {"ok": False, "error": f"Kotak's position book could not be read: {self._read_error}",
                    "orders": orders}
        open_legs = sorted({(str(r.get("exSeg") or "").lower(), str(r.get("tok") or ""))
                            for r in rows if parse_position(r)["net_qty"] and r.get("tok")})
        ltps: dict[str, float] = {}
        if open_legs:
            try:
                ltps = await self.broker.quotes(self.sessions[sid], open_legs)
            except Exception as e:
                logger.warning(f"[exec] position quotes failed: {e}")
        pos = [parse_position(r, ltps.get(str(r.get("tok") or ""), 0.0)) for r in rows]
        realised = round(sum(p["realised"] for p in pos), 2)
        unrealised = round(sum(p["unrealised"] for p in pos), 2)
        self.risk.sync_realised_pnl(realised, open_cost(pos))
        return {
            "ok": True, "positions": pos, "orders": orders,
            "realised": realised, "unrealised": unrealised,
            "total": round(realised + unrealised, 2),
            "complete": all(p["priced"] for p in pos),
        }

    def view(self, t: dict) -> dict:
        """The parts of a trade the page needs."""
        left = t["filled"] - t["exited"]
        exit_avg = t["exit_value"] / t["exited"] if t["exited"] else 0.0
        if t["state"] in (OPEN, EXITING):
            open_pnl = (t["ltp"] - t["entry_avg"]) * left if t["ltp"] else 0.0
            pnl = open_pnl + t["exit_value"] - t["entry_avg"] * t["exited"]
        else:
            pnl = t["pnl"]
        return {
            "id": t["id"], "symbol": t["symbol"], "side": t["side"], "state": t["state"],
            "qty": t["filled"] or t["requested"], "open_qty": left,
            "entry_price": round(t["entry_avg"], 2), "exit_price": round(exit_avg, 2),
            "ltp": t["ltp"], "tp": t["tp"], "sl": t["sl"], "pnl": round(pnl, 2),
            "reason": t["exit_reason"] or t["note"], "auto": t["auto"],
            "price_stale": t["stale_alerted"],
            "created_at": t["created_at"], "closed_at": t["closed_at"],
        }

    def trades_view(self, sid: str) -> dict:
        today = ist_date(self.clock())
        mine = [t for t in self.trades.values() if t["sid"] == sid]
        return {
            "active": [self.view(t) for t in mine if t["state"] in ACTIVE],
            "done": [self.view(t) for t in mine if t["state"] == CLOSED
                     and ist_date(t["closed_at"]) == today],
            "alerts": self.alerts[-20:],
            "problem": self.problem,
        }
