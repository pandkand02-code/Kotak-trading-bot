"""Run: python -m unittest discover -s tests"""
import asyncio
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import main
import strategy

IST = ZoneInfo("Asia/Kolkata")


def session(path, start=strategy.SESSION_START, wick=4.0):
    out = []
    for i, (a, b) in enumerate(zip(path, path[1:])):
        out.append({"m": start + 5 * i, "o": a, "h": max(a, b) + wick, "l": min(a, b) - wick, "c": b})
    return out


def flat_history(n=14):
    return [session([24000 + 60 * ((i // 6) % 2) + 10 * (i % 3) for i in range(76)]) for _ in range(n)]


def trending(sign=1, bars=60):
    """Climbs with regular dips back towards its average."""
    swing = [14] * 8 + [-18] * 4 + [35]
    path, p = [24030], 24030
    for i in range(bars):
        p += sign * swing[i % len(swing)]
        path.append(p)
    return session(path)


class Strategy(unittest.TestCase):
    def setUp(self):
        self.ctx = strategy.build_context(flat_history())

    def signals(self, bars, **kw):
        p = strategy.Params(**kw)
        return [strategy.analyze(bars[:i], self.ctx, p) for i in range(2, len(bars) + 1)]

    def test_trend_days_trade_only_with_the_trend(self):
        for sign, action, day in ((1, "BUY_CE", "TREND_UP"), (-1, "BUY_PE", "TREND_DOWN")):
            fired = [s for s in self.signals(trending(sign)) if s["action"] != "WAIT"]
            self.assertTrue(fired)
            self.assertEqual({(s["action"], s["day_type"]) for s in fired}, {(action, day)})
            self.assertTrue(all(s["target_points"] > s["stop_points"] > 0 for s in fired))

    def test_quiet_and_choppy_days_do_not_trade(self):
        quiet = session([24030 + (i % 2) for i in range(60)], wick=1)
        chop = session([24000 + 45 * (i % 2) for i in range(60)])
        for bars in (quiet, chop):
            self.assertTrue(all(s["action"] == "WAIT" for s in self.signals(bars, setups=strategy.ALL_SETUPS)))

    def test_no_entries_outside_hours(self):
        p = strategy.Params()
        for s in self.signals(trending(bars=74)):
            if s["action"] != "WAIT":
                self.assertTrue(p.first_entry_min <= s["features"]["minute"] <= p.last_entry_min)

    def test_emas_must_agree(self):
        loose = [s["action"] for s in self.signals(trending(), ema_stack=False)]
        for s, before in zip(self.signals(trending()), loose):
            order = strategy.ema_order(s["features"])
            if s["action"] != "WAIT":
                self.assertEqual(order, 1)
            elif before != "WAIT":
                self.assertNotEqual(order, 1)

    def test_zones_come_from_repeated_turns_without_looking_ahead(self):
        found = strategy.zones([], self.ctx)
        self.assertTrue(found)
        width = strategy.ZONE_WIDTH * self.ctx.avg_day_range
        self.assertTrue(all(n >= strategy.ZONE_TOUCHES and hi - lo <= width for lo, hi, n in found))
        bars = trending()
        peak = max(range(6, 40), key=lambda i: bars[i]["h"] if bars[i]["h"] >= max(
            b["h"] for b in bars[i - 6:i + 7]) else 0)
        self.assertNotIn(bars[peak]["h"], strategy.turning_points(bars[:peak + 6]))
        self.assertIn(bars[peak]["h"], strategy.turning_points(bars[:peak + 7]))

    def test_zones_are_shown_but_do_not_decide(self):
        self.assertFalse(strategy.Params().zone_room)
        shown = {c["name"]: c["used"] for c in self.signals(trending())[40]["checks"]}
        self.assertIs(shown["Resistance zone"], False)
        self.assertIs(shown["Support zone"], False)
        self.assertEqual(strategy.room_to_zone(100, 1, [(90, 95, 3), (110, 112, 3)]), 10)
        self.assertEqual(strategy.room_to_zone(100, -1, [(90, 95, 3), (110, 112, 3)]), 5)

    def test_every_decision_explains_itself(self):
        for s in self.signals(trending())[30:]:
            self.assertTrue(s["reason"])
            self.assertEqual({c["view"] for c in s["checks"]} - {"up", "down", "flat"}, set())
            self.assertIn("RSI (14)", [c["name"] for c in s["checks"] if not c["used"]])

    def test_waiting_reason_names_only_levels_still_ahead(self):
        f = {"price": 25291, "ema9": 25330, "ema20": 25367, "ema50": 25440, "or_high": 25609, "or_low": 25449,
             "minute": 755}
        ctx = strategy.Context(25760, 25533, 25562, 250)
        text = strategy._waiting_for("TREND_DOWN", "", f, ctx)
        self.assertIn("Buys PE on a bounce to about 25367", text)
        self.assertNotIn("yesterday", text)
        self.assertNotIn("opening range", text)
        self.assertIn("yesterday's low (25200)",
                      strategy._waiting_for("TREND_DOWN", "", f, strategy.Context(25760, 25200, 25562, 250)))

    def test_premium_exits_follow_the_index(self):
        near = strategy.premium_exits(24000, 24000, 110, "CE", 3 * 1440, 40, 120)
        wide = strategy.premium_exits(24000, 24000, 110, "CE", 3 * 1440, 80, 240)
        self.assertLess(near["sl_pct"], wide["sl_pct"])
        self.assertGreater(near["tp_pct"], near["sl_pct"])


class Live(unittest.TestCase):
    """The live wrapper, with market data and the clock replaced."""

    def decide(self, bars, now, history=None):
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)

        async def yahoo(_inst, days):
            rows = []
            if days == 1:
                src = [(midnight, bars)]
            else:
                src = [(midnight - timedelta(days=k + 1), s) for k, s in enumerate(history or flat_history())]
            for day, s in reversed(src):
                rows += [{"t": (day + timedelta(minutes=b["m"])).timestamp(),
                          "open": b["o"], "high": b["h"], "low": b["l"], "close": b["c"]} for b in s]
            return rows

        main._history_cache.clear()
        main._candle_cache.clear()
        with mock.patch.object(main, "_yahoo_5m", yahoo), mock.patch.object(main, "_ist_now", lambda: now):
            return asyncio.run(main._chart_decision("NIFTY"))

    def firing(self):
        ctx, bars = strategy.build_context(flat_history()), trending()
        for i in range(2, len(bars)):
            if strategy.analyze(bars[:i], ctx)["action"] != "WAIT":
                return bars[:i + 1], bars[i]["m"]      # the extra bar is still forming
        self.fail("no signal")

    def at(self, minute, second):
        return datetime(2026, 12, 21, minute // 60, minute % 60, second, tzinfo=IST)

    def test_live_matches_strategy_and_ignores_the_forming_candle(self):
        bars, close = self.firing()
        self.assertEqual(self.decide(bars, self.at(close, 20))["action"], "BUY_CE")

    def test_late_signal_waits(self):
        bars, close = self.firing()
        d = self.decide(bars, self.at(close + 3, 0))
        self.assertEqual(d["action"], "WAIT")
        self.assertIn("ago", d["reason"])

    def test_missing_data_waits(self):
        bars, close = self.firing()
        self.assertEqual(self.decide([], self.at(close, 20))["action"], "WAIT")
        self.assertEqual(self.decide(bars[:2] + bars[-3:], self.at(close, 20))["action"], "WAIT")
        self.assertEqual(self.decide(bars, self.at(close, 20), history=flat_history(2))["action"], "WAIT")

    def test_expiry_formats(self):
        now = self.at(600, 0)
        with mock.patch.object(main, "_ist_now", lambda: now):
            want = 1440 + 330
            unix = int(datetime(2026, 12, 22, 14, 30, tzinfo=IST).timestamp())
            for e in ("22-Dec-2026", "22DEC2026", str(unix), str(unix - 315511200)):
                self.assertEqual(main._minutes_to_expiry(e), want, e)

    def test_automatic_trade_buys_one_lot_with_the_charts_exits(self):
        signal = {"success": True, "action": "BUY_CE", "option_side": "CE", "chart": {
            "stop_points": 50, "target_points": 150, "features": {"price": 24000.0}}}
        chain = {"success": True, "fo_segment": "nse_fo", "expiry": "", "budget": 95000.0, "selected": {
            "strike": 24000.0, "ltp": 110.0, "lots": 13, "qty": 845, "lot_size": 65, "estimated_cost": 92950.0,
            "p_symbol": "1", "p_trd_symbol": "NIFTYTEST"}}
        enter = mock.AsyncMock(return_value={"success": True, "trade": {}})
        with mock.patch.object(main, "advanced_signal", mock.AsyncMock(return_value=signal)), \
                mock.patch.object(main, "_select_affordable_option", mock.AsyncMock(return_value=chain)), \
                mock.patch.object(main.trade_manager, "active", lambda *a: []), \
                mock.patch.object(main.risk_engine, "can_trade", lambda *a: (True, "")), \
                mock.patch.object(main.trade_manager, "enter", enter):
            r = asyncio.run(main._execute_trade_plan(main.TradeExecuteRequest(
                session_id="s", bypass_time_check=True, tp_pct=3, sl_pct=3.5)))
        self.assertTrue(r["success"])
        sent = enter.await_args.kwargs
        self.assertEqual(sent["qty"], 65)
        self.assertGreater(sent["sl_pct"], 10)
        self.assertGreater(sent["tp_pct"], sent["sl_pct"])

    def test_no_automatic_trade_without_a_chart_signal(self):
        enter = mock.AsyncMock()
        for action in ("WAIT", "BLOCKED_BY_RISK"):
            signal = {"success": True, "action": action, "option_side": None, "chart": {"reason": "range"}}
            with mock.patch.object(main, "advanced_signal", mock.AsyncMock(return_value=signal)), \
                    mock.patch.object(main.trade_manager, "active", lambda *a: []), \
                    mock.patch.object(main.trade_manager, "enter", enter):
                r = asyncio.run(main._execute_trade_plan(main.TradeExecuteRequest(
                    session_id="s", bypass_time_check=True)))
            self.assertFalse(r["success"])
        enter.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
