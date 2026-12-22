"""Order execution against a fake broker. No network, no real orders.

Run from the repository root:  python -m unittest discover -s tests
"""
import asyncio
import os
import sys
import tempfile
import unittest
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import execution
from execution import (CLOSED, EXITING, IST, NOT_FILLED, OPEN, PENDING, TradeManager,
                       exit_price, parse_order, parse_position)
from risk import RiskEngine

SYM, TOK, SEG = "NIFTY26DEC24350CE", "54321", "nse_fo"


class Clock:
    def __init__(self):
        self.t = datetime(2026, 12, 22, 11, 0, tzinfo=IST).timestamp()

    def __call__(self):
        return self.t


class FakeBroker:
    """An exchange with one price per contract. Limits fill when marketable."""

    def __init__(self, clock):
        self.clock, self.ltp, self.orders, self.pos = clock, {TOK: 100.0}, [], {}
        self.liquidity = None      # units that can still fill; None = unlimited
        self.hold = False          # accept orders but fill nothing
        self.lose_reply = False    # order goes through, reply is lost
        self.reject = ""
        self.books_down = False
        self.quotes_down = False
        self.placed = []

    def fill(self, o, qty):
        price = self.ltp[TOK]
        done = o["fldQty"]
        o["avgPrc"] = (o["avgPrc"] * done + price * qty) / (done + qty)
        o["fldQty"] += qty
        if o["fldQty"] == o["qty"]:
            o["ordSt"] = "complete"
        self.trade(o["trdSym"], o["trnsTp"], qty, price)

    def trade(self, sym, side, qty, price):
        p = self.pos.setdefault(sym, dict(trdSym=sym, tok=TOK, exSeg=SEG, flBuyQty=0, flSellQty=0,
                                          buyAmt=0.0, sellAmt=0.0, lotSz=65, multiplier=1))
        q, a = ("flBuyQty", "buyAmt") if side == "B" else ("flSellQty", "sellAmt")
        p[q] += qty
        p[a] += qty * price

    def match(self):
        for o in self.orders:
            if self.hold or o["ordSt"] != "open":
                continue
            ltp = self.ltp[TOK]
            if (o["trnsTp"] == "B" and o["prc"] < ltp) or (o["trnsTp"] == "S" and o["prc"] > ltp):
                continue
            left = o["qty"] - o["fldQty"]
            qty = left if self.liquidity is None else min(left, self.liquidity)
            if qty > 0:
                if self.liquidity is not None:
                    self.liquidity -= qty
                self.fill(o, qty)

    def manual(self, side, qty, price):
        """The user trades in the Kotak app."""
        self.orders.append(dict(nOrdNo=f"M{len(self.orders)}", trdSym=SYM, trnsTp=side, qty=qty,
                                fldQty=qty, prc=price, avgPrc=price, ordSt="complete", GuiOrdId=""))
        self.trade(SYM, side, qty, price)

    async def place(self, sess, o):
        self.placed.append(o)
        if self.reject:
            return {"outcome": "rejected", "reason": self.reject}
        row = dict(nOrdNo=f"K{len(self.orders)}", trdSym=o["symbol"], trnsTp=o["side"], qty=o["qty"],
                   fldQty=0, prc=o["price"], avgPrc=0.0, ordSt="open", GuiOrdId=o["tag"])
        self.orders.append(row)
        self.match()
        if self.lose_reply:
            self.lose_reply = False
            raise TimeoutError("read timeout")
        return {"outcome": "accepted", "order_no": row["nOrdNo"]}

    async def cancel(self, sess, order_no):
        for o in self.orders:
            if o["nOrdNo"] == order_no and o["ordSt"] == "open":
                o["ordSt"] = "cancelled"

    async def order_book(self, sess):
        self.match()
        return None if self.books_down else [dict(o) for o in self.orders]

    async def positions(self, sess):
        return None if self.books_down else [dict(p) for p in self.pos.values()]

    async def quotes(self, sess, legs):
        if self.quotes_down:
            raise TimeoutError("quotes")
        return {tok: self.ltp[tok] for _, tok in legs if tok in self.ltp}

    def net(self):
        return sum(p["flBuyQty"] - p["flSellQty"] for p in self.pos.values())


class Base(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.clock = Clock()
        self.broker = FakeBroker(self.clock)
        self.risk = RiskEngine()
        self.risk.set_loss_limit(True)
        self.risk.set_wallet(100000)
        self.risk.sync_realised_pnl(0)
        self.sessions = {"s1": {"ucc": "A"}}
        self.tm = self.manager()

    def manager(self):
        tm = TradeManager(self.broker, self.risk, self.sessions,
                          os.path.join(self.dir.name, "t.json"), clock=self.clock)
        tm.ensure_running = lambda: None     # tests drive tick() themselves
        return tm

    async def buy(self, qty=130, price=102.0, **kw):
        return await self.tm.enter("s1", symbol=SYM, segment=SEG, token=TOK, side="CE", qty=qty,
                                   lot_size=65, price=price, tp_pct=10, sl_pct=10, **kw)

    async def run_for(self, seconds, step=0.5):
        for _ in range(int(seconds / step)):
            await self.tm.tick()
            self.clock.t += step
            self.assertGreaterEqual(self.broker.net(), 0, "went short")

    def only(self):
        (t,) = self.tm.trades.values()
        return t

    async def opened(self, **kw):
        self.assertTrue((await self.buy(**kw))["success"])
        await self.run_for(1)
        self.assertEqual(self.only()["state"], OPEN)
        return self.only()


class Entries(Base):
    async def test_uses_real_fill_price_not_limit(self):
        t = await self.opened()
        self.assertEqual((t["filled"], t["entry_avg"], t["tp"], t["sl"]), (130, 100.0, 110.0, 90.0))

    async def test_unfilled_entry_is_cancelled_and_never_sold(self):
        self.broker.hold = True
        await self.buy()
        await self.run_for(15)
        self.assertEqual(self.only()["state"], NOT_FILLED)
        self.assertEqual([o["side"] for o in self.broker.placed], ["B"])
        self.assertEqual(self.broker.orders[0]["ordSt"], "cancelled")
        self.assertEqual(self.risk.s.trades_today, 0)

    async def test_partial_fill_tracks_and_sells_only_what_filled(self):
        self.broker.liquidity = 65
        await self.buy()
        await self.run_for(12)
        t = self.only()
        self.assertEqual((t["state"], t["filled"]), (OPEN, 65))
        self.broker.liquidity = None
        self.broker.ltp[TOK] = 85.0
        await self.run_for(3)
        self.assertEqual(t["state"], CLOSED)
        self.assertEqual(self.broker.placed[-1]["qty"], 65)
        self.assertEqual(self.broker.net(), 0)

    async def test_lost_reply_does_not_duplicate_the_order(self):
        self.broker.lose_reply = True
        self.assertTrue((await self.buy())["success"])
        await self.run_for(10)
        self.assertEqual(self.only()["state"], OPEN)
        self.assertEqual(len(self.broker.placed), 1)

    async def test_rejection_opens_nothing(self):
        self.broker.reject = "margin shortfall"
        res = await self.buy()
        self.assertFalse(res["success"])
        self.assertEqual(self.tm.active(), [])

    async def test_auto_entry_blocked_while_one_is_open(self):
        await self.opened()
        self.assertFalse((await self.buy(auto=True))["success"])

    async def test_two_simultaneous_auto_entries_place_one_order(self):
        res = await asyncio.gather(self.buy(auto=True), self.buy(auto=True))
        self.assertEqual(sorted(r["success"] for r in res), [False, True])
        self.assertEqual(len(self.broker.placed), 1)


class Exits(Base):
    async def test_stop_loss_target_and_trailing(self):
        for path, reason, pnl in (([89.0], "STOP LOSS", -1430), ([111.0], "TARGET", 1430)):
            with self.subTest(reason):
                self.setUp()
                t = await self.opened()
                for p in path:
                    self.broker.ltp[TOK] = p
                    await self.run_for(3)
                self.assertEqual((t["state"], t["exit_reason"], t["pnl"]), (CLOSED, reason, pnl))
        self.setUp()
        self.assertTrue((await self.tm.enter("s1", symbol=SYM, segment=SEG, token=TOK, side="CE", qty=65,
                         lot_size=65, price=102.0, tp_pct=50, sl_pct=10))["success"])
        await self.run_for(1)
        for p in (110.0, 120.0, 111.0):
            self.broker.ltp[TOK] = p
            await self.run_for(1)
        self.assertEqual(self.only()["sl"], 110.0)
        self.broker.ltp[TOK] = 109.0
        await self.run_for(3)
        self.assertEqual(self.only()["exit_reason"], "TRAILING STOP")

    async def test_target_exit_asks_for_the_target_price(self):
        t = await self.opened()
        self.broker.ltp[TOK] = 110.4
        await self.run_for(3)
        self.assertEqual((self.broker.placed[-1]["price"], t["state"], t["exit_reason"]), (110.0, CLOSED, "TARGET"))
        self.assertEqual(len(self.broker.placed), 2)

    async def test_missed_target_takes_the_next_best_price(self):
        t = await self.opened()
        real = self.broker.place

        async def drop_first(sess, o):
            if o["side"] == "S":
                self.broker.ltp[TOK] = 109.0     # the price falls back as the order arrives
            return await real(sess, o)
        self.broker.place = drop_first
        self.broker.ltp[TOK] = 110.2
        await self.run_for(8)
        sells = [o["price"] for o in self.broker.placed if o["side"] == "S"]
        self.assertEqual(sells, [110.0, exit_price(109.0, 0)])
        self.assertEqual((t["state"], t["pnl"], self.broker.net()), (CLOSED, 1170, 0))

    def test_target_is_a_valid_price_above_entry(self):
        self.assertEqual(execution.target_price(101.0, 3), 104.05)
        self.assertEqual(execution.target_price(0.35, 3), 0.40)

    async def test_unfilled_exit_is_repriced_until_flat(self):
        t = await self.opened()
        self.broker.hold = True
        self.broker.ltp[TOK] = 88.0
        await self.run_for(4)
        self.assertEqual(t["state"], EXITING)
        self.broker.hold = False
        await self.run_for(8)
        sells = [o for o in self.broker.placed if o["side"] == "S"]
        self.assertGreater(len(sells), 1)
        self.assertLess(sells[1]["price"], sells[0]["price"])
        self.assertEqual((t["state"], self.broker.net()), (CLOSED, 0))

    async def test_partial_exit_sells_only_the_rest(self):
        t = await self.opened()
        self.broker.ltp[TOK], self.broker.liquidity = 88.0, 65
        await self.run_for(5)
        self.broker.liquidity = None
        await self.run_for(8)
        self.assertEqual((t["state"], t["exited"], self.broker.net()), (CLOSED, 130, 0))

    async def test_lost_exit_reply_does_not_sell_twice(self):
        t = await self.opened()
        self.broker.lose_reply = True
        self.broker.ltp[TOK] = 88.0
        await self.run_for(12)
        self.assertEqual((t["state"], self.broker.net()), (CLOSED, 0))
        self.assertEqual(sum(o["side"] == "S" for o in self.broker.placed), 1)

    async def test_position_closed_in_kotak_app_is_not_sold_again(self):
        t = await self.opened()
        self.clock.t += 20
        self.broker.manual("S", 130, 105.0)
        self.broker.ltp[TOK] = 80.0      # the stop would fire at the same moment
        await self.run_for(15)
        self.assertEqual((t["state"], t["exit_reason"], t["pnl"]), (CLOSED, "CLOSED IN KOTAK", 650))
        self.assertEqual(self.broker.net(), 0)

    async def test_part_closed_in_kotak_app(self):
        t = await self.opened()
        self.clock.t += 20
        self.broker.manual("S", 65, 105.0)
        await self.run_for(10)
        self.broker.ltp[TOK] = 85.0
        await self.run_for(5)
        self.assertEqual((t["state"], self.broker.placed[-1]["qty"], self.broker.net()), (CLOSED, 65, 0))

    async def test_rejected_exit_keeps_retrying(self):
        t = await self.opened()
        self.broker.reject, self.broker.ltp[TOK] = "RMS block", 88.0
        await self.run_for(10)
        self.assertEqual(t["state"], EXITING)
        self.broker.reject = ""
        await self.run_for(15)
        self.assertEqual((t["state"], self.broker.net()), (CLOSED, 0))

    async def test_restart_resumes_the_stop(self):
        await self.opened()
        self.tm = self.manager()
        self.broker.ltp[TOK] = 88.0
        await self.run_for(5)
        self.assertEqual((self.only()["state"], self.broker.net()), (CLOSED, 0))

    async def test_restart_with_an_order_in_flight(self):
        self.broker.hold = True
        await self.buy()
        self.tm = self.manager()
        self.assertEqual(self.only()["state"], PENDING)
        self.broker.hold = False
        await self.run_for(3)
        self.assertEqual(self.only()["state"], OPEN)
        self.assertEqual(len(self.broker.placed), 1)

    async def test_new_login_takes_over_open_trades(self):
        t = await self.opened()
        self.sessions.clear()
        await self.run_for(1)
        self.assertIn("login has expired", self.tm.alerts[-1]["text"])
        self.sessions["other"] = {"ucc": "B"}
        self.tm.adopt_session("other")
        self.assertEqual(t["sid"], "s1")
        self.sessions["s2"] = {"ucc": "A"}
        self.tm.adopt_session("s2")
        self.broker.ltp[TOK] = 88.0
        await self.run_for(5)
        self.assertEqual(t["state"], CLOSED)

    async def test_time_exit(self):
        t = await self.opened()
        self.clock.t = datetime(2026, 12, 22, 15, 20, tzinfo=IST).timestamp()
        await self.run_for(5)
        self.assertEqual((t["state"], t["exit_reason"]), (CLOSED, "15:20 CLOSE"))

    async def test_square_off_cancels_a_pending_entry(self):
        self.broker.hold = True
        await self.buy()
        await self.tm.request_exit()
        await self.run_for(5)
        self.assertEqual(self.only()["state"], NOT_FILLED)

    async def test_price_and_book_outages_are_reported(self):
        await self.opened()
        self.broker.quotes_down = self.broker.books_down = True
        await self.run_for(40)
        text = " ".join(a["text"] for a in self.tm.alerts)
        self.assertIn("stop loss can't be checked", text)
        self.assertIn("books can't be read", text)

    async def test_stop_still_works_when_only_positions_are_unreadable(self):
        t = await self.opened()

        async def down(sess):
            return None
        self.broker.positions = down
        self.broker.ltp[TOK] = 88.0
        await self.run_for(12)
        self.assertEqual(t["state"], CLOSED)


class ProfitAndLoss(Base):
    def pos(self, **kw):
        return dict(trdSym=SYM, tok=TOK, exSeg=SEG, lotSz="65", multiplier="1", genNum="1",
                    genDen="1", prcNum="1", prcDen="1", **kw)

    def test_open_position_is_not_a_loss(self):
        p = parse_position(self.pos(flBuyQty="65", buyAmt="6500.00"), 101.0)
        self.assertEqual((p["realised"], p["unrealised"], p["avg_price"]), (0, 65, 100))

    def test_total_matches_kotak_formula(self):
        p = parse_position(self.pos(cfBuyQty="65", cfBuyAmt="6000", flBuyQty="65", buyAmt="7000",
                                    flSellQty="65", sellAmt="7150"), 120.0)
        self.assertAlmostEqual(p["pnl"], (7150 - 13000) + 65 * 120, places=2)
        self.assertEqual((p["net_qty"], p["realised"]), (65, 650))

    async def test_account_total_and_missing_price(self):
        self.broker.manual("B", 65, 100.0)
        self.broker.ltp[TOK] = 90.0
        a = await self.tm.account("s1")
        self.assertEqual((a["realised"], a["unrealised"], a["total"], a["complete"]), (0, -650, -650, True))
        self.broker.quotes_down = True
        self.assertFalse((await self.tm.account("s1"))["complete"])

    async def test_booked_pnl_is_counted_once(self):
        await self.opened()
        self.broker.ltp[TOK] = 88.0
        await self.run_for(5)
        await self.tm.account("s1", 0)
        self.assertEqual(self.risk.s.realised_pnl, -1560)
        self.assertEqual((self.risk.s.trades_today, self.risk.s.losses_today), (1, 1))

    def test_order_parsing(self):
        o = parse_order(dict(nOrdNo=1, qty=65, fldQty=0, ordSt="rejected", rejRsn="no margin"))
        self.assertEqual((o["state"], o["reason"]), ("rejected", "no margin"))
        self.assertEqual(parse_order(dict(qty=65, fldQty=0, ordSt="complete"))["filled"], 65)
        self.assertEqual(parse_order(dict(qty=65, ordSt="cancel pending"))["state"], "working")

    def test_exit_price_bands(self):
        self.assertEqual(exit_price(100.0, 0), 98.0)
        self.assertEqual(exit_price(0.05, 0), 0.05)
        self.assertLess(exit_price(100.0, 2), exit_price(100.0, 1))


class DailyLossLimit(Base):
    async def test_real_loss_over_the_limit_blocks_new_trades(self):
        self.broker.manual("B", 650, 100.0)
        self.broker.manual("S", 650, 68.0)       # -20,800 on a 100,000 wallet
        res = await self.buy()
        self.assertFalse(res["success"])
        self.assertIn("daily loss cap", res["error"])
        self.assertEqual(self.broker.placed, [])

    async def test_open_position_does_not_trip_it(self):
        self.broker.manual("B", 650, 100.0)      # 65,000 spent, nothing lost
        await self.tm.account("s1")
        self.assertFalse(self.risk.s.halted)

    async def test_unreadable_pnl_blocks_new_trades(self):
        self.broker.books_down = True
        self.assertFalse((await self.buy())["success"])

    async def test_switch_off_then_on(self):
        self.risk._settings_path = os.path.join(self.dir.name, "risk.json")
        self.broker.manual("B", 650, 100.0)
        self.broker.manual("S", 650, 68.0)
        self.assertFalse((await self.buy())["success"])
        self.risk.set_loss_limit(False)
        self.assertTrue((await self.buy())["success"])
        await self.run_for(1)
        t = self.only()
        self.broker.ltp[TOK] = 85.0              # the trade's own stop still works
        await self.run_for(5)
        self.assertEqual((t["state"], t["exit_reason"]), (CLOSED, "STOP LOSS"))
        self.assertFalse(RiskEngine(settings_path=self.risk._settings_path).s.loss_limit_on)
        self.risk.set_loss_limit(True)
        self.assertTrue(RiskEngine(settings_path=self.risk._settings_path).s.loss_limit_on)
        self.assertIn("daily loss cap", (await self.buy())["error"])

    async def test_off_by_default_and_trades_past_a_big_loss(self):
        self.risk = self.tm.risk = RiskEngine()
        self.risk.set_wallet(100000)
        self.broker.manual("B", 650, 100.0)
        self.broker.manual("S", 650, 60.0)
        self.assertTrue((await self.buy())["success"])
        self.assertFalse(self.risk.s.halted)
        self.assertEqual(self.risk.s.realised_pnl, -26000)     # still reported

    def test_saved_choice(self):
        path = os.path.join(self.dir.name, "risk.json")
        for text, on in (('{"loss_limit_on": true}', False),       # saved by the old default
                         ('{"loss_limit_enabled": true}', True), ("{oops", True)):
            with open(path, "w") as f:
                f.write(text)
            self.assertEqual(RiskEngine(settings_path=path).s.loss_limit_on, on, text)

    def test_loss_is_measured_against_the_start_of_day_wallet(self):
        for order in ("wallet first", "pnl first"):
            r = RiskEngine()
            r.set_loss_limit(True)
            steps = [lambda: r.set_wallet(3612), lambda: r.sync_realised_pnl(-900)]
            for step in steps if order == "wallet first" else reversed(steps):
                step()
            self.assertEqual(r.s.day_start, 4512, order)
            self.assertFalse(r.s.halted)        # 19.9%, not 24.9%
            r.sync_realised_pnl(-1414)
            self.assertTrue(r.s.halted)
            self.assertEqual(r.s.day_start, 4512)
        r = RiskEngine()
        r.sync_realised_pnl(-100, open_cost=2000)
        r.set_wallet(3000)
        self.assertEqual(r.s.day_start, 5100)

    def test_new_day_starts_afresh_and_keeps_the_choice(self):
        self.risk.sync_realised_pnl(-50000)
        self.assertTrue(self.risk.s.halted)
        self.risk.s.day_start_date = "2020-01-01"
        self.risk.ensure_day_rolled()
        self.assertEqual((self.risk.s.halted, self.risk.s.day_start, self.risk.s.loss_limit_on), (False, 0, True))

    def test_switch_does_not_undo_the_profit_lock(self):
        self.risk.sync_realised_pnl(31000)
        self.risk.set_loss_limit(False)
        self.assertTrue(self.risk.s.halted)


if __name__ == "__main__":
    unittest.main()
