"""The overnight practice record: right trade, right day, and no orders."""
import json
import os
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.chdir(ROOT)
import overnight
from overnight import IST, OvernightPractice, expiry_date, pick_contract, side_for

MON, TUE, WED, THU, FRI = (date(2026, 12, d) for d in (21, 22, 23, 24, 25))


class Feed:
    def __init__(self):
        self.place, self.moving, self.down, self.option, self.n = 0.95, True, False, 100.0, 0

    async def index(self):
        if self.down:
            raise RuntimeError("not logged in to Kotak")
        self.n += self.moving
        p = 25000 + 200 * self.place + 0.05 * (self.n % 2)
        return {k: {"ltp": p, "high": 25200.0, "low": 25000.0} for k in ("NIFTY", "SENSEX")}

    async def options(self, inst):
        return [{"p_symbol": f"{e}{s}{k}", "p_trd_symbol": f"X{k}{s}", "strike": float(k), "option_type": s,
                 "expiry": e, "lot_size": 0}
                for e in ("22DEC2026", "29DEC2026", "05JAN2027") for s in ("CE", "PE") for k in range(24800, 25500, 50)]

    async def quote(self, inst, token):
        return {"ltp": self.option, "bid": self.option - 1, "ask": self.option + 1}


class Practice(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.path = os.path.join(self.dir.name, "p.json")
        self.feed = Feed()
        self.p = OvernightPractice(self.feed, self.path)

    async def run_window(self, day, start, end):
        t = datetime(day.year, day.month, day.day, *start, tzinfo=IST)
        stop = t.replace(hour=end[0], minute=end[1])
        while t <= stop:
            self.p.clock = lambda t=t: t
            await self.p.tick()
            t += timedelta(seconds=10)

    async def morning(self, day):
        await self.run_window(day, (9, 16), (9, 26))

    async def afternoon(self, day):
        await self.run_window(day, (15, 9), (15, 24))

    def nifty(self):
        return [r for r in self.p.rows if r["instrument"] == "NIFTY"]

    async def test_buys_at_1520_and_sells_at_0920_next_day(self):
        await self.afternoon(MON)
        t = self.nifty()[0]
        self.assertEqual((t["status"], t["side"], t["strike"], t["expiry"], t["qty"]),
                         ("open", "CE", 25200, "2026-12-22", 65))
        self.assertEqual(t["buy"]["at"][11:16], "15:20")
        self.feed.option = 130.0
        await self.morning(TUE)
        t = self.nifty()[0]
        self.assertEqual((t["status"], t["sell"]["at"][11:16]), ("closed", "09:20"))
        self.assertAlmostEqual(t["pnl_real"], (129 - 101 - .0015 * 129 - .0003553 * 1.18 * 230 - .00003 * 101) * 65, 1)
        self.assertGreater(t["pnl_test"], t["pnl_real"])
        self.assertEqual(self.p.report()["summary"]["NIFTY"]["trades"], 1)

    async def test_uses_next_expiry_on_expiry_day(self):
        self.feed.place = 0.05
        await self.afternoon(TUE)
        self.assertEqual((self.nifty()[0]["side"], self.nifty()[0]["expiry"]), ("PE", "2026-12-29"))

    async def test_no_trade_in_the_middle_of_the_range(self):
        self.feed.place = 0.5
        await self.afternoon(MON)
        self.assertEqual([r["status"] for r in self.nifty()], ["no_trade"])

    async def test_restart_keeps_the_trade_and_does_not_repeat_it(self):
        await self.run_window(MON, (15, 17), (15, 21))
        self.p = OvernightPractice(self.feed, self.path)
        await self.run_window(MON, (15, 21), (15, 24))
        self.assertEqual(len(self.nifty()), 1)
        await self.morning(TUE)
        self.assertEqual(self.nifty()[0]["status"], "closed")

    async def test_holiday_is_waited_out(self):
        await self.afternoon(THU)
        self.feed.moving = False            # Friday 25 December: prices stand still
        await self.morning(FRI)
        await self.afternoon(FRI)
        self.assertEqual([r["status"] for r in self.nifty()], ["open"])
        self.feed.moving = True
        await self.morning(date(2026, 12, 28))
        self.assertEqual(self.nifty()[0]["status"], "closed")

    async def test_missed_morning_is_not_priced_later(self):
        await self.afternoon(MON)
        self.feed.down = True
        await self.morning(TUE)
        self.feed.down = False
        await self.afternoon(TUE)
        self.assertEqual([r["status"] for r in self.nifty()], ["no_sale_price", "open"])

    async def test_server_off_for_a_day_is_not_priced_on_the_next(self):
        await self.afternoon(MON)
        await self.morning(WED)
        self.assertEqual(self.nifty()[0]["status"], "no_sale_price")

    async def test_not_logged_in_is_recorded_as_missed(self):
        self.feed.down = True
        await self.afternoon(MON)
        await self.afternoon(date(2026, 12, 26))       # a Saturday is not a miss
        self.assertEqual([(r["status"], r["reason"]) for r in self.nifty()],
                         [("not_checked", "not logged in to Kotak")])

    async def test_missing_option_price_is_a_miss_not_a_zero(self):
        await self.afternoon(MON)
        self.feed.option = 0.0
        await self.morning(TUE)
        self.assertEqual(self.nifty()[0]["status"], "no_sale_price")
        self.assertNotIn("sell", self.nifty()[0])

    def test_damaged_file_is_kept_aside(self):
        with open(self.path, "w") as f:
            f.write("{")
        self.assertEqual(OvernightPractice(self.feed, self.path).rows, [])
        self.assertTrue([n for n in os.listdir(self.dir.name) if "unreadable" in n])

    def test_rule_and_expiry_reading(self):
        self.assertEqual([side_for(p, 200, 100) for p in (181, 180, 150, 120, 119)], ["CE", None, None, None, "PE"])
        kotak = int(datetime(2026, 12, 29, 14, 30, tzinfo=IST).timestamp()) - overnight.EPOCH_1980
        self.assertEqual(expiry_date(kotak, MON), date(2026, 12, 29))
        self.assertIsNone(pick_contract([], 25000, "CE", MON))


class Wiring(unittest.IsolatedAsyncioTestCase):
    async def test_feed_reads_kotak_replies_and_cannot_order(self):
        import main
        feed = main.PracticeFeed()
        with mock.patch.object(main, "sessions", {"a": {"created_at": "1"}}), \
             mock.patch.object(main, "_fetch_batch_quotes") as get, \
             mock.patch.object(main, "_place_order") as place:
            get.return_value = ([{"exchange_token": "Nifty 50", "ltp": "25190.5",
                                  "ohlc": {"high": "25200", "low": "25000"}}], None)
            self.assertEqual((await feed.index())["NIFTY"], {"ltp": 25190.5, "high": 25200.0, "low": 25000.0})
            with mock.patch.object(main, "_ohlc_via_yahoo") as yahoo:       # Kotak without the day's range
                yahoo.return_value = ({"high": 25210, "low": 24990}, None)
                get.return_value = ([{"exchange_token": "Nifty 50", "ltp": "25190.5"}], None)
                self.assertEqual((await feed.index())["NIFTY"], {"ltp": 25190.5, "high": 25210.0, "low": 24990.0})
            get.return_value = ([{"ltp": "100", "depth": {"buy": [{"price": "99"}], "sell": [{"price": "101"}]}}], None)
            self.assertEqual(await feed.quote("NIFTY", "1"), {"ltp": 100.0, "bid": 99.0, "ask": 101.0})
            get.return_value = ([{"ltp": "100"}], None)
            self.assertEqual(await feed.quote("NIFTY", "1"), {"ltp": 100.0, "bid": None, "ask": None})
            place.assert_not_called()
        with open("overnight.py") as f:
            src = f.read()
        for word in (".place(", "_place_order", "KotakBroker", "trade_manager"):
            self.assertFalse(word in src, word)


if __name__ == "__main__":
    unittest.main()
