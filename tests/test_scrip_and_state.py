"""Kotak's contract file must stay small in memory, and saved state must survive
a sudden power-off."""
import asyncio
import json
import os
import sys
import tempfile
import tracemalloc
import unittest
from datetime import date
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import httpx
import scrip
import statefile
from execution import TradeManager
from risk import RiskEngine
from scrip import ScripMaster

HEAD = "pSymbol,pSymbolName,pTrdSymbol,pOptionType,dStrikePrice;,lExpiryDate ,iLotSize,extra"
ROWS = ["101,NIFTY,NIFTY26DEC24350CE,CE,2435000.000000;,4102444800,65,x",
        "102,NIFTY,NIFTY26DEC24350PE,PE,2435000,4102444800,65,x",
        "103,NIFTY,NIFTY27JAN24350CE,CE,2435000,4105123200,65,x",
        "104,NIFTY,NIFTY26DECFUT,XX,0,4102444800,65,x",
        "105,TCS,TCS26DEC4000CE,CE,400000,4102444800,175,x"]


class Contracts(unittest.IsolatedAsyncioTestCase):
    def master(self, text, status=200):
        def handler(req):
            if "file-paths" in str(req.url):
                return httpx.Response(200, json={"data": {"filesPaths": ["http://x/nse_fo.csv"]}})
            return httpx.Response(status, text=text)
        p = mock.patch.object(scrip, "http_client",
                              lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        p.start()
        self.addCleanup(p.stop)
        return ScripMaster()

    async def test_chain_and_future(self):
        m = self.master("\r\n".join([HEAD] + ROWS))
        sess = {"base_url": "http://x"}
        c = await m.find_atm_chain(sess, "NIFTY", 24360, n=1)
        self.assertEqual((c["atm"], c["expiry"]), (24350, "4102444800"))
        self.assertEqual(c["strikes"], [{
            "strike": 24350.0,
            "ce": {"p_symbol": "101", "p_trd_symbol": "NIFTY26DEC24350CE", "lot_size": 65},
            "pe": {"p_symbol": "102", "p_trd_symbol": "NIFTY26DEC24350PE", "lot_size": 65}}])
        self.assertEqual((await m.nearest_future(sess, "nifty", "nse_fo"))["p_symbol"], "104")

    async def test_earlier_days_are_dropped(self):
        m = self.master("\n".join([HEAD] + ROWS))
        m._cache[("bse_fo", "2020-01-01")] = m._options[("bse_fo", "2020-01-01", "SENSEX")] = ["old"]
        await m.options_for({"base_url": "http://x"}, "NIFTY")
        today = date.today().isoformat()
        self.assertEqual([k[1] for k in [*m._cache, *m._options]], [today, today])

    async def test_failed_download_leaves_nothing_behind(self):
        with tempfile.TemporaryDirectory() as d, mock.patch.object(tempfile, "tempdir", d):
            m = self.master("busy", status=503)
            with self.assertRaisesRegex(RuntimeError, "503"):
                await m.load({"base_url": "http://x"})
            self.assertEqual((os.listdir(d), m._cache), ([], {}))

    def test_memory_stays_small(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "big.csv")
            with open(path, "w") as f:
                f.write(HEAD + "".join(f",c{i}" for i in range(60)) + "\n")
                for i in range(10000):
                    f.write(f"{i},NIFTY,NIFTY{i}CE,CE,{i}00,4102444800,65,x" + f",value{i}" * 60 + "\n")
            tracemalloc.start()
            rows = ScripMaster._parse(path)
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
        self.assertEqual(len(rows), 10000)
        self.assertLess(peak, 8e6)     # full rows took over 40 MB


class SavedState(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.path = os.path.join(d.name, "trades.json")

    def manager(self):
        return TradeManager(None, RiskEngine(), {}, self.path)

    def test_contents_reach_the_disk_before_the_swap(self):
        steps = []
        real_sync, real_replace = os.fsync, os.replace
        with mock.patch.object(os, "fsync", lambda fd: (steps.append("sync"), real_sync(fd))), \
             mock.patch.object(os, "replace", lambda a, b: (steps.append("swap"), real_replace(a, b))):
            statefile.write_json(self.path, [1])
        self.assertEqual(steps, ["sync", "swap", "sync"])
        self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o600)

    def test_failed_write_keeps_the_old_file(self):
        statefile.write_json(self.path, [1])
        with self.assertRaises(TypeError):
            statefile.write_json(self.path, [object()])
        with open(self.path) as f:
            self.assertEqual(json.load(f), [1])

    def test_damaged_trades_warn_and_keep_warning_after_another_restart(self):
        for text in ("", "\0\0\0", "{oops", '[{"id": "T1"}]', "5"):
            with self.subTest(text):
                self.setUp()
                with open(self.path, "w") as f:
                    f.write(text)
                for _ in range(2):
                    m = self.manager()
                    m.announce_problem()
                    self.assertIn("NO STOP LOSS", m.trades_view("s")["problem"])
                    self.assertIn("NO STOP LOSS", m.alerts[-1]["text"])

    def test_no_warning_normally(self):
        self.assertEqual(self.manager().problem, "")
        statefile.write_json(self.path, [])
        self.assertEqual(self.manager().problem, "")

    def test_unsaveable_trades_alert_once(self):
        m = self.manager()
        m.path = os.path.join(self.path, "missing", "t.json")
        m._save()
        m._save()
        self.assertEqual(["can't be saved" in a["text"] for a in m.alerts], [True])

    def test_state_files_are_only_written_safely(self):
        for name in ("main.py", "risk.py", "execution.py"):
            with open(os.path.join(ROOT, name)) as f:
                self.assertNotIn("json.dump(", f.read(), name)


if __name__ == "__main__":
    unittest.main()
