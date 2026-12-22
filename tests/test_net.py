"""Kotak only accepts the whitelisted IPv4 address, so nothing may use IPv6."""
import asyncio
import os
import re
import socket
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import httpx
import websockets
from net import IPV4_SOCKET, http_client


class Ipv4Only(unittest.IsolatedAsyncioTestCase):
    def test_every_live_client_comes_from_net(self):
        for name in ("main.py", "scrip.py", "streamer.py", "execution.py", "risk.py", "statefile.py", "overnight.py"):
            with open(os.path.join(ROOT, name)) as f:
                src = f.read()
            self.assertEqual(re.findall(r"httpx\.(?:AsyncClient|Client|get|post|request)\(", src), [], name)
            for call in re.findall(r"websockets\.connect\([^\n]*", src):
                self.assertIn("**IPV4_SOCKET", call, name)

    async def test_connects_over_ipv4_only(self):
        families = []

        async def reply(reader, writer):
            families.append(writer.get_extra_info("socket").family)
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            await writer.drain()
            writer.close()

        v4 = await asyncio.start_server(reply, "127.0.0.1", 0)
        port = v4.sockets[0].getsockname()[1]
        async with http_client(timeout=5) as c:
            self.assertEqual((await c.get(f"http://127.0.0.1:{port}/")).text, "ok")
        self.assertEqual(families, [socket.AF_INET])
        v4.close()

        if not socket.has_ipv6:
            return
        try:
            v6 = await asyncio.start_server(reply, "::1", 0)
        except OSError:
            return      # no IPv6 on this machine
        port = v6.sockets[0].getsockname()[1]
        async with http_client(timeout=5) as c:
            with self.assertRaises(httpx.ConnectError):
                await c.get(f"http://[::1]:{port}/")
        with self.assertRaises(OSError):
            async with websockets.connect(f"ws://[::1]:{port}/", **IPV4_SOCKET):
                pass
        v6.close()


if __name__ == "__main__":
    unittest.main()
