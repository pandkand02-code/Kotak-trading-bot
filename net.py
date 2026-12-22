"""
Outbound connections, forced over IPv4.

Kotak only accepts calls from the IP address whitelisted for the account, which
is the server's IPv4 address. A server that also has IPv6 may use that instead
and be refused, so every outbound client is created here.
"""

from __future__ import annotations
import socket

import httpx

# For websockets.connect(), which passes it on to the socket.
IPV4_SOCKET = {"family": socket.AF_INET}


def http_client(*, limits: httpx.Limits | None = None, **kwargs) -> httpx.AsyncClient:
    """httpx.AsyncClient that only connects over IPv4. `limits` has to go to the
    transport, because httpx ignores it on the client once a transport is given."""
    extra = {"limits": limits} if limits else {}
    return httpx.AsyncClient(
        transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0", **extra), **kwargs)
