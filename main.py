from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
import os
import httpx, json, asyncio, time, re, sqlite3, hashlib, html, math
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo
from collections import deque
from pydantic import BaseModel
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def safe_json(r: httpx.Response):
    text = (r.text or "").strip()
    ctype = r.headers.get("content-type", "")
    if not text:
        return None, f"empty body (HTTP {r.status_code})"
    try:
        return r.json(), None
    except (json.JSONDecodeError, ValueError):
        snippet = text[:300].replace("\n", " ").replace("\r", " ")
        return None, f"non-JSON body (HTTP {r.status_code}, content-type={ctype}): {snippet}"

def _clean_symbol(s: str) -> str:
    if not s:
        return ""
    return s.lower().replace(" ", "").replace("_", "").replace("-", "").strip()

app = FastAPI(title="NEXUS Trading Bot v3")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

class RateLimiter:
    def __init__(self):
        self.general_window  = deque()
        self.general_limit   = 9
        self.general_period  = 1.0
        self._lock = asyncio.Lock()
        self._last_request_time = 0.0
        self._min_spacing = 0.12
        self.order_window    = deque()
        self.order_limit     = 200
        self.order_period    = 60.0
        self.total_blocked   = 0
        self.total_allowed   = 0

    def _clean(self, dq: deque, period: float) -> None:
        cutoff = time.monotonic() - period
        while dq and dq[0] < cutoff:
            dq.popleft()

    async def acquire_slot(self):
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_request_time
            if elapsed < self._min_spacing:
                delay = self._min_spacing - elapsed
                await asyncio.sleep(delay)
                now = time.monotonic()
            self._clean(self.general_window, self.general_period)
            while len(self.general_window) >= self.general_limit:
                oldest = self.general_window[0]
                wait_time = (oldest + self.general_period) - now
                if wait_time > 0:
                    await asyncio.sleep(wait_time)
                now = time.monotonic()
                self._clean(self.general_window, self.general_period)
            self.general_window.append(now)
            self._last_request_time = now
            self.total_allowed += 1

    def check_order(self) -> bool:
        now = time.monotonic()
        self._clean(self.order_window, self.order_period)
        if len(self.order_window) >= self.order_limit:
            self.total_blocked += 1
            logger.warning(f"[RATE LIMIT] Order limit hit: {len(self.order_window)}/{self.order_limit} orders/min")
            return False
        self.order_window.append(now)
        return True

    def status(self) -> dict:
        now = time.monotonic()
        self._clean(self.general_window, self.general_period)
        self._clean(self.order_window, self.order_period)
        gen_used  = len(self.general_window)
        ord_used  = len(self.order_window)
        return {
            "general_api":  {"used": gen_used,  "limit": self.general_limit,  "period": "1s",  "remaining": self.general_limit - gen_used},
            "order_api":    {"used": ord_used,   "limit": self.order_limit,    "period": "60s", "remaining": self.order_limit - ord_used},
            "total_allowed": self.total_allowed,
            "total_blocked": self.total_blocked,
        }

rl = RateLimiter()

@app.get("/rate_limit/status")
async def rate_limit_status():
    return rl.status()

@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    path = request.url.path
    protected = ["/auth/", "/wallet/", "/quotes/", "/orders/", "/positions", "/trades", "/chain/", "/scrip/"]
    if any(path.startswith(p) for p in protected):
        try:
            await rl.acquire_slot()
        except Exception as e:
            return JSONResponse(status_code=429, content={"error": "Rate limiter queue delay failed", "detail": str(e)})
    response = await call_next(request)
    s = rl.status()
    response.headers["X-RateLimit-General-Used"]      = str(s["general_api"]["used"])
    response.headers["X-RateLimit-General-Remaining"]  = str(s["general_api"]["remaining"])
    response.headers["X-RateLimit-Orders-Used"]        = str(s["order_api"]["used"])
    response.headers["X-RateLimit-Orders-Remaining"]   = str(s["order_api"]["remaining"])
    return response

KOTAK_LOGIN_URL    = "https://mis.kotaksecurities.com/login/1.0/tradeApiLogin"
KOTAK_VALIDATE_URL = "https://mis.kotaksecurities.com/login/1.0/tradeApiValidate"
NEO_FIN_KEY        = "neotradeapi"
sessions: dict     = {}

# NSE/BSE-published per-order "freeze quantity" caps (conservative fallback values —
# exchanges revise these periodically; /orders/place also auto-retries using the
# exchange's own live-reported limit if a specific scrip's real cap differs from this).
FREEZE_QTY_FALLBACK = {"NIFTY": 1800, "SENSEX": 1000, "BANKNIFTY": 900}

# Telegram trade-notification bot. Set these as real environment variables on the
# droplet (e.g. via pm2's env config or a .env loaded before startup) — do NOT
# hardcode your real token/chat_id directly in this file if you ever share it or
# push it somewhere public, since the token alone lets anyone post as your bot.
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = os.environ.get("TELEGRAM_CHAT_ID", "")

async def _send_telegram_message(text: str) -> dict:
    """Fire-and-forget trade notification to Telegram. Silently no-ops (returns
    ok:False with a clear reason) if the bot isn't configured yet, rather than
    raising — a missing Telegram config should never block or crash a real trade."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return {"ok": False, "error": "TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not configured"}
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        async with http_client(timeout=10) as c:
            r = await c.post(url, json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            })
        data, err = safe_json(r)
        if err or not (isinstance(data, dict) and data.get("ok")):
            logger.warning(f"telegram send failed: http={r.status_code} body={(r.text or '')[:200]}")
            return {"ok": False, "error": err or (data.get("description") if isinstance(data, dict) else "unknown")}
        return {"ok": True}
    except httpx.HTTPError as e:
        logger.warning(f"telegram send transport error: {e}")
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}

class TelegramNotifyRequest(BaseModel):
    text: str

@app.post("/notify/telegram")
async def notify_telegram(req: TelegramNotifyRequest):
    """Generic notification endpoint the frontend calls for entry/exit/daily-summary
    messages, so all Telegram formatting logic can live in one place server-side."""
    result = await _send_telegram_message(req.text)
    return result

SESSIONS_FILE = os.environ.get("SESSIONS_FILE", "sessions.json")
SESSION_TTL_HOURS = int(os.environ.get("SESSION_TTL_HOURS", "20"))

def _sessions_save() -> None:
    try:
        with open(SESSIONS_FILE, "w") as f:
            json.dump(sessions, f)
    except OSError as e:
        logger.warning(f"sessions persist failed: {e}")

def _sessions_load() -> None:
    if not os.path.exists(SESSIONS_FILE):
        return
    try:
        with open(SESSIONS_FILE) as f:
            loaded = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        logger.warning(f"sessions load failed: {e}")
        return
    cutoff = datetime.now().timestamp() - SESSION_TTL_HOURS * 3600
    kept = 0
    for sid, sess in loaded.items():
        try:
            ts = datetime.fromisoformat(sess.get("created_at", "")).timestamp()
        except ValueError:
            continue
        if ts >= cutoff:
            sessions[sid] = sess
            kept += 1
    logger.info(f"sessions loaded: {kept}/{len(loaded)} from {SESSIONS_FILE}")

@app.on_event("startup")
async def _on_startup():
    _sessions_load()
    _news_db_init()
    trade_manager.ensure_running()   # resume stops for trades left open by a restart

from streamer import KotakStreamer
streamers: dict[str, KotakStreamer] = {}

from scrip import ScripMaster
from risk import RiskEngine
from net import http_client
from execution import TradeManager, num
from ticks import TickRecorder
import strategy
scrip_master = ScripMaster()
risk_engine = RiskEngine(settings_path=os.environ.get("RISK_SETTINGS_FILE", "risk_settings.json"))
tick_recorder = TickRecorder()

# One pooled client for Kotak calls. Opening a new HTTPS connection for every
# request adds a TLS handshake to each order and price check.
_kotak_client: httpx.AsyncClient | None = None

def kotak_client() -> httpx.AsyncClient:
    global _kotak_client
    if _kotak_client is None or _kotak_client.is_closed:
        _kotak_client = http_client(
            timeout=httpx.Timeout(10.0, connect=5.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10, keepalive_expiry=60),
        )
    return _kotak_client

@app.on_event("shutdown")
async def _on_shutdown():
    if _kotak_client is not None:
        await _kotak_client.aclose()

def _book_headers(sess: dict) -> dict:
    return {"Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY}

async def _kotak_book(sess: dict, name: str) -> list[dict]:
    """Read orders, positions or trades. An empty book is [], and anything that
    can't be trusted (error, expired login, odd shape) raises."""
    r = await kotak_client().get(f"{sess['base_url']}/quick/user/{name}", headers=_book_headers(sess))
    data, err = safe_json(r)
    if err or not isinstance(data, dict):
        raise RuntimeError(err or "unexpected reply shape")
    rows = data.get("data")
    if str(data.get("stat", "Ok")).lower() == "ok" and isinstance(rows, list):
        return [x for x in rows if isinstance(x, dict)]
    text = " ".join(str(data.get(k) or "") for k in ("emsg", "errMsg", "message", "stat")).lower()
    if r.status_code < 500 and any(s in text for s in ("no data", "no record", "no position", "no order")):
        return []
    raise RuntimeError(f"HTTP {r.status_code}: {str(data)[:200]}")

async def _option_ltps(sess: dict, legs: list[tuple[str, str]]) -> dict[str, float]:
    """LTP for many contracts, 50 per request. Contracts Kotak leaves out of a
    batch reply are asked for one at a time; ones with no price are omitted."""
    c = kotak_client()
    legs = list(dict.fromkeys(legs))
    out: dict[str, float] = {}

    async def batch(part):
        data, err = await _fetch_batch_quotes(c, sess, [f"{seg}|{tok}" for seg, tok in part], "ltp")
        if err or not isinstance(data, list):
            return
        wanted = {tok for _, tok in part}
        for item in data:
            if not isinstance(item, dict):
                continue
            tok = str(item.get("exchange_token") or "")
            if not tok and len(part) == 1:
                tok = part[0][1]
            ltp = num(item.get("ltp"))
            if tok in wanted and ltp > 0:
                out[tok] = ltp

    await asyncio.gather(*[batch(legs[i:i + 50]) for i in range(0, len(legs), 50)])
    missing = [leg for leg in legs if leg[1] not in out]
    if len(legs) > 1 and missing and (not out or len(missing) <= 8):
        for i in range(0, len(missing), 8):
            part = missing[i:i + 8]
            got = await asyncio.gather(*[_ltp_via_script_details(c, sess, tok, seg) for seg, tok in part])
            out.update({tok: ltp for (_, tok), (ltp, _e) in zip(part, got) if ltp and ltp > 0})
            if i + 8 < len(missing):
                await asyncio.sleep(1.0)
    return out

class KotakBroker:
    """What execution.TradeManager needs from Kotak."""

    async def place(self, sess: dict, o: dict) -> dict:
        if not rl.check_order():
            return {"outcome": "rejected", "reason": "too many orders this minute"}
        res = await _place_order(sess, OrderRequest(
            session_id="", trading_symbol=o["symbol"], transaction_type=o["side"],
            quantity=str(o["qty"]), order_type="L", price=f"{o['price']:.2f}",
            product=o["product"], exchange_segment=o["segment"],
            lot_size=o["lot_size"], tag=o["tag"]))
        if res.get("stat") == "Ok" and res.get("nOrdNo"):
            return {"outcome": "accepted", "order_no": res["nOrdNo"], "qty": res.get("placed_qty")}
        reason = str(res.get("emsg") or res.get("errMsg") or res.get("message") or res.get("error") or "")
        # Only a parsed refusal, or a connection that never opened, proves the
        # order isn't live. Everything else has to be looked up.
        refused = res.get("stat") not in (None, "Ok") and "error" not in res and "raw" not in res
        never_sent = reason.startswith(("ConnectError", "ConnectTimeout", "PoolTimeout"))
        return {"outcome": "rejected" if refused or never_sent else "unknown",
                "reason": reason or "Kotak refused the order"}

    async def cancel(self, sess: dict, order_no: str) -> None:
        await _cancel_order(sess, order_no)

    async def order_book(self, sess: dict):
        return await _kotak_book(sess, "orders")

    async def positions(self, sess: dict):
        return await _kotak_book(sess, "positions")

    async def quotes(self, sess: dict, legs: list[tuple[str, str]]) -> dict[str, float]:
        return await _option_ltps(sess, legs)

async def _notify_trade(text: str) -> None:
    await _send_telegram_message(html.escape(text))

trade_manager = TradeManager(
    KotakBroker(), risk_engine, sessions,
    os.environ.get("TRADES_FILE", "trades_state.json"), notify=_notify_trade,
)

async def get_streamer(sid: str) -> KotakStreamer:
    sess = get_session(sid)
    s = streamers.get(sid)
    if s is None:
        s = KotakStreamer(
            session_token=sess["session_token"],
            session_sid=sess["session_sid"],
            hs_server_id=sess.get("hsServerId", ""),
        )
        streamers[sid] = s
    await s.ensure_running()
    return s

INSTRUMENT_TOKENS = {
    "NIFTY":       {"instrument_token": "26000", "exchange_segment": "nse_cm", "neo_symbol": "Nifty 50"},
    "BANKNIFTY":   {"instrument_token": "26009", "exchange_segment": "nse_cm", "neo_symbol": "Nifty Bank"},
    "FINNIFTY":    {"instrument_token": "26037", "exchange_segment": "nse_cm", "neo_symbol": "Nifty Fin Service"},
    "MIDCPNIFTY":  {"instrument_token": "26074", "exchange_segment": "nse_cm", "neo_symbol": "NIFTY MID SELECT"},
    "SENSEX":      {"instrument_token": "1",     "exchange_segment": "bse_cm", "neo_symbol": "SENSEX"},
    "VIX":         {"instrument_token": "26017", "exchange_segment": "nse_cm", "neo_symbol": "INDIA VIX"},
}

class LoginRequest(BaseModel):
    access_token: str; mobile: str; ucc: str; totp: str

class ValidateRequest(BaseModel):
    access_token: str; view_token: str; view_sid: str; mpin: str
    ucc: str = ""

class SessionRequest(BaseModel):
    session_id: str

class QuoteRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"

class OHLCRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    interval: str = "1"

class OrderRequest(BaseModel):
    session_id: str; trading_symbol: str; transaction_type: str; quantity: str
    order_type: str = "MKT"; price: str = "0"; product: str = "NRML"
    validity: str = "DAY"; exchange_segment: str = "nse_fo"
    amo: str = "NO"; disclosed_quantity: str = "0"
    market_protection: str = "0"; pf: str = "N"; trigger_price: str = "0"
    tag: str = ""      # echoed back by Kotak as GuiOrdId; traces an order whose reply was lost
    lot_size: int = 0  # optional; when known, enables auto-retry with a reduced,
                       # exchange-legal quantity if Kotak rejects for exceeding
                       # the per-order "freeze quantity" limit for this scrip.

class CancelRequest(BaseModel):
    session_id: str; order_no: str; am: str = "NO"

class SearchRequest(BaseModel):
    session_id: str
    symbol: str; exchange_segment: str = "nse_fo"
    expiry: str = ""; option_type: str = ""; strike_price: str = ""

class CheckRequest(BaseModel):
    session_id: str

def get_session(sid):
    if sid not in sessions:
        raise HTTPException(status_code=401, detail="Session expired. Login again.")
    return sessions[sid]

class ClientLogRequest(BaseModel):
    level: str = "info"
    message: str

@app.post("/client_log")
async def client_log(req: ClientLogRequest):
    """Lets the browser mirror its own log entries into the server log (pm2 logs),
    so client-side skip/block reasons (entry window, cooldown, expiry guard, etc.)
    that never trigger an HTTP call to any other endpoint are still visible here."""
    logger.info(f"[UI] {req.level.upper()}: {req.message}")
    return {"ok": True}

BOT_HTML = open("bot.html").read() if os.path.exists("bot.html") else "<h1>bot.html missing</h1>"

@app.get("/", response_class=HTMLResponse)
async def serve_ui():
    return HTMLResponse(content=BOT_HTML)

@app.get("/health")
async def health():
    return {"status": "NEXUS Production Execution Bot Running", "version": "4.0.0-prod", "time": datetime.now().isoformat()}

@app.post("/auth/login")
async def login(req: LoginRequest):
    async with http_client(timeout=15) as c:
        try:
            r = await c.post(KOTAK_LOGIN_URL,
                headers={"Authorization": req.access_token, "neo-fin-key": NEO_FIN_KEY, "Content-Type": "application/json"},
                json={"mobileNumber": req.mobile, "ucc": req.ucc, "totp": req.totp})
            d, err = safe_json(r)
            if err:
                return {"success": False, "message": f"Kotak login: {err}"}
            if d.get("data", {}).get("token"):
                return {"success": True, "view_token": d["data"]["token"], "view_sid": d["data"]["sid"]}
            return {"success": False, "message": d.get("message", "Login failed")}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/auth/validate")
async def validate(req: ValidateRequest):
    async with http_client(timeout=15) as c:
        try:
            r = await c.post(KOTAK_VALIDATE_URL,
                headers={"Authorization": req.access_token, "neo-fin-key": NEO_FIN_KEY,
                         "sid": req.view_sid, "Auth": req.view_token, "Content-Type": "application/json"},
                json={"mpin": req.mpin})
            d, err = safe_json(r)
            if err:
                return {"success": False, "message": f"Kotak validate: {err}"}
            if d.get("data", {}).get("token"):
                sid = f"sess_{req.view_sid[-8:]}"
                blob = {
                    "access_token":  req.access_token,
                    "session_token": d["data"]["token"],
                    "session_sid":   d["data"]["sid"],
                    "server_id":     d["data"].get("sid", ""),
                    "base_url":      d["data"].get("baseUrl", "https://cis.kotaksecurities.com"),
                    "hsServerId":    d["data"].get("hsServerId", ""),
                    "created_at":    datetime.now().isoformat(),
                    "ucc":           req.ucc,
                }
                sessions[sid] = blob
                _sessions_save()
                trade_manager.adopt_session(sid)
                return {
                    "success":      True,
                    "session_id":   sid,
                    "session_blob": blob,
                    "ttl_hours":    SESSION_TTL_HOURS,
                }
            return {"success": False, "message": d.get("message", "MPIN failed")}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/auth/check")
async def auth_check(req: CheckRequest):
    sess = sessions.get(req.session_id)
    if not sess:
        return {"alive": False, "reason": "not_in_memory"}
    try:
        ts = datetime.fromisoformat(sess.get("created_at", "")).timestamp()
    except ValueError:
        ts = 0
    age_h = (datetime.now().timestamp() - ts) / 3600 if ts else 999
    return {
        "alive":       age_h < SESSION_TTL_HOURS,
        "age_hours":   round(age_h, 2),
        "ttl_hours":   SESSION_TTL_HOURS,
    }

class RehydrateRequest(BaseModel):
    session_id:    str
    session_blob:  dict

@app.post("/auth/rehydrate")
async def auth_rehydrate(req: RehydrateRequest):
    blob = req.session_blob or {}
    required = {"access_token", "session_token", "session_sid", "base_url"}
    missing = required - set(blob.keys())
    if missing:
        return {"alive": False, "reason": f"blob missing fields: {sorted(missing)}"}
    try:
        ts = datetime.fromisoformat(blob.get("created_at", "")).timestamp()
    except ValueError:
        return {"alive": False, "reason": "invalid created_at"}
    age_h = (datetime.now().timestamp() - ts) / 3600
    if age_h >= SESSION_TTL_HOURS:
        return {"alive": False, "reason": f"expired (age {age_h:.1f}h >= ttl {SESSION_TTL_HOURS}h)"}
    sessions[req.session_id] = blob
    _sessions_save()
    trade_manager.adopt_session(req.session_id)
    logger.info(f"session rehydrated: {req.session_id} (age {age_h:.1f}h)")
    return {"alive": True, "session_id": req.session_id, "age_hours": round(age_h, 2)}

WALLET_ALIASES = {
    "avlCash":   ["avlCash", "AvailableCash", "availableCash", "Net", "net",
                  "Cash", "cash", "CashAvailable", "cashAvailable",
                  "AvlCash", "AvlCashBal", "openingCashBalance"],
    "avlMrgn":   ["avlMrgn", "AvailableMargin", "availableMargin",
                  "marginAvailable", "AvlMrgn"],
    "mrgnUsd":   ["mrgnUsd", "MarginUsed", "marginUsed", "usedMargin",
                  "MrgnUsd", "marginUtilised"],
    "insufFund": ["insufFund", "InsufficientFund", "insufficientFund",
                  "InsufFund"],
    "rmsVldtd":  ["rmsVldtd", "RmsValidate", "rmsValidate", "rms", "RmsVldtd"],
}

def _clean_num(v):
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, str):
        s = v.strip().replace(",", "")
        try:
            float(s)
            return s
        except ValueError:
            return v
    return v

@app.post("/wallet/limits")
async def limits(req: SessionRequest):
    sess = get_session(req.session_id)
    async with http_client(timeout=15) as c:
        try:
            r = await c.post(f"{sess['base_url']}/quick/user/limits",
                headers={"Auth": sess["session_token"], "Sid": sess["session_sid"],
                         "neo-fin-key": NEO_FIN_KEY, "Content-Type": "application/x-www-form-urlencoded"},
                data={"jData": json.dumps({"seg": "ALL", "exch": "ALL", "prod": "ALL"})})
            raw, err = safe_json(r)
            if err:
                return {"success": False, "error": err}

            flat: dict = {}
            if isinstance(raw, dict):
                inner = raw.get("data") or raw.get("Data")
                if isinstance(inner, list) and inner:
                    inner = inner[0]
                if isinstance(inner, dict):
                    flat.update(inner)
                for k, v in raw.items():
                    if k not in ("data", "Data") and not isinstance(v, (dict, list)):
                        flat.setdefault(k, v)
            elif isinstance(raw, list) and raw and isinstance(raw[0], dict):
                flat.update(raw[0])

            ci = {k.lower(): k for k in flat.keys()}
            normalized: dict = {}
            sources: dict = {}
            for canonical, aliases in WALLET_ALIASES.items():
                for alias in aliases:
                    real = ci.get(alias.lower())
                    if real is not None and flat.get(real) not in (None, ""):
                        normalized[canonical] = _clean_num(flat[real])
                        sources[canonical] = real
                        break

            logger.info(
                f"Wallet limits: normalized={normalized} sources={sources} "
                f"flat_keys={list(flat.keys())[:20]}"
            )
            wallet_value = normalized.get("avlMrgn") or normalized.get("avlCash") or 0
            try:
                risk_engine.set_wallet(float(wallet_value))
            except (TypeError, ValueError):
                pass
            return {
                "success": True,
                **normalized,
                "_sources": sources,
                "_keys": sorted(flat.keys()),
                "_raw": raw,
                "risk":  risk_engine.state(),
            }
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

async def _get_quote_item(c: httpx.AsyncClient, sess: dict, neo_symbol: str, exch: str):
    base = sess["base_url"].rstrip("/")
    url = f"{base}/script-details/1.0/quotes/neosymbol/{exch}|{neo_symbol}/ltp"
    headers = {
        "Authorization": sess.get("access_token", ""),
        "Content-Type": "application/json",
    }
    try:
        r = await c.get(url, headers=headers)
    except httpx.HTTPError as e:
        return None, f"transport: {type(e).__name__}: {e}"
    data, err = safe_json(r)
    if err:
        return None, err
    if isinstance(data, list) and data:
        item = data[0]
    elif isinstance(data, dict) and ("ltp" in data or "data" in data):
        item = data.get("data", data)
        if isinstance(item, list) and item:
            item = item[0]
    else:
        return None, f"unexpected shape: {str(data)[:200]}"
    if not isinstance(item, dict):
        return None, f"unexpected item shape: {str(item)[:200]}"
    return item, None

async def _ltp_via_script_details(c: httpx.AsyncClient, sess: dict, neo_symbol: str, exch: str):
    item, err = await _get_quote_item(c, sess, neo_symbol, exch)
    if err or not item:
        return None, err
    try:
        return float(item.get("ltp") or 0), None
    except (TypeError, ValueError) as e:
        return None, f"ltp parse: {e}"

async def _ohlc_via_script_details(c: httpx.AsyncClient, sess: dict, neo_symbol: str, exch: str):
    base = sess["base_url"].rstrip("/")
    url  = f"{base}/script-details/1.0/quotes/neosymbol/{exch}|{neo_symbol}/ohlc"
    headers = {"Authorization": sess.get("access_token", ""), "Content-Type": "application/json"}
    try:
        r = await c.get(url, headers=headers)
    except httpx.HTTPError as e:
        return None, f"transport: {type(e).__name__}: {e}"
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    data, err = safe_json(r)
    if err:
        return None, err
    if isinstance(data, list) and data:
        return data[0], None
    if isinstance(data, dict):
        return data.get("data", data) if isinstance(data.get("data"), dict) else data, None
    return None, f"unexpected shape: {str(data)[:120]}"

async def _ohlc_via_quick_quotes(c: httpx.AsyncClient, sess: dict, inst_token_dict: dict):
    neo_symbol = inst_token_dict.get("neo_symbol")
    exch = inst_token_dict.get("exchange_segment")
    if not neo_symbol or not exch:
        return None, "invalid inst token format"
    return await _ohlc_via_script_details(c, sess, neo_symbol, exch)

async def _fetch_batch_quotes(c: httpx.AsyncClient, sess: dict, queries: list[str], filter_name: str = "all"):
    base = sess["base_url"].rstrip("/")
    query_str = ",".join(queries)
    url = f"{base}/script-details/1.0/quotes/neosymbol/{query_str}/{filter_name}"
    headers = {
        "Authorization": sess.get("access_token", ""),
        "Content-Type": "application/json"
    }
    try:
        r = await c.get(url, headers=headers)
    except httpx.HTTPError as e:
        return None, f"transport: {type(e).__name__}: {e}"
    data, err = safe_json(r)
    if err:
        return None, err
    return data, None

_YAHOO_SYM = {
    "NIFTY":  "^NSEI",
    "SENSEX": "^BSESN",
    "VIX":    "^INDIAVIX",
}
_YAHOO_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
             "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")

async def _ohlc_via_yahoo(c: httpx.AsyncClient, instrument: str):
    sym = _YAHOO_SYM.get(instrument.upper())
    if not sym:
        return None, f"no yahoo symbol for {instrument}"
    sym_encoded = sym.replace("^", "%5E")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym_encoded}?interval=1d&range=1d"
    try:
        r = await c.get(url, headers={"User-Agent": _YAHOO_UA, "Accept": "application/json"})
    except httpx.HTTPError as e:
        return None, f"transport: {type(e).__name__}: {e}"
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    data, err = safe_json(r)
    if err:
        return None, err
    try:
        meta = data["chart"]["result"][0]["meta"]
    except (KeyError, IndexError, TypeError) as e:
        return None, f"unexpected shape: {type(e).__name__}"
    return {
        "ltp":        meta.get("regularMarketPrice"),
        "open":       meta.get("regularMarketOpen") or meta.get("chartPreviousClose"),
        "high":       meta.get("regularMarketDayHigh"),
        "low":        meta.get("regularMarketDayLow"),
        "prev_close": meta.get("regularMarketPreviousClose") or meta.get("chartPreviousClose"),
    }, None

async def _yahoo_intraday_bars(c: httpx.AsyncClient, instrument: str, days_back: int, interval: str):
    """Multi-bar intraday history (unlike _ohlc_via_yahoo, which only gets today's
    snapshot) — needed for the analyzer's on-demand backtest. Ported from
    backtest.py's fetch_yahoo_intraday()."""
    sym = _YAHOO_SYM.get(instrument.upper())
    if not sym:
        return None, f"no yahoo symbol for {instrument}"
    sym_encoded = sym.replace("^", "%5E")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym_encoded}?interval={interval}&range={days_back}d"
    try:
        r = await c.get(url, headers={"User-Agent": _YAHOO_UA, "Accept": "application/json"})
    except httpx.HTTPError as e:
        return None, f"transport: {type(e).__name__}: {e}"
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    data, err = safe_json(r)
    if err:
        return None, err
    try:
        result = data["chart"]["result"][0]
        ts = result["timestamp"]
        quote = result["indicators"]["quote"][0]
    except (KeyError, IndexError, TypeError) as e:
        return None, f"unexpected shape: {type(e).__name__}"
    bars = []
    for i in range(len(ts)):
        if quote["close"][i] is None:
            continue
        bars.append({"t": ts[i], "open": quote["open"][i], "high": quote["high"][i],
                     "low": quote["low"][i], "close": quote["close"][i]})
    return bars, None

# Cache of {instrument: {"date": "YYYY-MM-DD", "h":..,"l":..,"c":..}} so we only fetch
# the previous trading day's true H/L/C once per day, not on every quote poll.
_prev_day_ohlc_cache: dict[str, dict] = {}

# In-memory hourly aggregation, keyed by instrument -> {"date": "YYYY-MM-DD",
# "hours": {"09:15-10:15": {samples...}}}. Populated on every /signals/advanced
# call (already firing every ~30s during live trading), so the hourly report
# builds up automatically through the day with zero extra polling needed.
_hourly_state: dict[str, dict] = {}

def _hour_bucket_label(dt) -> str:
    """NSE-session-aligned hourly buckets starting 09:15: 09:15-10:15,
    10:15-11:15, ... last bucket 14:15-15:30 (session end, 75min)."""
    session_start_min = 9 * 60 + 15
    mins = dt.hour * 60 + dt.minute
    offset = max(0, mins - session_start_min)
    bucket_idx = offset // 60
    b_start_min = session_start_min + bucket_idx * 60
    b_end_min = min(b_start_min + 60, 15 * 60 + 30)
    def fmt(m):
        return f"{m // 60:02d}:{m % 60:02d}"
    return f"{fmt(b_start_min)}-{fmt(b_end_min)}"

def _record_hourly_sample(instrument: str, md: dict, technical: dict, regime: dict,
                           composite: float, confidence: int, action: str) -> None:
    now = _ist_now()
    today = now.strftime("%Y-%m-%d")
    inst = instrument.upper()
    state = _hourly_state.setdefault(inst, {"date": today, "hours": {}})
    if state["date"] != today:
        state["date"] = today
        state["hours"] = {}
    bucket = _hour_bucket_label(now)
    h = state["hours"].setdefault(bucket, {
        "nifty_values": [], "nifty_highs": [], "nifty_lows": [],
        "vix_values": [], "technical_scores": [], "confidences": [],
        "composites": [], "actions": [],
    })
    ltp = float(md.get("ltp") or 0)
    if ltp > 0:
        h["nifty_values"].append(ltp)
        h["nifty_highs"].append(float(md.get("high") or ltp))
        h["nifty_lows"].append(float(md.get("low") or ltp))
    vix = float(md.get("vix") or 0)
    if vix > 0:
        h["vix_values"].append(vix)
    h["technical_scores"].append(technical.get("technical_score", 0))
    h["confidences"].append(confidence)
    h["composites"].append(composite)
    h["actions"].append(action)

# 15-minute trend tracker — same live-aggregation pattern as the hourly one
# above, just finer-grained, plus a computed "trend" classification per bucket
# (price direction combined with the technical lean, not just raw numbers).
_fifteen_min_state: dict[str, dict] = {}

def _fifteen_min_bucket_label(dt) -> str:
    """NSE-session-aligned 15-min buckets starting 09:15: 09:15-09:30,
    09:30-09:45, ... last bucket ends at 15:30 (session close)."""
    session_start_min = 9 * 60 + 15
    mins = dt.hour * 60 + dt.minute
    offset = max(0, mins - session_start_min)
    bucket_idx = offset // 15
    b_start_min = session_start_min + bucket_idx * 15
    b_end_min = min(b_start_min + 15, 15 * 60 + 30)
    def fmt(m):
        return f"{m // 60:02d}:{m % 60:02d}"
    return f"{fmt(b_start_min)}-{fmt(b_end_min)}"

def _record_fifteen_min_sample(instrument: str, md: dict, technical: dict, regime: dict,
                                composite: float, confidence: int, action: str) -> None:
    now = _ist_now()
    today = now.strftime("%Y-%m-%d")
    inst = instrument.upper()
    state = _fifteen_min_state.setdefault(inst, {"date": today, "buckets": {}})
    if state["date"] != today:
        state["date"] = today
        state["buckets"] = {}
    bucket = _fifteen_min_bucket_label(now)
    b = state["buckets"].setdefault(bucket, {
        "nifty_values": [], "nifty_highs": [], "nifty_lows": [],
        "technical_scores": [], "confidences": [], "composites": [], "actions": [],
    })
    ltp = float(md.get("ltp") or 0)
    if ltp > 0:
        b["nifty_values"].append(ltp)
        b["nifty_highs"].append(float(md.get("high") or ltp))
        b["nifty_lows"].append(float(md.get("low") or ltp))
    b["technical_scores"].append(technical.get("technical_score", 0))
    b["confidences"].append(confidence)
    b["composites"].append(composite)
    b["actions"].append(action)

async def _prev_day_hlc_via_yahoo(c: httpx.AsyncClient, instrument: str):
    """Fetches the PREVIOUS completed trading day's real high/low/close — needed for
    classic floor-trader pivot support/resistance levels. _ohlc_via_yahoo only gives
    today's day-range and a bare prevClose (no prior day's H/L), so this does a
    separate small daily-range request and picks the second-to-last daily bar."""
    today_key = _ist_now().strftime("%Y-%m-%d")
    cached = _prev_day_ohlc_cache.get(instrument.upper())
    if cached and cached.get("date") == today_key:
        return {"h": cached["h"], "l": cached["l"], "c": cached["c"]}, None
    sym = _YAHOO_SYM.get(instrument.upper())
    if not sym:
        return None, f"no yahoo symbol for {instrument}"
    sym_encoded = sym.replace("^", "%5E")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym_encoded}?interval=1d&range=5d"
    try:
        r = await c.get(url, headers={"User-Agent": _YAHOO_UA, "Accept": "application/json"})
    except httpx.HTTPError as e:
        return None, f"transport: {type(e).__name__}: {e}"
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    data, err = safe_json(r)
    if err:
        return None, err
    try:
        result = data["chart"]["result"][0]
        quote = result["indicators"]["quote"][0]
        highs, lows, closes = quote["high"], quote["low"], quote["close"]
        # Last index is today's (possibly incomplete) bar; second-to-last is
        # yesterday's fully completed session — what pivots should be based on.
        idx = -2 if len(highs) >= 2 and highs[-1] is not None else -1
        h, l, cl = highs[idx], lows[idx], closes[idx]
        if h is None or l is None or cl is None:
            return None, "prev day bar had null OHLC"
    except (KeyError, IndexError, TypeError) as e:
        return None, f"unexpected shape: {type(e).__name__}"
    _prev_day_ohlc_cache[instrument.upper()] = {"date": today_key, "h": h, "l": l, "c": cl}
    return {"h": h, "l": l, "c": cl}, None

def _pivot_levels(h: float, l: float, c: float) -> dict:
    """Classic floor-trader pivot points from the previous day's H/L/C — standard
    intraday support/resistance zones widely watched by index traders."""
    pp = (h + l + c) / 3
    r1 = 2 * pp - l
    s1 = 2 * pp - h
    r2 = pp + (h - l)
    s2 = pp - (h - l)
    r3 = h + 2 * (pp - l)
    s3 = l - 2 * (h - pp)
    return {
        "pivot": round(pp, 2),
        "r1": round(r1, 2), "r2": round(r2, 2), "r3": round(r3, 2),
        "s1": round(s1, 2), "s2": round(s2, 2), "s3": round(s3, 2),
        "prev_high": round(h, 2), "prev_low": round(l, 2), "prev_close": round(c, 2),
    }

@app.post("/quotes/ltp")
async def get_ltp(req: QuoteRequest):
    sess = get_session(req.session_id)
    inst = INSTRUMENT_TOKENS.get(req.instrument.upper())
    if not inst:
        raise HTTPException(status_code=400, detail=f"Unknown instrument: {req.instrument}")
    async with http_client(timeout=15) as c:
        try:
            item, err = await _get_quote_item(c, sess, inst["neo_symbol"], inst["exchange_segment"])
            if err:
                return {"success": False, "instrument": req.instrument, "error": err}
            return {"success": True, "instrument": req.instrument, "data": item}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

class OptionLtpRequest(BaseModel):
    session_id: str
    p_symbol: str
    exchange: str = "nse_fo"

@app.post("/quotes/option_ltp")
async def get_option_ltp(req: OptionLtpRequest):
    """Live LTP for a single option leg by its p_symbol — used by the position
    monitor (startMon/poll in bot.html) to check SL/TP every few seconds. This
    endpoint was missing entirely; every poll cycle was hitting a 404, so
    positions were computing correct SL/TP values but the exit-check code was
    never reached because the LTP fetch always failed first."""
    sess = get_session(req.session_id)
    ltp, err = await _ltp_via_script_details(kotak_client(), sess, req.p_symbol, req.exchange)
    if err or ltp is None:
        return {"ok": False, "error": err or "no ltp"}
    return {"ok": True, "ltp": ltp}

@app.post("/quotes/ohlc")
async def get_ohlc(req: QuoteRequest):
    sess = get_session(req.session_id)
    inst = INSTRUMENT_TOKENS.get(req.instrument.upper())
    if not inst:
        raise HTTPException(status_code=400, detail=f"Unknown instrument: {req.instrument}")
    async with http_client(timeout=15) as c:
        try:
            item, err = await _ohlc_via_script_details(c, sess, inst["neo_symbol"], inst["exchange_segment"])
            if err:
                return {"success": False, "instrument": req.instrument, "error": err}
            return {"success": True, "instrument": req.instrument, "data": item}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/quotes/market_data")
async def get_market_data(req: QuoteRequest):
    inst = INSTRUMENT_TOKENS.get(req.instrument.upper())
    vix  = INSTRUMENT_TOKENS["VIX"]
    if not inst:
        raise HTTPException(status_code=400, detail=f"Unknown instrument: {req.instrument}")
    sess = get_session(req.session_id)
    if sess:
        try:
            asyncio.create_task(get_streamer(req.session_id))
            s_ws = streamers.get(req.session_id)
            if s_ws:
                asyncio.create_task(s_ws.subscribe([inst, vix]))
        except Exception:
            pass
    async with http_client(timeout=15) as c:
        queries = [
            f"{inst['exchange_segment']}|{inst['neo_symbol']}",
            f"{vix['exchange_segment']}|{vix['neo_symbol']}"
        ]
        batch_data, batch_err = await _fetch_batch_quotes(c, sess, queries, "all")
        results = await asyncio.gather(
            _ohlc_via_yahoo(c, req.instrument),
            _ohlc_via_yahoo(c, "VIX"),
            _prev_day_hlc_via_yahoo(c, req.instrument),
            return_exceptions=True
        )
        yahoo_data, yahoo_err = results[0] if not isinstance(results[0], Exception) else (None, str(results[0]))
        yahoo_vix, yahoo_vix_err = results[1] if not isinstance(results[1], Exception) else (None, str(results[1]))
        prev_day, prev_day_err = results[2] if not isinstance(results[2], Exception) else (None, str(results[2]))
    ltp_item = None
    vix_item = None
    target_inst_clean = _clean_symbol(inst["neo_symbol"])
    target_vix_clean  = _clean_symbol(vix["neo_symbol"])
    if isinstance(batch_data, list):
        for item in batch_data:
            if not isinstance(item, dict):
                continue
            exch = item.get("exchange", "") or ""
            token = item.get("exchange_token", "") or ""
            exch_clean = exch.lower().strip()
            token_clean = _clean_symbol(token)
            if exch_clean == inst["exchange_segment"].lower().strip() and token_clean == target_inst_clean:
                ltp_item = item
            elif exch_clean == vix["exchange_segment"].lower().strip() and (token_clean == target_vix_clean or "vix" in token_clean):
                vix_item = item
    ltp_inst = None
    if isinstance(ltp_item, dict):
        try:
            ltp_inst = float(ltp_item.get("ltp") or 0)
        except (TypeError, ValueError):
            ltp_inst = None
    ltp_vix = None
    if isinstance(vix_item, dict):
        try:
            ltp_vix = float(vix_item.get("ltp") or 0)
        except (TypeError, ValueError):
            ltp_vix = None
    if ltp_vix is None or ltp_vix <= 0:
        async with http_client(timeout=8) as c:
            vix_single, _ = await _get_quote_item(c, sess, "INDIA VIX", vix["exchange_segment"])
            if isinstance(vix_single, dict):
                try:
                    val = float(vix_single.get("ltp") or 0)
                    if val > 0:
                        ltp_vix = val
                        vix_item = vix_single
                except (TypeError, ValueError):
                    pass
    if ltp_vix is None or ltp_vix <= 0:
        try:
            s_ws = streamers.get(req.session_id)
            if s_ws:
                v_tick = s_ws.get_tick(vix["instrument_token"])
                if v_tick and v_tick.get("ltp") > 0:
                    ltp_vix = v_tick["ltp"]
        except Exception:
            pass
    if ltp_vix is None or ltp_vix <= 0:
        if isinstance(yahoo_vix, dict) and yahoo_vix.get("ltp"):
            ltp_vix = yahoo_vix["ltp"]
            logger.info(f"Retrieved VIX LTP as {ltp_vix} from Yahoo Finance backup.")
    if ltp_vix is None or ltp_vix <= 0:
        ltp_vix = 15.00
        logger.info("VIX defaulted to stable baseline 15.00 (Kotak REST, WS, and Yahoo all returned 0/error).")
    err_inst = batch_err if not ltp_inst else None
    def _pick(item, *keys):
        if not isinstance(item, dict):
            return None
        ci = {k.lower(): k for k in item.keys()}
        for k in keys:
            rk = ci.get(k.lower())
            if rk and item.get(rk) not in (None, "", "0", 0):
                try:
                    return float(item[rk])
                except (TypeError, ValueError):
                    continue
        return None
    kotak_ohlc = ltp_item.get("ohlc") if isinstance(ltp_item, dict) else None
    def _from_any(*keys):
        for src in (yahoo_data, kotak_ohlc, ltp_item):
            v = _pick(src, *keys)
            if v is not None:
                return v
        return None
    real_open  = _from_any("o", "op", "open", "openPrice", "open_price")
    real_high  = _from_any("h", "hp", "high", "highPrice", "dayHigh", "high_price")
    real_low   = _from_any("l", "lp", "low",  "lowPrice",  "dayLow",  "low_price")
    prev_close = _from_any("c",  "close", "prevClose", "previousClose", "prev_close",
                           "previous_close", "closePrice", "yc", "ycp", "cls", "prevclose")
    direct_change_pct = _from_any("ncp", "nc", "pc", "pchg", "per_change", "perChange",
                                  "percentChange", "pricePctChange", "chgper", "chgPct", "chgPercent")
    direct_change_abs = _from_any("chg", "ch", "cng", "change", "absoluteChange",
                                  "priceChange", "ltpChange", "chgVal")
    logger.info(
        f"market_data ohlc (BATCHED): inst={req.instrument} ltp={ltp_inst} "
        f"open={real_open} high={real_high} low={real_low} prev_close={prev_close} "
        f"yahoo_ok={bool(yahoo_data)} yahoo_err={yahoo_err}"
    )
    if ltp_inst is not None and ltp_inst > 0:
        stats = tick_recorder.record(req.instrument.upper(), ltp_inst)
        if ltp_vix and ltp_vix > 0:
            tick_recorder.record("VIX", ltp_vix)
        if direct_change_pct is not None:
            change_pct = direct_change_pct
        else:
            ref = prev_close or real_open or stats.get("open") or ltp_inst
            change_pct = ((ltp_inst - ref) / ref * 100) if ref else 0.0
        if direct_change_abs is not None:
            change_abs = direct_change_abs
        else:
            change_abs = (ltp_inst - prev_close) if prev_close else 0
        pivots = None
        if isinstance(prev_day, dict):
            try:
                pivots = _pivot_levels(prev_day["h"], prev_day["l"], prev_day["c"])
            except Exception:
                pivots = None
        return {
            "success":     True,
            "instrument":  req.instrument,
            "ltp":         ltp_inst,
            "vix":         ltp_vix,
            "open":        real_open  or stats.get("open",  ltp_inst),
            "high":        real_high  or stats.get("high",  ltp_inst),
            "low":         real_low   or stats.get("low",   ltp_inst),
            "close":       prev_close or stats.get("open",  ltp_inst),
            "prev_close":  prev_close or 0,
            "change":      round(change_pct, 3),
            "change_abs":  round(change_abs, 2),
            "momentum_5m": stats.get("momentum_5m", 0),
            "ticks_count": stats.get("ticks_count", 1),
            "source":      "batch/quotes" if ltp_item else "fallback",
            "raw_ltp_item": ltp_item,
            "raw_yahoo":    yahoo_data,
            "yahoo_error":  yahoo_err,
            "pivots":       pivots,
            "pivots_error": prev_day_err if not pivots else None,
        }
    async with http_client(timeout=10) as c:
        single_item, single_err = await _get_quote_item(c, sess, inst["neo_symbol"], inst["exchange_segment"])
    if isinstance(single_item, dict) and float(single_item.get("ltp") or 0) > 0:
        ltp_inst = float(single_item["ltp"])
        stats = tick_recorder.record(req.instrument.upper(), ltp_inst)
        kotak_ohlc = single_item.get("ohlc")
        real_open  = _pick(kotak_ohlc, "open") or _pick(single_item, "open") or (yahoo_data.get("open") if yahoo_data else None)
        real_high  = _pick(kotak_ohlc, "high") or _pick(single_item, "high") or (yahoo_data.get("high") if yahoo_data else None)
        real_low   = _pick(kotak_ohlc, "low")  or _pick(single_item, "low")  or (yahoo_data.get("low")  if yahoo_data else None)
        prev_close = _pick(kotak_ohlc, "close") or _pick(single_item, "close", "prev_close") or (yahoo_data.get("prev_close") if yahoo_data else None)
        change_pct = ((ltp_inst - prev_close) / prev_close * 100) if prev_close else 0.0
        return {
            "success":     True,
            "instrument":  req.instrument,
            "ltp":         ltp_inst,
            "vix":         ltp_vix,
            "open":        real_open  or stats.get("open",  ltp_inst),
            "high":        real_high  or stats.get("high",  ltp_inst),
            "low":         real_low   or stats.get("low",   ltp_inst),
            "close":       prev_close or stats.get("open",  ltp_inst),
            "prev_close":  prev_close or 0,
            "change":      round(change_pct, 3),
            "change_abs":  round(ltp_inst - prev_close, 2) if prev_close else 0,
            "momentum_5m": stats.get("momentum_5m", 0),
            "ticks_count": stats.get("ticks_count", 1),
            "source":      "single/backup",
            "raw_ltp_item": single_item,
        }
    try:
        s = await get_streamer(req.session_id)
        await s.subscribe([inst, vix])
        t = s.get_tick(inst["instrument_token"])
        v = s.get_tick(vix["instrument_token"])
        if t and t["ltp"] > 0:
            return {
                "success": True, "instrument": req.instrument,
                "ltp": t["ltp"], "vix": v.get("ltp") if (v and v.get("ltp", 0) > 0) else 15.00,
                "open": t["open"], "high": t["high"], "low": t["low"], "close": t["close"],
                "change": t["change"], "volume": t["volume"], "oi": t["oi"],
                "source": "websocket",
            }
        ws_status = s.status()
    except Exception as e:
        ws_status = {"error": f"{type(e).__name__}: {e}"}
    return {
        "success": False,
        "instrument": req.instrument,
        "ltp": 0, "vix": 15.00, "change": 0,
        "open": 0, "high": 0, "low": 0, "close": 0,
        "error": err_inst or "no quote source returned data",
        "ws": ws_status,
    }

_BULL_WORDS = {"surge", "rally", "gain", "gains", "upgrade", "beat", "beats", "record",
               "high", "strong", "rises", "jumps", "jump", "soars", "soar", "outperform",
               "buy", "positive", "bullish", "accelerate", "recover", "recovery"}
_BEAR_WORDS = {"plunge", "fall", "falls", "drop", "drops", "downgrade", "miss", "misses",
               "weak", "cuts", "tumbles", "tumble", "slumps", "slump", "loss", "losses",
               "sell", "negative", "bearish", "decline", "sink", "sinks", "crash"}


_news_cache: dict[str, tuple[float, dict]] = {}
_tg_cache: dict[str, tuple[float, dict]] = {}  # legacy endpoint kept but not used by execution
TG_TTL = 180
NEWS_TTL = 60
NEWS_MAX_AGE_SECONDS = int(os.environ.get("NEWS_MAX_AGE_SECONDS", "1800"))
NEWS_DB_FILE = os.environ.get("NEWS_DB_FILE", "news_memory.db")

# Free near-live sources. Reality check: free RSS may publish late; the bot rejects
# old items instead of pretending they are live. News is confirmation, not a trade trigger.
# Each source is fetched independently and a failure on one doesn't affect the others
# (see _fetch_free_news's try/except per source) — safe to add more candidates even
# if a couple turn out to be blocked/rate-limited from this server's IP.
_FREE_NEWS_SOURCES = [
    ("google_nifty", "https://news.google.com/rss/search?q=NIFTY%20OR%20SENSEX%20OR%20RBI%20OR%20FII%20OR%20DII%20when:15m&hl=en-IN&gl=IN&ceid=IN:en"),
    ("google_market", "https://news.google.com/rss/search?q=Indian%20stock%20market%20NSE%20BSE%20when:15m&hl=en-IN&gl=IN&ceid=IN:en"),
    ("et_markets", "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms"),
    ("business_standard", "https://www.business-standard.com/rss/markets-106.rss"),
    # Added for broader coverage — check the LOG tab's news fetch errors after
    # deploying to confirm which of these actually resolve from your server;
    # some financial sites block generic/datacenter traffic inconsistently.
    ("moneycontrol", "https://www.moneycontrol.com/rss/latestnews.xml"),
    ("livemint_markets", "https://www.livemint.com/rss/markets"),
    ("google_rbi", "https://news.google.com/rss/search?q=RBI%20monetary%20policy%20OR%20repo%20rate%20when:60m&hl=en-IN&gl=IN&ceid=IN:en"),
    ("google_fii_dii", "https://news.google.com/rss/search?q=FII%20DII%20flows%20India%20markets%20when:30m&hl=en-IN&gl=IN&ceid=IN:en"),
    ("google_global_cues", "https://news.google.com/rss/search?q=Dow%20Jones%20OR%20Nasdaq%20OR%20SGX%20Nifty%20Asian%20markets%20when:60m&hl=en-IN&gl=IN&ceid=IN:en"),
    ("financial_express", "https://www.financialexpress.com/market/feed/"),
]

_RELEVANCE_TERMS = {
    "nifty", "sensex", "nse", "bse", "banknifty", "market", "markets", "stock", "stocks",
    "rbi", "sebi", "fed", "fii", "dii", "rupee", "dollar", "usd", "crude", "oil",
    "inflation", "cpi", "rate", "repo", "yield", "budget", "election", "global",
    "gift", "sgx", "dow", "nasdaq", "s&p", "earnings",
}

class NewsSentimentRequest(BaseModel):
    instrument: str = "NIFTY"
    max_age_seconds: int = NEWS_MAX_AGE_SECONDS
    force_refresh: bool = False


def _news_db_init() -> None:
    try:
        with sqlite3.connect(NEWS_DB_FILE) as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS news_items (
                    id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    headline TEXT NOT NULL,
                    link TEXT,
                    published_ts INTEGER,
                    fetched_ts INTEGER NOT NULL,
                    instrument TEXT,
                    sentiment_score REAL DEFAULT 0,
                    impact_score INTEGER DEFAULT 0,
                    freshness_score INTEGER DEFAULT 0,
                    relevance_score INTEGER DEFAULT 0,
                    confidence_score INTEGER DEFAULT 0,
                    used_for_trade INTEGER DEFAULT 0,
                    reasons TEXT
                )
            """)
            con.execute("CREATE INDEX IF NOT EXISTS idx_news_pub ON news_items(published_ts)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_news_inst ON news_items(instrument)")
            con.commit()
    except Exception as e:
        logger.warning(f"news db init failed: {e}")


def _strip_xml_html(text: str) -> str:
    text = html.unescape(text or "")
    text = re.sub(r"<!\[CDATA\[(.*?)\]\]>", r"\1", text, flags=re.S)
    text = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def _parse_rss_datetime(raw: str) -> int | None:
    raw = _strip_xml_html(raw)
    if not raw:
        return None
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        pass
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(raw, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp())
        except Exception:
            continue
    return None


def _extract_rss_items(xml: str, source: str) -> list[dict]:
    items: list[dict] = []
    blocks = re.findall(r"<item\b[^>]*>(.*?)</item>", xml, flags=re.I | re.S)
    if not blocks:
        blocks = re.findall(r"<entry\b[^>]*>(.*?)</entry>", xml, flags=re.I | re.S)
    for b in blocks[:40]:
        title_m = re.search(r"<title[^>]*>(.*?)</title>", b, flags=re.I | re.S)
        if not title_m:
            continue
        headline = _strip_xml_html(title_m.group(1))
        if len(headline) < 8:
            continue
        link_m = re.search(r"<link[^>]*>(.*?)</link>", b, flags=re.I | re.S)
        link = _strip_xml_html(link_m.group(1)) if link_m else ""
        pub = None
        for tag in ("pubDate", "published", "updated", "dc:date"):
            m = re.search(rf"<{tag}[^>]*>(.*?)</{tag}>", b, flags=re.I | re.S)
            if m:
                pub = _parse_rss_datetime(m.group(1))
                if pub:
                    break
        items.append({"source": source, "headline": headline, "link": link, "published_ts": pub})
    return items


def _headline_score(text: str) -> tuple[float, int, list[str]]:
    t = (text or "").lower()
    score = 0.0
    reasons: list[str] = []
    # phrase dictionaries are defined below; tolerate startup order during import
    for phrase, val in globals().get("_BULL_PHRASES", {}).items():
        if phrase in t:
            score += val
            reasons.append(f"bull_phrase:{phrase}")
    for phrase, val in globals().get("_BEAR_PHRASES", {}).items():
        if phrase in t:
            score += val
            reasons.append(f"bear_phrase:{phrase}")
    words = set(re.findall(r"[a-z]+", t))
    bull_hits = words & _BULL_WORDS
    bear_hits = words & _BEAR_WORDS
    if bull_hits:
        score += min(0.30, 0.08 * len(bull_hits))
        reasons.append("bull_words:" + ",".join(sorted(bull_hits)[:4]))
    if bear_hits:
        score -= min(0.30, 0.08 * len(bear_hits))
        reasons.append("bear_words:" + ",".join(sorted(bear_hits)[:4]))
    impact_terms = words & globals().get("_HIGH_IMPACT_TERMS", set())
    impact = 10 + min(90, len(impact_terms) * 18 + (20 if abs(score) >= 0.25 else 0))
    return _clamp(score, -1.0, 1.0) if "_clamp" in globals() else max(-1, min(1, score)), impact, reasons


def _news_relevance(headline: str, instrument: str) -> int:
    t = (headline or "").lower()
    words = set(re.findall(r"[a-z]+", t))
    base = len(words & _RELEVANCE_TERMS) * 12
    inst = instrument.lower()
    if inst in t:
        base += 25
    if instrument.upper() == "NIFTY" and ("nifty" in t or "nse" in t or "indian stock" in t):
        base += 20
    if instrument.upper() == "SENSEX" and ("sensex" in t or "bse" in t or "indian stock" in t):
        base += 20
    return int(max(0, min(100, base)))


def _freshness_score(published_ts: int | None, now_ts: int, max_age: int) -> tuple[int, int | None, bool]:
    """
    News freshness policy for intraday trading confirmation.

    Fixes handled here:
    - RSS feeds sometimes omit pubDate; treat those rows as fetched-now but medium confidence.
    - RSS feeds can produce small future timestamps because of timezone/provider skew.
    - Cached/ancient feed items must be stored only as memory, not used for trading.

    Freshness bands:
    - 0 to 5 minutes: full freshness.
    - 5 to 15 minutes: reduced freshness.
    - Older than 15 minutes: ignored for live signal.
    - Older than 24 hours: rejected as stale/cached.
    """
    if not published_ts:
        return 60, 0, True

    try:
        published_ts = int(published_ts)
    except (TypeError, ValueError):
        return 60, 0, True

    age = now_ts - published_ts

    # Allow small future skew from RSS providers; reject unrealistic future dates.
    if age < 0:
        if abs(age) <= 7200:
            age = 0
        else:
            return 0, age, False

    # Reject old cached feed items.
    if age > 86400:
        return 0, age, False

    # Full freshness for latest market news.
    if age <= 300:
        return 100, age, True

    # Reduced freshness from 5 to 15 minutes.
    if age <= 1800:
        return 35, age, True

    return 0, age, False


def _remember_news(items: list[dict], instrument: str, max_age: int) -> list[dict]:
    _news_db_init()
    now_ts = int(time.time())
    scored: list[dict] = []
    try:
        con = sqlite3.connect(NEWS_DB_FILE)
    except Exception as e:
        logger.warning(f"news db open failed: {e}")
        con = None
    for item in items:
        headline = item["headline"][:500]
        published_ts = item.get("published_ts") or now_ts  # some feeds omit pubdate; treat as fetched-now but low confidence
        sentiment, impact, reasons = _headline_score(headline)
        freshness, age, fresh_ok = _freshness_score(published_ts, now_ts, max_age)
        relevance = _news_relevance(headline, instrument)
        confidence = int(max(0, min(100, abs(sentiment) * 45 + impact * 0.25 + freshness * 0.20 + relevance * 0.20)))
        row = {
            **item,
            "headline": headline,
            "published_ts": int(published_ts),
            "age_seconds": age,
            "is_fresh": fresh_ok,
            "sentiment_score": round(sentiment, 3),
            "impact_score": impact,
            "freshness_score": freshness,
            "relevance_score": relevance,
            "confidence_score": confidence,
            "reasons": reasons[:6],
        }
        scored.append(row)
        if con:
            try:
                nid = hashlib.sha256((item.get("source", "") + headline).encode()).hexdigest()[:32]
                con.execute(
                    """INSERT OR IGNORE INTO news_items
                    (id, source, headline, link, published_ts, fetched_ts, instrument, sentiment_score,
                     impact_score, freshness_score, relevance_score, confidence_score, reasons)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (nid, item.get("source", ""), headline, item.get("link", ""), int(published_ts), now_ts,
                     instrument.upper(), row["sentiment_score"], impact, freshness, relevance, confidence, json.dumps(row["reasons"]))
                )
            except Exception as e:
                logger.debug(f"news remember ignore: {e}")
    if con:
        try:
            # keep db small
            con.execute("DELETE FROM news_items WHERE fetched_ts < ?", (now_ts - 7 * 86400,))
            con.commit(); con.close()
        except Exception:
            pass
    return scored


async def _fetch_free_news(instrument: str, max_age: int) -> tuple[list[dict], list[str]]:
    errs: list[str] = []
    ua = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
    # Add targeted Google query per instrument to improve relevance.
    sources = list(_FREE_NEWS_SOURCES)
    key = instrument.upper()
    sources.insert(0, (f"google_{key.lower()}", f"https://news.google.com/rss/search?q={key}%20market%20India%20when:10m&hl=en-IN&gl=IN&ceid=IN:en"))
    all_items: list[dict] = []
    async with http_client(timeout=8, headers={"User-Agent": ua, "Accept": "application/rss+xml, application/xml, text/xml, */*"}) as c:
        for src, url in sources:
            try:
                r = await c.get(url, follow_redirects=True)
                if r.status_code == 200 and r.text:
                    all_items.extend(_extract_rss_items(r.text, src))
                else:
                    errs.append(f"{src}:HTTP {r.status_code}")
            except httpx.HTTPError as e:
                errs.append(f"{src}:{type(e).__name__}")
    # de-duplicate by normalized headline
    dedup = {}
    for it in all_items:
        k = re.sub(r"\W+", "", it["headline"].lower())[:120]
        dedup.setdefault(k, it)
    return list(dedup.values()), errs


def _aggregate_scored_news(rows: list[dict], require_fresh: bool = True) -> dict:
    usable = [r for r in rows if (r.get("is_fresh") or not require_fresh) and r.get("relevance_score", 0) >= 20]
    weighted_sum = 0.0
    weight_total = 0.0
    for r in usable:
        w = max(1, r.get("impact_score", 0)) * max(1, r.get("freshness_score", 0)) * max(1, r.get("relevance_score", 0)) / 10000
        if abs(r.get("sentiment_score", 0)) > 0:
            weighted_sum += r["sentiment_score"] * w
            weight_total += w
    final = weighted_sum / weight_total if weight_total else 0.0
    coverage = min(100, len(usable) * 20)
    impact = int(max([r.get("impact_score", 0) for r in usable], default=0))
    confidence = int(max(0, min(100, abs(final) * 55 + coverage * 0.25 + impact * 0.20)))
    bias = "BULLISH" if final >= 0.15 else "BEARISH" if final <= -0.15 else "NEUTRAL"
    return {
        "bias": bias,
        "sentiment_score": round(final, 3),
        "confidence": confidence,
        "coverage": coverage,
        "max_impact_score": impact,
        "fresh_count": len([r for r in rows if r.get("is_fresh")]),
        "usable_count": len(usable),
        "items": sorted(usable, key=lambda x: (x.get("confidence_score", 0), x.get("freshness_score", 0)), reverse=True)[:12],
    }


@app.post("/news/sentiment")
async def news_sentiment(req: NewsSentimentRequest):
    key = req.instrument.upper()
    max_age = max(60, min(1800, int(req.max_age_seconds or NEWS_MAX_AGE_SECONDS)))
    now = time.monotonic()
    hit = _news_cache.get(f"{key}:{max_age}")
    if hit and hit[0] > now and not req.force_refresh:
        return {**hit[1], "cached": True}
    raw_items, errs = await _fetch_free_news(key, max_age)
    scored = _remember_news(raw_items, key, max_age)
    agg = _aggregate_scored_news(scored, require_fresh=True)
    payload = {
        "ok": True,
        "source_mode": "free_rss_fresh_only",
        "instrument": key,
        "max_age_seconds": max_age,
        "sentiment_score": agg["sentiment_score"],
        "bias": agg["bias"],
        "confidence": agg["confidence"],
        "coverage": agg["coverage"],
        "impact_score": agg["max_impact_score"],
        "fresh_count": agg["fresh_count"],
        "usable_count": agg["usable_count"],
        "total_seen": len(scored),
        "headlines": [r["headline"] for r in agg["items"]],
        "items": agg["items"],
        "error": "; ".join(errs) if errs and not scored else None,
        "fetched_at": int(time.time()),
        "cached": False,
        "rule": "Only news within max_age_seconds is allowed to affect the signal. Old news is stored but ignored.",
    }
    _news_cache[f"{key}:{max_age}"] = (now + NEWS_TTL, payload)
    return payload


@app.get("/news/memory")
async def news_memory(limit: int = 50, fresh_only: bool = False):
    _news_db_init()
    now_ts = int(time.time())
    try:
        with sqlite3.connect(NEWS_DB_FILE) as con:
            con.row_factory = sqlite3.Row
            where = "WHERE published_ts >= ?" if fresh_only else ""
            params = (now_ts - NEWS_MAX_AGE_SECONDS,) if fresh_only else ()
            rows = con.execute(f"SELECT * FROM news_items {where} ORDER BY fetched_ts DESC LIMIT ?", (*params, max(1, min(200, limit)))).fetchall()
            return {"ok": True, "db": NEWS_DB_FILE, "count": len(rows), "items": [dict(r) for r in rows]}
    except Exception as e:
        return {"ok": False, "error": str(e), "db": NEWS_DB_FILE}

class TelegramNewsRequest(BaseModel):
    channel: str

@app.post("/news/telegram")
async def news_telegram(req: TelegramNewsRequest):
    channel = (req.channel or "").lstrip("@").strip()
    if not channel:
        return {"ok": False, "error": "channel name required"}
    now = time.monotonic()
    hit = _tg_cache.get(channel)
    if hit and hit[0] > now:
        return {**hit[1], "cached": True}
    url = f"https://t.me/s/{channel}"
    headers = {"User-Agent": _YAHOO_UA, "Accept": "text/html,*/*"}
    try:
        async with http_client(timeout=10, follow_redirects=True, headers=headers) as c:
            r = await c.get(url)
    except httpx.HTTPError as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}", "channel": channel}
    if r.status_code != 200:
        return {"ok": False, "error": f"HTTP {r.status_code}", "channel": channel}
    raw_msgs = re.findall(
        r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>',
        r.text, re.DOTALL
    )
    if not raw_msgs:
        return {
            "ok":      False,
            "channel": channel,
            "error":   "no messages parsed",
            "html_size": len(r.text),
        }
    headlines: list[str] = []
    for body in raw_msgs[-30:]:
        clean = re.sub(r"<br\s*/?>", " ", body, flags=re.I)
        clean = re.sub(r"<[^>]+>", " ", clean)
        clean = re.sub(r"&[a-z]+;", " ", clean)
        clean = re.sub(r"\s+", " ", clean).strip()
        if clean and len(clean) >= 10:
            headlines.append(clean[:280])
    score, matched = 0.0, 0
    for h in headlines:
        words = set(w.lower() for w in re.findall(r"[A-Za-z]+", h))
        b = len(words & _BULL_WORDS)
        s = len(words & _BEAR_WORDS)
        if b or s:
            matched += 1
            score += (b - s) / max(b + s, 1)
    sentiment = round(score / matched, 3) if matched else 0.0
    payload = {
        "ok":              True,
        "channel":         channel,
        "sentiment_score": sentiment,
        "headlines":       headlines[-10:],
        "count":           len(headlines),
        "matched":         matched,
        "fetched_at":      int(time.time()),
        "cached":          False,
    }
    _tg_cache[channel] = (now + TG_TTL, payload)
    return payload


# ========================= ADVANCED SIGNAL ENGINE =========================
# Senior-dev note:
# News is treated as a confirmation layer only. The execution decision is based on
# weighted consensus: technicals 60%, news 20%, global/risk context 10%, VIX 10%.
# This prevents the bot from buying options just because a headline looks bullish.

_HIGH_IMPACT_TERMS = {
    "rbi", "fed", "inflation", "cpi", "rate", "rates", "policy", "repo", "war",
    "election", "budget", "crude", "oil", "dollar", "usd", "yield", "yields",
    "fii", "dii", "banknifty", "nifty", "sensex", "global", "gift", "sgx",
}
_BULL_PHRASES = {
    "rate cut": 0.35, "beats estimates": 0.35, "strong earnings": 0.30,
    "record high": 0.25, "fii buying": 0.30, "dii buying": 0.20,
    "crude falls": 0.20, "dollar weakens": 0.15, "inflation cools": 0.25,
    "positive global cues": 0.25, "gift nifty up": 0.20,
}
_BEAR_PHRASES = {
    "rate hike": -0.35, "misses estimates": -0.35, "weak earnings": -0.30,
    "fii selling": -0.30, "crude rises": -0.20, "dollar strengthens": -0.15,
    "inflation rises": -0.25, "negative global cues": -0.25, "gift nifty down": -0.20,
    "war escalates": -0.35, "sell off": -0.35, "selloff": -0.35,
}

class AdvancedSignalRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    min_confidence: int = 60


def _clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def _round_to_tick(price: float, tick: float = 0.05) -> float:
    """NSE F&O options trade in fixed tick-size increments (0.05). A limit price
    that isn't an exact multiple gets rejected outright by the exchange (error
    code 16283: 'Order price is not a multiple of tick size') — this happened in
    practice because ltp * (1 + slippage%) rarely lands on a clean 0.05 step."""
    if tick <= 0:
        return round(price, 2)
    steps = round(price / tick)
    return round(steps * tick, 2)


def _ema(values: list[float], period: int) -> float | None:
    if not values:
        return None
    if len(values) < period:
        return sum(values) / len(values)
    k = 2 / (period + 1)
    ema = sum(values[:period]) / period
    for price in values[period:]:
        ema = price * k + ema * (1 - k)
    return ema


def _rsi(values: list[float], period: int = 14) -> float | None:
    if len(values) < period + 1:
        return None
    gains, losses = [], []
    for i in range(1, len(values)):
        diff = values[i] - values[i - 1]
        gains.append(max(diff, 0))
        losses.append(abs(min(diff, 0)))
    gains = gains[-period:]
    losses = losses[-period:]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def _macd(values: list[float]) -> dict:
    if len(values) < 26:
        return {"macd": None, "signal": None, "histogram": None}
    macd_line = (_ema(values, 12) or 0) - (_ema(values, 26) or 0)
    # lightweight signal approximation from rolling macd values
    macd_series = []
    for i in range(26, len(values) + 1):
        sub = values[:i]
        macd_series.append((_ema(sub, 12) or 0) - (_ema(sub, 26) or 0))
    signal = _ema(macd_series, 9) if macd_series else None
    hist = macd_line - signal if signal is not None else None
    return {"macd": round(macd_line, 4), "signal": round(signal, 4) if signal is not None else None, "histogram": round(hist, 4) if hist is not None else None}



# Legacy headline aggregation is intentionally bypassed. The production news layer
# above already handles freshness, relevance, impact, confidence and SQLite memory.
async def _advanced_news_context(instrument: str) -> dict:
    base = await news_sentiment(NewsSentimentRequest(instrument=instrument, max_age_seconds=NEWS_MAX_AGE_SECONDS))
    bias = base.get("bias", "NEUTRAL")
    return {
        "bias": bias,
        "sentiment_score": float(base.get("sentiment_score") or 0),
        "confidence": int(base.get("confidence") or 0),
        "coverage": int(base.get("coverage") or 0),
        "impact_score": int(base.get("impact_score") or 0),
        "fresh_count": int(base.get("fresh_count") or 0),
        "usable_count": int(base.get("usable_count") or 0),
        "headlines": list(base.get("headlines") or [])[:12],
        "scored_items": list(base.get("items") or [])[:12],
        "rss_error": base.get("error"),
        "source": "free_rss_sqlite_fresh_only_no_telegram_no_claude",
        "rule": base.get("rule"),
    }


def _technical_from_market(md: dict, prices: list[float]) -> dict:
    ltp = float(md.get("ltp") or 0)
    open_ = float(md.get("open") or ltp or 0)
    high = float(md.get("high") or ltp or 0)
    low = float(md.get("low") or ltp or 0)
    vix = float(md.get("vix") or 15)
    change = float(md.get("change") or 0)
    momentum_5m = float(md.get("momentum_5m") or 0)
    if ltp > 0 and (not prices or prices[-1] != ltp):
        prices = prices + [ltp]
    ema20 = _ema(prices, 20) if prices else None
    ema50 = _ema(prices, 50) if prices else None
    # Require a minimum sample size before trusting RSI/momentum/breakout —
    # with only a handful of ticks these are dominated by quote-to-quote noise
    # rather than real price action, which was flipping the composite score
    # sign cycle-to-cycle on essentially flat price action.
    MIN_TICKS_FOR_NOISY_SIGNALS = 20
    have_enough_data = len(prices) >= MIN_TICKS_FOR_NOISY_SIGNALS
    rsi14 = _rsi(prices, 14) if (prices and have_enough_data) else None
    macd = _macd(prices) if prices else {"macd": None, "signal": None, "histogram": None}
    day_range = max(high - low, 0.01)
    vwap_proxy = (high + low + ltp) / 3 if ltp else 0

    score = 0.0
    reasons: list[str] = []
    if ltp and ema20:
        if ltp > ema20:
            score += 0.18; reasons.append("price_above_ema20")
        else:
            score -= 0.18; reasons.append("price_below_ema20")
    if ema20 and ema50:
        if ema20 > ema50:
            score += 0.16; reasons.append("ema20_above_ema50")
        else:
            score -= 0.16; reasons.append("ema20_below_ema50")
    if rsi14 is not None:
        if 55 <= rsi14 <= 70:
            score += 0.16; reasons.append("rsi_bullish_not_overbought")
        elif 30 <= rsi14 <= 45:
            score -= 0.16; reasons.append("rsi_bearish_not_oversold")
        elif rsi14 > 78:
            score -= 0.10; reasons.append("rsi_overbought")
        elif rsi14 < 22:
            score += 0.10; reasons.append("rsi_oversold_bounce_zone")
    if macd.get("histogram") is not None:
        if macd["histogram"] > 0:
            score += 0.14; reasons.append("macd_positive")
        else:
            score -= 0.14; reasons.append("macd_negative")
    if ltp > vwap_proxy:
        score += 0.10; reasons.append("price_above_vwap_proxy")
    elif ltp:
        score -= 0.10; reasons.append("price_below_vwap_proxy")
    # opening range / intraday breakout proxy — tightened from 0.15 to 0.06 of the
    # day's range so this only fires on genuine proximity to the extreme, not a
    # wide 15%-of-range zone that quote jitter wanders in and out of repeatedly.
    # Also gated behind have_enough_data so it doesn't fire on thin early-session data.
    if have_enough_data:
        if ltp >= high - day_range * 0.06 and change > 0:
            score += 0.14; reasons.append("near_day_high_breakout")
        if ltp <= low + day_range * 0.06 and change < 0:
            score -= 0.14; reasons.append("near_day_low_breakdown")
        # momentum threshold widened from 0.08% to 0.20% so sub-point quote noise
        # (a couple of points on a ~24,000 index) can't flip this each cycle.
        if momentum_5m > 0.20:
            score += 0.10; reasons.append("positive_5m_momentum")
        elif momentum_5m < -0.20:
            score -= 0.10; reasons.append("negative_5m_momentum")
    else:
        reasons.append("thin_data_momentum_breakout_skipped")

    # Support/resistance zones from previous day's classic floor pivots. Price
    # stalling just under a resistance level (without breaking it) commonly sees
    # rejection; stalling just above a support level commonly sees a bounce. A
    # genuine breakout/breakdown past the level (with momentum behind it) flips
    # that read into a continuation signal instead.
    sr_info = None
    pivots = md.get("pivots")
    if pivots and ltp:
        levels = sorted([pivots["s3"], pivots["s2"], pivots["s1"], pivots["pivot"],
                          pivots["r1"], pivots["r2"], pivots["r3"]])
        resistance_above = min([lv for lv in levels if lv > ltp], default=None)
        support_below    = max([lv for lv in levels if lv < ltp], default=None)
        tolerance = max(day_range * 0.10, ltp * 0.0015) if ltp else 0
        near_resistance  = resistance_above is not None and (resistance_above - ltp) <= tolerance
        near_support     = support_below    is not None and (ltp - support_below) <= tolerance
        broke_resistance = resistance_above is not None and ltp > resistance_above + tolerance * 0.3
        broke_support    = support_below    is not None and ltp < support_below - tolerance * 0.3

        if near_resistance and not broke_resistance:
            score -= 0.12; reasons.append(f"near_resistance_{resistance_above}")
        if near_support and not broke_support:
            score += 0.12; reasons.append(f"near_support_{support_below}")
        if have_enough_data:
            if broke_resistance and momentum_5m > 0:
                score += 0.12; reasons.append(f"resistance_breakout_{resistance_above}")
            if broke_support and momentum_5m < 0:
                score -= 0.12; reasons.append(f"support_breakdown_{support_below}")

        sr_info = {
            "pivot_levels": pivots,
            "resistance_above": resistance_above, "support_below": support_below,
            "near_resistance": near_resistance, "near_support": near_support,
            "broke_resistance": broke_resistance, "broke_support": broke_support,
        }

    score = _clamp(score, -1.0, 1.0)
    bias = "BULLISH" if score >= 0.25 else "BEARISH" if score <= -0.25 else "NEUTRAL"
    data_quality = min(100, 25 + len(prices) * 3)
    confidence = int(_clamp(abs(score) * 100 * 0.75 + data_quality * 0.25, 0, 100))
    return {
        "bias": bias,
        "technical_score": round(score, 3),
        "confidence": confidence,
        "data_points": len(prices),
        "ltp": ltp,
        "open": open_, "high": high, "low": low, "vwap_proxy": round(vwap_proxy, 2),
        "change": change, "momentum_5m": momentum_5m, "vix": vix,
        "ema20": round(ema20, 2) if ema20 else None,
        "ema50": round(ema50, 2) if ema50 else None,
        "rsi14": round(rsi14, 2) if rsi14 is not None else None,
        "macd": macd,
        "support_resistance": sr_info,
        "reasons": reasons,
    }


def _market_regime_score(md: dict, technical: dict) -> dict:
    vix = float(md.get("vix") or 15)
    change = float(md.get("change") or 0)
    score = 0.0
    reasons = []
    # High VIX -> bearish directional push, restored at user's explicit request
    # (their view: elevated VIX in Indian markets tends to coincide with
    # downside/PE outcomes). Low VIX intentionally has NO directional effect —
    # that was the earlier bug (a near-constant bullish nudge, since India VIX
    # sits under 13 most sessions) and stays fixed; this asymmetry (bearish lean
    # on high VIX, neutral on low VIX) is a deliberate choice, not an oversight.
    if vix >= 22:
        score -= 0.25
        reasons.append("high_vix_bearish_lean")
    else:
        reasons.append("normal_or_low_vix_no_directional_bias")
    if abs(change) >= 0.35:
        score += 0.10 if change > 0 else -0.10
        reasons.append("index_direction_confirmed")
    else:
        reasons.append("no_confirmed_move_yet")
    return {"score": round(_clamp(score, -1, 1), 3), "vix": vix,
            "confidence_penalty": 0.0, "reasons": reasons}


# ── Chart strategy (strategy.py) ─────────────────────────────────────────
STRATEGY_PARAMS = strategy.Params()
AUTO_MAX_LOTS = 1             # automatic trades never buy more than this
MAX_SIGNAL_AGE_SECONDS = 90   # act only just after a candle closes, as tested
MIN_TICKS_PER_CANDLE = 5
_candle_cache: dict[str, dict] = {}
_history_cache: dict[str, dict] = {}


async def _yahoo_5m(instrument: str, days: int) -> list[dict]:
    async with http_client(timeout=10) as c:
        bars, err = await _yahoo_intraday_bars(c, instrument, days, "5m")
    if err:
        logger.warning(f"5m candles for {instrument}: {err}")
        return []
    return [b for b in bars if None not in (b["open"], b["high"], b["low"], b["close"])]


def _to_candle(b: dict, tz) -> tuple:
    t = datetime.fromtimestamp(b["t"], tz)
    return t.date(), {"m": t.hour * 60 + t.minute, "o": b["open"], "h": b["high"], "l": b["low"], "c": b["close"]}


async def _chart_context(instrument: str, now) -> "strategy.Context | None":
    """Earlier sessions, fetched once a day."""
    cached = _history_cache.get(instrument)
    if cached and cached["date"] == now.date():
        return cached["ctx"]
    sessions: dict = {}
    for b in await _yahoo_5m(instrument, 30):
        day, candle = _to_candle(b, now.tzinfo)
        if day < now.date() and strategy.SESSION_START <= candle["m"] < 15 * 60 + 30:
            sessions.setdefault(day, []).append(candle)
    full = [sessions[d] for d in sorted(sessions) if len(sessions[d]) >= 70]
    if len(full) < 5:
        return None
    ctx = strategy.build_context(full)
    _history_cache[instrument] = {"date": now.date(), "ctx": ctx}
    return ctx


async def _today_candles(instrument: str, now) -> list[dict]:
    """Completed 5-minute candles for today. A Yahoo candle counts as complete
    once Yahoo shows a later one; until then our own recorded ticks fill in."""
    cached = _candle_cache.get(instrument)
    if not cached or time.time() - cached["at"] > 20:
        cached = {"at": time.time(), "bars": await _yahoo_5m(instrument, 1)}
        _candle_cache[instrument] = cached
    now_min = now.hour * 60 + now.minute
    out: dict = {}
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    for ts, b in tick_recorder.candles(instrument, midnight).items():
        t = datetime.fromtimestamp(ts, now.tzinfo)
        if b["n"] >= MIN_TICKS_PER_CANDLE:
            out[t.hour * 60 + t.minute] = {k: b[k] for k in ("o", "h", "l", "c")}
    today = [c for d, c in (_to_candle(b, now.tzinfo) for b in cached["bars"]) if d == now.date()]
    for c in today[:-1]:
        if c["m"] % strategy.BAR_MIN == 0:
            out[c["m"]] = c
    return [{**out[m], "m": m} for m in sorted(out)
            if strategy.SESSION_START <= m and m + strategy.BAR_MIN <= min(now_min, 15 * 60 + 30)]


async def _chart_decision(instrument: str) -> dict:
    """The strategy's decision right now. Anything missing or late means WAIT."""
    now = _ist_now()

    def wait(reason: str, base: dict | None = None) -> dict:
        return {**(base or {"day_type": "UNKNOWN", "setup": None, "features": {}, "checks": []}),
                "action": "WAIT", "reason": reason}

    try:
        ctx = await _chart_context(instrument, now)
        bars = await _today_candles(instrument, now)
    except Exception as e:
        logger.exception("chart data failed")
        return wait(f"chart data failed: {type(e).__name__}")
    if ctx is None:
        return wait("no 5-minute history available, not trading blind")
    if not bars:
        return wait("no completed candles yet today")
    gaps = (bars[-1]["m"] - strategy.SESSION_START) // strategy.BAR_MIN + 1 - len(bars)
    if gaps > 2:
        return wait(f"{gaps} candles missing today, not trading on a broken chart")
    d = strategy.analyze(bars, ctx, STRATEGY_PARAMS)
    if d["action"] == "WAIT":
        return d
    age = now.hour * 3600 + now.minute * 60 + now.second - (bars[-1]["m"] + strategy.BAR_MIN) * 60
    if age > MAX_SIGNAL_AGE_SECONDS:
        return wait(f"{d['reason']}, but that candle closed {age}s ago", d)
    if risk_engine.s.trades_today >= STRATEGY_PARAMS.max_trades_per_day:
        return wait(f"already {risk_engine.s.trades_today} trades today", d)
    return d


def _minutes_to_expiry(expiry) -> float:
    """Kotak sends a date string or epoch seconds. For NSE F&O that epoch counts
    from 1980, not 1970, so an epoch in the past is shifted by ten years."""
    now = _ist_now()
    s = str(expiry).strip()
    day = None
    if s.isdigit():
        epoch = int(s)
        if epoch < now.timestamp() - 2 * 86400:
            epoch += 315511200
        day = datetime.fromtimestamp(epoch, now.tzinfo)
    else:
        for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d%b%Y", "%d-%b-%Y"):
            try:
                day = datetime.strptime(s, fmt).replace(tzinfo=now.tzinfo)
                break
            except ValueError:
                continue
    if day is not None:
        left = (day.replace(hour=15, minute=30, second=0) - now).total_seconds() / 60
        if -1440 < left < 60 * 1440:
            return max(1.0, left)
    logger.warning(f"could not read expiry {expiry!r}, assuming 3 days for stop sizing")
    return 3 * 1440.0


@app.post("/signals/advanced")
async def advanced_signal(req: AdvancedSignalRequest):
    # Market data fetch also records ticks, which improves indicators over time.
    md = await get_market_data(QuoteRequest(session_id=req.session_id, instrument=req.instrument))
    if not md.get("success"):
        return {"success": False, "error": "market data failed", "market_data": md}
    try:
        prices = tick_recorder.prices(req.instrument.upper(), limit=120)  # added in ticks.py
    except Exception:
        prices = []
    technical = _technical_from_market(md, prices)
    news = await _advanced_news_context(req.instrument)
    regime = _market_regime_score(md, technical)

    # News reintegrated into the decision (previous removal was partly based on a
    # misleading log line — the log always said "0 headlines" due to a display bug
    # reading a nonexistent field, even when usable_count was genuinely > 0 server-
    # side). The dynamic gate below is real: news only gets weight when there is
    # actually fresh, relevant coverage; on a genuine no-news read it drops out
    # entirely rather than contributing noise.
    have_news = int(news.get("usable_count") or 0) > 0
    # VIX no longer has any standalone DIRECTIONAL term — the earlier low-VIX
    # bullish bug and the high-VIX bearish penalty (fixed above, in
    # _market_regime_score) were the same category error: treating volatility
    # magnitude as if it were directional information. VIX now only affects
    # confidence, via regime["confidence_penalty"] — genuine caution about
    # buying expensive/volatile premiums, applied symmetrically to both
    # BUY_CE and BUY_PE rather than pushing toward one side.
    conf_penalty = regime.get("confidence_penalty", 0.0)
    if have_news:
        composite = (
            technical["technical_score"] * 0.65 +
            news["sentiment_score"] * 0.20 +
            regime["score"] * 0.15
        )
        confidence = int(_clamp(
            technical["confidence"] * 0.65 +
            news["confidence"] * 0.20 +
            abs(regime["score"]) * 100 * 0.15 +
            10 - conf_penalty,
            0, 100
        ))
    else:
        composite = (
            technical["technical_score"] * 0.85 +
            regime["score"] * 0.15
        )
        confidence = int(_clamp(
            technical["confidence"] * 0.85 +
            abs(regime["score"]) * 100 * 0.15 +
            10 - conf_penalty,
            0, 100
        ))

    composite = round(_clamp(composite, -1.0, 1.0), 3)
    # The indicator score above is shown for information. The decision comes from
    # the chart strategy, the only part that has been tested on past data.
    chart = await _chart_decision(req.instrument.upper())
    action = chart["action"]
    option_side = {"BUY_CE": "CE", "BUY_PE": "PE"}.get(action)

    risk_ok, risk_reason = risk_engine.can_trade(0)
    if not risk_ok:
        action = "BLOCKED_BY_RISK"
        option_side = None

    try:
        _record_hourly_sample(req.instrument, md, technical, regime, composite, confidence, action)
    except Exception as e:
        logger.warning(f"hourly sample recording failed (non-fatal): {e}")
    try:
        _record_fifteen_min_sample(req.instrument, md, technical, regime, composite, confidence, action)
    except Exception as e:
        logger.warning(f"15-min sample recording failed (non-fatal): {e}")

    return {
        "success": True,
        "instrument": req.instrument.upper(),
        "action": action,
        "option_side": option_side,
        "confidence": confidence,
        "composite_score": composite,
        "min_confidence": req.min_confidence,
        "weights": (
            {"technical": 0.65, "news": 0.20, "market_regime": 0.15}
            if have_news else
            {"technical": 0.85, "news": 0.00, "market_regime": 0.15}
        ),
        "chart": chart,
        "technical": technical,
        "news": news,
        "market_regime": regime,
        "risk": {"allowed": risk_ok, "reason": risk_reason, "state": risk_engine.state()},
        "market_data": {k: md.get(k) for k in ("ltp", "open", "high", "low", "change", "vix", "momentum_5m", "source")},
        "execution_note": "Use this signal only as pre-trade confirmation. Keep separate order placement and stop-loss logic active.",
    }

@app.post("/news/advanced")
async def advanced_news(req: AdvancedSignalRequest):
    return await _advanced_news_context(req.instrument)

# ======================= END ADVANCED SIGNAL ENGINE =======================

@app.post("/quotes/stream_status")
async def stream_status(req: SessionRequest):
    s = streamers.get(req.session_id)
    if s is None:
        return {"running": False, "message": "no streamer for this session"}
    return {"running": True, **s.status()}

@app.post("/scrip/search")
async def search_scrip(req: SearchRequest):
    sess = get_session(req.session_id)
    async with http_client(timeout=15) as c:
        try:
            params = {"symbol": req.symbol, "exchange_segment": req.exchange_segment}
            if req.expiry:        params["expiry"] = req.expiry
            if req.option_type:   params["option_type"] = req.option_type
            if req.strike_price:  params["strike_price"] = req.strike_price
            r = await c.get(
                f"{sess['base_url']}/quick/scrips/search",
                headers={"Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY},
                params=params)
            data, err = safe_json(r)
            if err:
                return {"success": False, "error": err}
            return data
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

class ChainRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    spot:       float = 0.0
    n_strikes:  int = 5

@app.post("/chain/quotes")
async def chain_quotes_legacy(req: ChainRequest):
    req2 = ChainRequest(
        session_id=req.session_id, instrument=req.instrument,
        spot=req.spot or 0, n_strikes=req.n_strikes,
    )
    return await chain_atm(req2)

def _fo_segment(instrument: str) -> str:
    return "bse_fo" if instrument.upper() == "SENSEX" else "nse_fo"

@app.post("/chain/atm")
async def chain_atm(req: ChainRequest):
    sess = get_session(req.session_id)
    inst = INSTRUMENT_TOKENS.get(req.instrument.upper())
    if not inst:
        raise HTTPException(status_code=400, detail=f"Unknown instrument: {req.instrument}")
    spot = req.spot
    if spot <= 0:
        async with http_client(timeout=10) as c:
            ltp, err = await _ltp_via_script_details(c, sess, inst["neo_symbol"], inst["exchange_segment"])
            if ltp is None or ltp <= 0:
                return {"success": False, "error": f"spot fetch failed: {err}", "instrument": req.instrument}
            spot = ltp
    try:
        chain_meta = await scrip_master.find_atm_chain(sess, req.instrument, spot, n=req.n_strikes)
    except Exception as e:
        logger.error(f"chain/atm scrip master: {e}")
        return {"success": False, "error": f"scrip master: {e}", "instrument": req.instrument, "spot": spot}
    if not chain_meta["strikes"]:
        return {
            "success": False,
            "error": "no option strikes resolved",
            "instrument": req.instrument, "spot": spot,
            "scrip_status": "ok",
        }
    legs: list[tuple[str, str, dict]] = []
    for row in chain_meta["strikes"]:
        for side in ("ce", "pe"):
            leg = row.get(side)
            if leg and leg.get("p_symbol"):
                legs.append((str(row["strike"]), side, leg))
    out_strikes: dict[float, dict] = {
        r["strike"]: {"strike": r["strike"], "atm": r["strike"] == chain_meta["atm"], "ce": None, "pe": None}
        for r in chain_meta["strikes"]
    }
    fo_seg = _fo_segment(req.instrument)
    ltps = await _option_ltps(sess, [(fo_seg, leg["p_symbol"]) for _, _, leg in legs])
    for strike_key, side, leg in legs:
        ltp = ltps.get(leg["p_symbol"], 0.0)
        out_strikes[float(strike_key)][side] = {
            "ltp":          ltp,
            "p_symbol":     leg["p_symbol"],
            "p_trd_symbol": leg["p_trd_symbol"],
            "lot_size":     leg["lot_size"],
            "error":        None if ltp > 0 else "no price from Kotak",
        }
    return {
        "success":    True,
        "instrument": req.instrument,
        "spot":       spot,
        "atm":        chain_meta["atm"],
        "expiry":     chain_meta["expiry"],
        "step":       chain_meta["step"],
        "strikes":    [out_strikes[r["strike"]] for r in chain_meta["strikes"]],
    }

class MCXChainPreviewRequest(BaseModel):
    session_id: str
    symbol: str = "CRUDEOIL"
    n_strikes: int = 5
    strike_step: float = 50.0

class HistoricalDataTestRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    days_back: int = 5
    resolution: str = "5"  # minutes, as a string per most broker historical APIs

@app.post("/test/historical_data")
async def test_historical_data(req: HistoricalDataTestRequest):
    """DIAGNOSTIC ONLY — tries several plausible request shapes against Kotak's
    historical candle endpoint (referenced in Kotak-Neo GitHub issues as
    /charts/v1/scrip/history, though public documentation of its exact required
    parameters wasn't available at the time this was written, and other
    developers have reported unreliable/503 responses from it). This tries a
    few reasonable variations and returns every attempt's raw result, so we can
    see empirically what — if anything — actually works for this account,
    rather than guessing blindly. Not wired into any trading logic."""
    sess = get_session(req.session_id)
    inst = req.instrument.upper()
    if inst not in INSTRUMENT_TOKENS:
        return {"success": False, "error": f"unknown instrument {inst}"}
    meta = INSTRUMENT_TOKENS[inst]
    token = meta["instrument_token"]
    seg = meta["exchange_segment"]
    now_ts = int(time.time())
    from_ts = now_ts - req.days_back * 86400
    base = sess["base_url"].rstrip("/")
    headers = {"Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY}
    attempts = []

    async def try_call(label, method, url, **kwargs):
        try:
            async with http_client(timeout=15) as c:
                if method == "GET":
                    r = await c.get(url, headers=headers, **kwargs)
                else:
                    r = await c.post(url, headers=headers, **kwargs)
            body_snippet = (r.text or "")[:500]
            attempts.append({
                "label": label, "method": method, "url": url,
                "params_or_body": kwargs.get("params") or kwargs.get("json"),
                "status_code": r.status_code,
                "body_snippet": body_snippet,
            })
        except Exception as e:
            attempts.append({
                "label": label, "method": method, "url": url,
                "params_or_body": kwargs.get("params") or kwargs.get("json"),
                "error": f"{type(e).__name__}: {e}",
            })

    # Attempt 1: GET /charts/v1/scrip/history with query params (per the GitHub
    # issue reference — path confirmed to exist, params unconfirmed)
    await try_call(
        "GET charts/v1/scrip/history (query params)", "GET",
        f"{base}/charts/v1/scrip/history",
        params={"exchange": seg, "token": token, "resolution": req.resolution,
                "from": from_ts, "to": now_ts},
    )
    # Attempt 2: same path, POST with JSON body (some broker APIs of similar
    # shape — Dhan, GoPocket — use POST with a body instead of GET query params)
    await try_call(
        "POST charts/v1/scrip/history (json body)", "POST",
        f"{base}/charts/v1/scrip/history",
        json={"exchange": seg, "token": token, "resolution": req.resolution,
              "from": str(from_ts), "to": str(now_ts)},
    )
    # Attempt 3: symbol-name-based params instead of token, in case that's
    # what's actually expected (mirrors how /quotes/ltp uses neo_symbol)
    await try_call(
        "GET charts/v1/scrip/history (symbol name)", "GET",
        f"{base}/charts/v1/scrip/history",
        params={"exchange": seg, "symbol": meta["neo_symbol"], "resolution": req.resolution,
                "from": from_ts, "to": now_ts},
    )
    return {"instrument": inst, "token": token, "segment": seg, "attempts": attempts,
            "note": "Diagnostic only. Look at status_code/body_snippet per attempt to see which (if any) actually returned candle data."}

@app.post("/chain/mcx_preview")
async def chain_mcx_preview(req: MCXChainPreviewRequest):
    """READ-ONLY preview of an MCX commodity options chain — no order placement
    wiring yet. This is step 1 of adding MCX support: confirm we can actually
    resolve the scrip master, find the front-month future as a spot reference,
    and pull live CE/PE premiums, before building affordability/selection/order
    logic on top (which is where NSE required several rounds of real fixes).
    Field-name assumptions (pSymbolName, pOptionType, lExpiryDate, etc.) are
    carried over from the NSE scrip master schema and may need adjusting once
    we see real MCX rows — check the 'debug' field in the response if anything
    looks off."""
    sess = get_session(req.session_id)
    debug: dict = {}
    try:
        fut = await scrip_master.nearest_future(sess, req.symbol, segment="mcx_fo")
    except Exception as e:
        logger.error(f"chain/mcx_preview scrip master (future lookup): {e}")
        return {"success": False, "error": f"scrip master future lookup: {e}", "symbol": req.symbol}
    if not fut:
        return {"success": False, "error": f"no futures contract found for {req.symbol} in mcx_fo scrip master",
                "symbol": req.symbol, "hint": "check pSymbolName spelling in the mcx_fo CSV — may not be exactly 'CRUDEOIL'"}
    debug["front_month_future"] = fut

    async with http_client(timeout=15) as c:
        spot, spot_err = await _ltp_via_script_details(c, sess, fut["p_symbol"], "mcx_fo")
    if spot is None or spot <= 0:
        return {"success": False, "error": f"could not fetch future LTP as spot reference: {spot_err}",
                "symbol": req.symbol, "debug": debug}
    debug["spot_source"] = "front_month_future_ltp"

    try:
        chain_meta = await scrip_master.find_atm_chain(
            sess, req.symbol, spot, n=req.n_strikes, step=req.strike_step, segment="mcx_fo"
        )
    except Exception as e:
        logger.error(f"chain/mcx_preview find_atm_chain: {e}")
        return {"success": False, "error": f"scrip master options lookup: {e}", "symbol": req.symbol,
                "spot": spot, "debug": debug}
    if not chain_meta["strikes"]:
        return {"success": False, "error": "no option strikes resolved for this symbol/segment",
                "symbol": req.symbol, "spot": spot, "debug": debug,
                "hint": "check pSymbolName in mcx_fo CSV matches exactly, and that options (not just futures) exist for this symbol"}

    legs: list[tuple[str, str, dict]] = []
    for row in chain_meta["strikes"]:
        for side in ("ce", "pe"):
            leg = row.get(side)
            if leg and leg.get("p_symbol"):
                legs.append((str(row["strike"]), side, leg))
    out_strikes: dict[float, dict] = {
        r["strike"]: {"strike": r["strike"], "atm": r["strike"] == chain_meta["atm"], "ce": None, "pe": None}
        for r in chain_meta["strikes"]
    }
    async with http_client(timeout=15) as c:
        for i in range(0, len(legs), 8):
            batch = legs[i:i + 8]
            results = await asyncio.gather(*[
                _ltp_via_script_details(c, sess, leg["p_symbol"], "mcx_fo")
                for _, _, leg in batch
            ], return_exceptions=True)
            for (strike_key, side, leg), result in zip(batch, results):
                if isinstance(result, Exception):
                    ltp, err = None, str(result)
                else:
                    ltp, err = result
                lot_size = leg["lot_size"]
                out_strikes[float(strike_key)][side] = {
                    "ltp":          ltp if ltp is not None else 0.0,
                    "p_symbol":     leg["p_symbol"],
                    "p_trd_symbol": leg["p_trd_symbol"],
                    "lot_size":     lot_size,
                    "cost_per_lot": round((ltp or 0) * lot_size, 2) if lot_size else None,
                    "error":        err,
                }
            if i + 8 < len(legs):
                await asyncio.sleep(1.0)
    return {
        "success":       True,
        "symbol":        req.symbol,
        "front_month_future": fut,
        "spot":          spot,
        "atm":           chain_meta["atm"],
        "expiry":        chain_meta["expiry"],
        "step":          chain_meta["step"],
        "strikes":       [out_strikes[r["strike"]] for r in chain_meta["strikes"]],
        "debug":         debug,
        "note":          "READ-ONLY preview — order placement is not wired up for MCX yet.",
    }

class RiskCheckRequest(BaseModel):
    required_margin: float = 0.0

@app.get("/hourly/report")
async def hourly_report_live(instrument: str = "NIFTY"):
    """Live version of the backtest's hourly report — same shape/columns, built
    up automatically from real /signals/advanced calls through the trading day
    rather than replayed historical data. The current (in-progress) hour is
    included with whatever samples have accumulated so far; it'll keep updating
    as the day continues since the frontend just re-polls this."""
    inst = instrument.upper()
    state = _hourly_state.get(inst)
    if not state or not state["hours"]:
        return {"success": True, "date": _ist_now().strftime("%Y-%m-%d"), "instrument": inst, "rows": []}
    rows = []
    for bucket, h in sorted(state["hours"].items()):
        if not h["nifty_values"]:
            continue
        nifty_open = h["nifty_values"][0]
        nifty_close = h["nifty_values"][-1]
        nifty_high = max(h["nifty_highs"]) if h["nifty_highs"] else nifty_close
        nifty_low = min(h["nifty_lows"]) if h["nifty_lows"] else nifty_close
        change_pct = (nifty_close - nifty_open) / nifty_open * 100 if nifty_open else 0
        vix_start = h["vix_values"][0] if h["vix_values"] else None
        vix_end = h["vix_values"][-1] if h["vix_values"] else None
        vix_momentum_pct = ((vix_end - vix_start) / vix_start * 100) if (vix_start and vix_end) else None
        avg_tech = sum(h["technical_scores"]) / len(h["technical_scores"]) if h["technical_scores"] else 0
        last_conf = h["confidences"][-1] if h["confidences"] else 0
        last_composite = h["composites"][-1] if h["composites"] else 0
        last_action = h["actions"][-1] if h["actions"] else "WAIT"
        rows.append({
            "hour": bucket,
            "nifty_open": round(nifty_open, 2), "nifty_close": round(nifty_close, 2),
            "nifty_high": round(nifty_high, 2), "nifty_low": round(nifty_low, 2),
            "nifty_change_pct": round(change_pct, 3),
            "vix_start": round(vix_start, 2) if vix_start else None,
            "vix_end": round(vix_end, 2) if vix_end else None,
            "vix_momentum_pct": round(vix_momentum_pct, 3) if vix_momentum_pct is not None else None,
            "technical_score": round(avg_tech, 3),
            "confidence": last_conf, "composite": last_composite, "lean": last_action,
            "samples": len(h["nifty_values"]),
        })
    return {"success": True, "date": state["date"], "instrument": inst, "rows": rows}

@app.get("/fifteenmin/report")
async def fifteen_min_report_live(instrument: str = "NIFTY"):
    """Same live-aggregation idea as /hourly/report, but bucketed every 15
    minutes and with a computed TREND classification per bucket — combines
    price direction with the technical lean, rather than leaving you to read
    raw numbers to figure out the trend yourself. Builds up automatically
    through the day from the same /signals/advanced calls already firing."""
    inst = instrument.upper()
    state = _fifteen_min_state.get(inst)
    if not state or not state["buckets"]:
        return {"success": True, "date": _ist_now().strftime("%Y-%m-%d"), "instrument": inst, "rows": []}
    rows = []
    for bucket, b in sorted(state["buckets"].items()):
        if not b["nifty_values"]:
            continue
        nifty_open = b["nifty_values"][0]
        nifty_close = b["nifty_values"][-1]
        nifty_high = max(b["nifty_highs"]) if b["nifty_highs"] else nifty_close
        nifty_low = min(b["nifty_lows"]) if b["nifty_lows"] else nifty_close
        change_pct = (nifty_close - nifty_open) / nifty_open * 100 if nifty_open else 0
        avg_tech = sum(b["technical_scores"]) / len(b["technical_scores"]) if b["technical_scores"] else 0
        last_conf = b["confidences"][-1] if b["confidences"] else 0
        last_composite = b["composites"][-1] if b["composites"] else 0
        last_action = b["actions"][-1] if b["actions"] else "WAIT"

        # Trend classification: price direction (this bucket's actual move) vs.
        # the technical lean (what the signal engine read during it). Agreement
        # gives a confident UP/DOWN call; disagreement is flagged as MIXED
        # rather than silently picking one side, since that disagreement is
        # itself useful information (e.g. price ticked up on noise while the
        # underlying technical picture stayed bearish).
        price_dir = "UP" if change_pct > 0.03 else "DOWN" if change_pct < -0.03 else "FLAT"
        tech_dir = "UP" if avg_tech > 0.05 else "DOWN" if avg_tech < -0.05 else "FLAT"
        if price_dir == "FLAT" and tech_dir == "FLAT":
            trend = "SIDEWAYS"
        elif price_dir == tech_dir:
            trend = f"{price_dir}TREND"
        elif price_dir == "FLAT" or tech_dir == "FLAT":
            trend = f"WEAK_{tech_dir if price_dir=='FLAT' else price_dir}"
        else:
            trend = "MIXED"

        rows.append({
            "bucket": bucket,
            "nifty_open": round(nifty_open, 2), "nifty_close": round(nifty_close, 2),
            "nifty_high": round(nifty_high, 2), "nifty_low": round(nifty_low, 2),
            "nifty_change_pct": round(change_pct, 3),
            "technical_score": round(avg_tech, 3),
            "confidence": last_conf, "composite": last_composite, "lean": last_action,
            "trend": trend,
            "samples": len(b["nifty_values"]),
        })
    return {"success": True, "date": state["date"], "instrument": inst, "rows": rows}

@app.get("/risk/state")
async def risk_state():
    return risk_engine.state()

@app.post("/risk/check")
async def risk_check(req: RiskCheckRequest):
    ok, reason = risk_engine.can_trade(req.required_margin)
    return {"allowed": ok, "reason": reason, "state": risk_engine.state()}

class LossLimitRequest(BaseModel):
    session_id: str
    enabled: bool

@app.post("/risk/loss_limit")
async def risk_loss_limit(req: LossLimitRequest):
    get_session(req.session_id)
    risk_engine.set_loss_limit(req.enabled)
    asyncio.create_task(_notify_trade(
        f"Daily loss limit switched {'ON' if req.enabled else 'OFF'}. Each trade's own stop loss stays on."))
    return {"success": True, "state": risk_engine.state()}

@app.post("/risk/reset_day")
async def risk_reset_day():
    risk_engine.reset_day()
    return {"success": True, "state": risk_engine.state()}

@app.get("/scrip/status")
async def scrip_status():
    cached = sorted(scrip_master._cache.keys())
    return {
        "cached_segments_today": [seg for seg, _ in cached],
        "cache_keys":            [{"segment": s, "date": d, "rows": len(scrip_master._cache[(s, d)])} for s, d in cached],
        "paths_cached":          scrip_master._paths_cache[0] if scrip_master._paths_cache else None,
    }

@app.post("/positions")
async def positions(req: SessionRequest):
    sess = get_session(req.session_id)
    async with http_client(timeout=15) as c:
        try:
            r = await c.get(f"{sess['base_url']}/quick/user/positions",
                headers={"Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY})
            data, err = safe_json(r)
            if err:
                return {"success": False, "error": err}
            return data
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/orders/list")
async def orders_list(req: SessionRequest):
    sess = get_session(req.session_id)
    async with http_client(timeout=15) as c:
        try:
            r = await c.get(f"{sess['base_url']}/quick/user/orders",
                headers={"Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY})
            data, err = safe_json(r)
            if err:
                return {"success": False, "error": err}
            return data
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

@app.post("/orders/place")
async def place_order(req: OrderRequest):
    if not rl.check_order():
        raise HTTPException(
            status_code=429,
            detail=f"Order rate limit exceeded. Status: {rl.status()['order_api']}"
        )
    return await _place_order(get_session(req.session_id), req)


async def _place_order(sess: dict, req: OrderRequest) -> dict:
    result, debug = await _place_order_raw(sess, req)
    if isinstance(result, dict) and result.get("stat") != "Ok":
        # Kotak rejects orders that exceed the exchange's per-order "freeze quantity"
        # for that scrip, e.g. "The maximum allowed quantity in this scrip is 1801
        # per order." If we know the lot size, auto-retry once with quantity reduced
        # to fit — floored to a whole number of lots — instead of failing outright.
        emsg = str(result.get("emsg") or "")
        m = re.search(r"maximum allowed quantity in this scrip is\s*(\d+)", emsg, re.IGNORECASE)
        if m and req.lot_size > 0:
            max_qty = int(m.group(1))
            try:
                current_qty = int(req.quantity)
            except ValueError:
                current_qty = None
            if current_qty and current_qty > max_qty:
                reduced_lots = max(1, max_qty // req.lot_size)
                reduced_qty = reduced_lots * req.lot_size
                if reduced_qty < current_qty:
                    logger.warning(
                        f"order/place freeze-qty rejection: requested={current_qty} "
                        f"exchange_max={max_qty} lot_size={req.lot_size} -> retrying with {reduced_qty}"
                    )
                    retry_req = req.model_copy(update={"quantity": str(reduced_qty)})
                    retry_result, retry_debug = await _place_order_raw(sess, retry_req)
                    debug.append({"step": "freeze_qty_auto_retry", "original_qty": current_qty,
                                  "exchange_max_qty": max_qty, "retried_qty": reduced_qty})
                    debug.extend(retry_debug)
                    if isinstance(retry_result, dict):
                        retry_result["auto_reduced_from_qty"] = current_qty
                        retry_result["placed_qty"] = reduced_qty
                        retry_result["debug"] = debug
                        if retry_result.get("stat") == "Ok":
                            logger.info(f"Order placed after freeze-qty auto-reduce: {retry_result}")
                        return retry_result
    if isinstance(result, dict):
        return {**result, "debug": debug}
    return {"success": False, "stat": "Not_Ok", "raw": result, "debug": debug}


async def _place_order_raw(sess: dict, req: OrderRequest):
    """Fires a single order/place HTTP call and returns (result_dict, debug_list).
    Factored out so /orders/place can transparently retry once with a reduced
    quantity if Kotak rejects for exceeding the exchange's freeze-quantity cap."""
    jData = {"am": req.amo, "dq": req.disclosed_quantity, "es": req.exchange_segment,
             "mp": req.market_protection, "pc": req.product, "pf": req.pf,
             "pr": req.price, "pt": req.order_type, "qt": req.quantity,
             "rt": req.validity, "tp": req.trigger_price, "ts": req.trading_symbol, "tt": req.transaction_type}
    if req.tag:
        jData["ig"] = req.tag
    debug = []
    url = f"{sess['base_url']}/quick/order/rule/ms/place"
    debug.append({
        "step": "pre",
        "url":  url,
        "ts":   req.trading_symbol,
        "tt":   req.transaction_type,
        "qt":   req.quantity,
        "pt":   req.order_type,
        "pc":   req.product,
        "es":   req.exchange_segment,
        "header_keys": ["Auth", "Sid", "neo-fin-key", "Content-Type"],
        "jdata_keys":  sorted(jData.keys()),
    })
    logger.info(f"order/place pre: ts={req.trading_symbol} tt={req.transaction_type} qt={req.quantity} pt={req.order_type}")
    body = f"jData={json.dumps(jData)}"
    debug[-1]["body_size"] = len(body)
    t0 = time.monotonic()
    try:
        r = await kotak_client().post(url,
            headers={"accept": "application/json",
                     "Auth": sess["session_token"], "Sid": sess["session_sid"],
                     "neo-fin-key": NEO_FIN_KEY,
                     "Content-Type": "application/x-www-form-urlencoded"},
            data={"jData": json.dumps(jData)})
    except httpx.HTTPError as e:
        debug.append({"step": "transport_error", "kind": type(e).__name__, "msg": str(e)})
        logger.warning(f"order/place transport_error: {type(e).__name__}: {e}")
        return {"success": False, "stat": "Not_Ok", "error": f"{type(e).__name__}: {e}"}, debug
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    debug.append({
        "step":         "http_response",
        "status_code":  r.status_code,
        "content_type": r.headers.get("content-type", ""),
        "body_snippet": (r.text or "")[:500],
        "elapsed_ms":   elapsed_ms,
    })
    result, err = safe_json(r)
    debug.append({
        "step":          "parsed",
        "parser_error":  err,
        "parsed_keys":   sorted(result.keys()) if isinstance(result, dict) else None,
        "stat":          result.get("stat") if isinstance(result, dict) else None,
        "nOrdNo":        result.get("nOrdNo") if isinstance(result, dict) else None,
        "stCode":        result.get("stCode") if isinstance(result, dict) else None,
        "emsg":          result.get("emsg") if isinstance(result, dict) else None,
    })
    if err:
        logger.warning(f"order/place parse_error http={r.status_code} err={err}")
        return {"success": False, "stat": "Not_Ok", "error": err}, debug
    if isinstance(result, dict) and result.get("stat") == "Ok":
        logger.info(f"Order placed: {result}")
        return result, debug
    logger.warning(
        f"order/place NOT OK http={r.status_code} stCode={result.get('stCode') if isinstance(result, dict) else '?'} "
        f"emsg={result.get('emsg') if isinstance(result, dict) else '?'}"
    )
    if isinstance(result, dict):
        return result, debug
    return {"success": False, "stat": "Not_Ok", "raw": result}, debug

@app.post("/orders/cancel")
async def cancel_order(req: CancelRequest):
    return await _cancel_order(get_session(req.session_id), req.order_no, req.am)

async def _cancel_order(sess: dict, order_no: str, am: str = "NO"):
    try:
        r = await kotak_client().post(f"{sess['base_url']}/quick/order/cancel",
            headers={"accept": "application/json", **_book_headers(sess),
                     "Content-Type": "application/x-www-form-urlencoded"},
            data={"jData": json.dumps({"am": am, "on": order_no})})
        data, err = safe_json(r)
        if err:
            return {"success": False, "error": err}
        return data
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

class TradesRequest(BaseModel):
    session_id: str
    account: bool = True

class TradeEnterRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    strike: float
    side: str
    lots: int = 1
    tp_pct: float = 3.0
    sl_pct: float = 3.5
    max_slippage_pct: float = 2.0

class TradeExitRequest(BaseModel):
    session_id: str
    trade_id: str = ""     # empty means every open trade

@app.post("/live/state")
async def live_state(req: TradesRequest):
    """Everything the page shows about live trading, straight from Kotak: tracked
    trades, positions with P&L, and the order book."""
    get_session(req.session_id)
    trade_manager.ensure_running()
    out = trade_manager.trades_view(req.session_id)
    out["account"] = await trade_manager.account(req.session_id) if req.account else None
    out["risk"] = risk_engine.state()
    return out

@app.post("/live/enter")
async def live_enter(req: TradeEnterRequest):
    """Manual BUY from the option chain, resolved and priced in one request."""
    if req.lots < 1:
        return {"success": False, "stage": "order", "error": "lots must be at least 1"}
    leg = await resolve_strike(ResolveStrikeRequest(
        session_id=req.session_id, instrument=req.instrument, strike=req.strike, side=req.side))
    if not leg.get("ok"):
        return {"success": False, "stage": "resolve", "error": leg.get("error")}
    lot = int(leg.get("lot_size") or 0)
    if lot <= 0:
        return {"success": False, "stage": "resolve", "error": "Kotak's contract list has no lot size for this strike"}
    res = await trade_manager.enter(
        req.session_id, symbol=leg["p_trd_symbol"], segment=leg["exchange_segment"],
        token=leg["p_symbol"], side=leg["side"], qty=req.lots * lot, lot_size=lot,
        price=_entry_limit(leg["ltp"], req.max_slippage_pct), tp_pct=req.tp_pct, sl_pct=req.sl_pct)
    return {"stage": "order", **res}

@app.post("/live/exit")
async def live_exit(req: TradeExitRequest):
    get_session(req.session_id)
    ids = await trade_manager.request_exit(req.trade_id or None)
    return {"success": bool(ids), "closing": ids}

def _entry_limit(ltp: float, slippage_pct: float) -> float:
    return max(0.05, _round_to_tick(ltp * (1 + max(0.0, slippage_pct) / 100.0)))

class OptionFullLeg(BaseModel):
    p_symbol: str
    exchange: str = "nse_fo"

class OptionFullRequest(BaseModel):
    session_id: str
    legs: list[OptionFullLeg]

@app.post("/quotes/option_full")
async def option_full(req: OptionFullRequest):
    """Return LTP/OI/volume for option legs. Fixes UI 404 and gives the
    technical panel OI/volume inputs. Uses Kotak script-details endpoint.
    """
    sess = get_session(req.session_id)
    out = []
    async with http_client(timeout=12) as c:
        for leg in req.legs[:20]:
            item, err = await _get_quote_item(c, sess, leg.p_symbol, leg.exchange)
            if not item:
                out.append({"ok": False, "p_symbol": leg.p_symbol, "exchange": leg.exchange, "error": err})
                continue
            def pick(*keys):
                ci = {str(k).lower(): k for k in item.keys()}
                for k in keys:
                    rk = ci.get(k.lower())
                    if rk is not None and item.get(rk) not in (None, ""):
                        return item.get(rk)
                return None
            def num(v):
                try:
                    return float(str(v).replace(",", ""))
                except Exception:
                    return 0.0
            out.append({
                "ok": True,
                "p_symbol": leg.p_symbol,
                "exchange": leg.exchange,
                "ltp": num(pick("ltp", "last_price", "lastPrice")),
                "oi": num(pick("oi", "openInterest", "open_interest")),
                "vol": num(pick("volume", "vol", "v", "tradeVolume")),
                "bid": num(pick("bid", "bp", "bestBid")),
                "ask": num(pick("ask", "sp", "bestAsk")),
                "raw": item,
            })
    return {"success": True, "legs": out}

class AffordableChainRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    side: str = "CE"                 # CE / PE
    n_strikes: int = 60              # deep scan to find affordable low-premium OTM contracts
    max_deploy_pct: float = 95.0     # percent of available wallet allowed for premium debit
    min_option_ltp: float = 0.05
    spot: float = 0.0

def _ist_now():
    return datetime.now(ZoneInfo("Asia/Kolkata"))

def _entry_window_status(bypass: bool = False) -> dict:
    if bypass:
        return {"allowed": True, "reason": "bypassed"}
    now = _ist_now()
    mins = now.hour * 60 + now.minute
    if now.weekday() >= 5:
        return {"allowed": False, "reason": "weekend - market closed", "ist": now.isoformat()}
    if mins < 9 * 60 + 40:
        # Was 09:30 — added a post-open settle-in buffer. The first ~25 minutes
        # after open (09:15) tend to have the widest spreads and choppiest price
        # action of the day; a real observed session showed 3 same-strike losses
        # in 8 minutes, each closing in under 90 seconds — an opening-chop
        # whipsaw pattern, not genuine directional moves being correctly called.
        return {"allowed": False, "reason": "no entry before 09:40 IST (post-open settle-in buffer)", "ist": now.isoformat()}
    if mins >= 15 * 60 + 15:
        return {"allowed": False, "reason": "no entry after 15:15 IST", "ist": now.isoformat()}
    return {"allowed": True, "reason": "entry window ok", "ist": now.isoformat()}

def _expiry_is_today(expiry) -> bool:
    if not expiry:
        return False
    s = str(expiry).strip().upper()
    today = _ist_now().date()
    formats = ["%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d%b%Y", "%d-%b-%Y"]
    for fmt in formats:
        try:
            return datetime.strptime(s, fmt).date() == today
        except Exception:
            pass
    return today.strftime("%d%b%Y").upper() in s

async def _refresh_wallet_for_session(session_id: str) -> float:
    try:
        w = await limits(SessionRequest(session_id=session_id))
        for k in ("avlMrgn", "avlCash"):
            if w.get(k) not in (None, ""):
                return float(w.get(k))
    except Exception as e:
        logger.warning(f"wallet refresh failed: {e}")
    return float(risk_engine.state().get("wallet") or 0)

def _leg_sort_key(row: dict, side: str, atm: float) -> tuple:
    strike = float(row.get("strike") or 0)
    # For CE, prefer ATM then OTM above spot; for PE, prefer ATM then OTM below spot.
    if side == "CE":
        wrong_side_penalty = 100000 if strike < atm else 0
    else:
        wrong_side_penalty = 100000 if strike > atm else 0
    return (wrong_side_penalty + abs(strike - atm), strike)

async def _select_affordable_option(
    session_id: str,
    instrument: str,
    side: str,
    *,
    n_strikes: int = 60,
    max_deploy_pct: float = 95.0,
    min_option_ltp: float = 0.05,
    spot: float = 0.0,
) -> dict:
    """Wallet-aware option selector. It does NOT blindly pick ATM.

    Selection rule:
    1. Resolve a deep option chain.
    2. Quote only the requested side.
    3. Filter contracts where one lot premium debit fits inside wallet budget.
    4. Pick the nearest-to-ATM affordable OTM/ATM contract, not the cheapest lottery contract.
    """
    instrument = instrument.upper()
    side = side.upper()
    if side not in ("CE", "PE"):
        return {"success": False, "error": "side must be CE or PE"}
    sess = get_session(session_id)
    inst = INSTRUMENT_TOKENS.get(instrument)
    if not inst:
        return {"success": False, "error": f"Unknown instrument: {instrument}"}
    wallet = await _refresh_wallet_for_session(session_id)
    if wallet <= 0:
        return {"success": False, "error": "wallet is zero; refresh wallet/login again", "wallet": wallet}
    if spot <= 0:
        spot_ltp, err = await _ltp_via_script_details(kotak_client(), sess, inst["neo_symbol"], inst["exchange_segment"])
        if not spot_ltp or spot_ltp <= 0:
            return {"success": False, "stage": "spot_fetch", "error": err or "spot is 0", "wallet": wallet}
        spot = spot_ltp
    try:
        chain_meta = await scrip_master.find_atm_chain(sess, instrument, spot, n=max(4, min(90, n_strikes)))
    except Exception as e:
        return {"success": False, "stage": "scrip_master", "error": str(e), "spot": spot, "wallet": wallet}
    expiry = chain_meta.get("expiry")
    fo_seg = _fo_segment(instrument)
    atm = float(chain_meta.get("atm") or 0)
    side_key = side.lower()
    budget = wallet * (_clamp(max_deploy_pct, 1, 100) / 100.0)
    raw_rows = sorted(chain_meta.get("strikes") or [], key=lambda r: _leg_sort_key(r, side, atm))
    candidates = []
    ltps = await _option_ltps(sess, [
        (fo_seg, row[side_key]["p_symbol"]) for row in raw_rows
        if row.get(side_key) and row[side_key].get("p_symbol")])
    for row in raw_rows:
        leg = row.get(side_key)
        if not leg or not leg.get("p_symbol"):
            continue
        ltp = ltps.get(leg["p_symbol"], 0.0)
        lot_size = int(leg.get("lot_size") or (20 if instrument == "SENSEX" else 65))
        # NIFTY fallback corrected from stale 75 -> 65 (confirmed current real
        # lot size from actual Kotak position data). This only applies if the
        # scrip master's own iLotSize field is somehow missing — the dynamic
        # value from leg.get("lot_size") is preferred and used whenever available.
        ltp = float(ltp or 0)
        per_lot_cost = round(ltp * lot_size, 2) if ltp > 0 else 0.0
        affordable = bool(ltp >= min_option_ltp and per_lot_cost > 0 and per_lot_cost <= budget)
        candidates.append({
            "strike": float(row.get("strike")),
            "atm": float(row.get("strike")) == atm,
            "side": side,
            "p_symbol": leg.get("p_symbol"),
            "p_trd_symbol": leg.get("p_trd_symbol"),
            "lot_size": lot_size,
            "ltp": ltp,
            "per_lot_cost": per_lot_cost,
            "affordable": affordable,
            "distance_from_atm": abs(float(row.get("strike") or 0) - atm),
            "error": None if ltp > 0 else "no price from Kotak",
        })
    affordable = [c for c in candidates if c["affordable"]]
    if not affordable:
        cheapest = min([c for c in candidates if c["per_lot_cost"] > 0], key=lambda x: x["per_lot_cost"], default=None)
        return {
            "success": False,
            "error": "no affordable option found in scanned chain",
            "instrument": instrument, "side": side, "wallet": wallet, "budget": round(budget, 2),
            "spot": spot, "atm": atm, "expiry": expiry, "fo_segment": fo_seg,
            "cheapest_seen": cheapest,
            "candidates": candidates[:30],
        }
    # Selector: prefer strikes CLOSEST TO ATM among affordable ones (better delta/
    # sensitivity to actual index moves — a far-OTM cheap contract barely moves on
    # small moves), falling back further OTM only when nearer strikes aren't
    # affordable within budget. Previously this sorted cheapest-first, which always
    # picked deep-OTM "lottery ticket" strikes regardless of budget headroom.
    affordable.sort(key=lambda c: (c["distance_from_atm"], c["ltp"]))

    # Minimum capital utilization filter: on very cheap premiums, the exchange's
    # per-order freeze-quantity cap (not your wallet) becomes the binding limit —
    # e.g. a ₹0.10 NIFTY option caps out around ₹180 deployed even with a ₹5,000
    # budget, since 24 lots (the freeze-qty ceiling) × ₹7.50/lot ≈ ₹180. A full
    # take-profit hit on that stranded ₹180 is a few rupees — nowhere near enough
    # to cover Kotak's ₹10-20/order round-trip brokerage plus STT/exchange/GST.
    # Skip candidates where the freeze cap would strand most of the budget unused,
    # and prefer the nearest-to-ATM strike that can actually deploy a meaningful
    # share of it.
    MIN_CAPITAL_UTILIZATION_PCT = 40.0
    max_order_qty = FREEZE_QTY_FALLBACK.get(instrument.upper(), 1800)

    def _size_candidate(cand: dict) -> dict:
        lots = int(budget // cand["per_lot_cost"]) if cand["per_lot_cost"] > 0 else 0
        lots = max(1, lots)
        max_lots = max(1, max_order_qty // cand["lot_size"]) if cand["lot_size"] > 0 else lots
        freeze_capped = lots > max_lots
        if freeze_capped:
            cand["lots_before_freeze_cap"] = lots
            lots = max_lots
        cand["lots"] = lots
        cand["qty"] = lots * cand["lot_size"]
        cand["estimated_cost"] = round(cand["qty"] * cand["ltp"], 2)
        cand["capital_utilization_pct"] = round((cand["estimated_cost"] / budget) * 100, 1) if budget > 0 else 0
        cand["freeze_capped"] = freeze_capped
        return cand

    selected = None
    for cand in affordable:
        sized = _size_candidate(cand)
        if not sized["freeze_capped"] or sized["capital_utilization_pct"] >= MIN_CAPITAL_UTILIZATION_PCT:
            selected = sized
            break
    if selected is None:
        # Every affordable strike is freeze-capped below the utilization floor —
        # still trade the least-bad one (closest to ATM) rather than refuse
        # outright, but flag it clearly so this is visible, not silent.
        selected = _size_candidate(affordable[0])
        selected["capital_utilization_warning"] = (
            f"Every affordable strike hit the exchange freeze-quantity cap below "
            f"{MIN_CAPITAL_UTILIZATION_PCT}% capital utilization — only "
            f"₹{selected['estimated_cost']} of your ₹{round(budget,2)} budget could be "
            f"deployed. Expected profit at a typical TP% may not cover round-trip "
            f"brokerage + statutory charges."
        )
    return {
        "success": True,
        "instrument": instrument, "side": side, "wallet": wallet, "budget": round(budget, 2),
        "spot": spot, "atm": atm, "expiry": expiry, "fo_segment": fo_seg,
        "selected": selected,
        "candidates": candidates[:30],
        "selection_rule": "minimum affordable tradable premium within wallet budget",
    }

@app.post("/chain/affordable")
async def chain_affordable(req: AffordableChainRequest):
    return await _select_affordable_option(
        req.session_id, req.instrument, req.side,
        n_strikes=req.n_strikes, max_deploy_pct=req.max_deploy_pct,
        min_option_ltp=req.min_option_ltp, spot=req.spot,
    )

class TradeExecuteRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    min_confidence: int = 60
    dry_run: bool = False             # production live by default; UI has explicit dry-run toggle
    bypass_time_check: bool = False
    allow_expiry_day: bool = False
    max_deploy_pct: float = 95.0
    n_strikes: int = 60
    min_option_ltp: float = 0.05
    order_type: str = "L"             # L recommended; MKT only if allow_market_order true
    allow_market_order: bool = False
    max_slippage_pct: float = 2.0      # buy limit = ltp * (1 + this%)
    product: str = "NRML"
    tp_pct: float = 3.0                # both applied to the actual fill price
    sl_pct: float = 3.5

async def _execute_trade_plan(req: TradeExecuteRequest) -> dict:
    if not req.dry_run and trade_manager.active():
        return {"success": False, "stage": "open_position", "error": "a position is already open or pending"}
    window = _entry_window_status(req.bypass_time_check)
    if not window["allowed"]:
        return {"success": False, "stage": "time_window", "error": window["reason"], "window": window}
    sig = await advanced_signal(AdvancedSignalRequest(
        session_id=req.session_id, instrument=req.instrument, min_confidence=req.min_confidence,
    ))
    if not sig.get("success"):
        return {"success": False, "stage": "signal", "error": sig.get("error"), "signal": sig}
    # The chart strategy is the only thing that can open an automatic trade.
    side = {"BUY_CE": "CE", "BUY_PE": "PE"}.get(sig.get("action"))
    if side is None:
        reason = (sig.get("chart") or {}).get("reason") or sig.get("action")
        if sig.get("action") == "BLOCKED_BY_RISK":
            reason = (sig.get("risk") or {}).get("reason")
        return {"success": False, "stage": "signal", "error": f"no trade: {reason}", "signal": sig}
    chain = await _select_affordable_option(
        req.session_id, req.instrument, side, n_strikes=req.n_strikes,
        max_deploy_pct=req.max_deploy_pct, min_option_ltp=req.min_option_ltp,
    )
    if not chain.get("success"):
        return {"success": False, "stage": "affordable_chain", "error": chain.get("error"), "signal": sig, "chain": chain}
    # Expiry-day guard removed by request — trading is no longer blocked on the
    # instrument's own expiry day. Note: expiry-day options see much faster time
    # decay and sharper price swings (especially as the session nears close),
    # since that's the day open interest is heaviest and gamma is highest near ATM.
    sel = chain["selected"]
    if sel["lots"] > AUTO_MAX_LOTS:
        sel["lots"] = AUTO_MAX_LOTS
        sel["qty"] = AUTO_MAX_LOTS * int(sel["lot_size"])
        sel["estimated_cost"] = round(sel["qty"] * sel["ltp"], 2)
        sel["capital_utilization_pct"] = round(sel["estimated_cost"] / chain["budget"] * 100, 1)
    required = float(sel.get("estimated_cost") or 0)
    risk_ok, risk_reason = risk_engine.can_trade(required)
    if not risk_ok:
        return {"success": False, "stage": "risk", "error": risk_reason, "signal": sig, "chain": chain, "risk": risk_engine.state()}
    if req.order_type.upper() == "MKT" and not req.allow_market_order:
        return {"success": False, "stage": "order_guard", "error": "MKT blocked unless allow_market_order=true"}
    buy_price = _entry_limit(sel["ltp"], req.max_slippage_pct)
    # Stop and target come from the chart (index points turned into premium), in
    # place of the page's sliders, so live exits match what was tested.
    chart = sig.get("chart") or {}
    if chart.get("stop_points") and side == sig.get("option_side"):
        exits = strategy.premium_exits(
            float(chart["features"]["price"]), float(sel["strike"]), float(sel["ltp"]), side,
            _minutes_to_expiry(chain.get("expiry")), chart["stop_points"], chart["target_points"])
        req.tp_pct, req.sl_pct = exits["tp_pct"], exits["sl_pct"]
    order_payload = {
        "session_id": req.session_id,
        "trading_symbol": sel["p_trd_symbol"],
        "transaction_type": "B",
        "quantity": str(sel["qty"]),
        "order_type": req.order_type.upper(),
        "price": f"{buy_price:.2f}" if req.order_type.upper() == "L" else "0",
        "product": req.product,
        "exchange_segment": chain["fo_segment"],
        "lot_size": int(sel.get("lot_size") or 0),
    }
    plan = {
        "signal": sig, "chain": chain, "selected": sel, "order_payload": order_payload,
        "guards": {"time_window": window, "risk": {"allowed": risk_ok, "reason": risk_reason}},
        "dry_run": req.dry_run, "tp_pct": req.tp_pct, "sl_pct": req.sl_pct,
    }
    if req.dry_run:
        return {"success": True, "stage": "dry_run", "message": "trade plan ready; no order placed", **plan}
    res = await trade_manager.enter(
        req.session_id, symbol=sel["p_trd_symbol"], segment=chain["fo_segment"],
        token=sel["p_symbol"], side=side, qty=int(sel["qty"]), lot_size=int(sel["lot_size"]),
        price=buy_price, tp_pct=req.tp_pct, sl_pct=req.sl_pct, product=req.product, auto=True)
    return {"success": res["success"], "stage": "live_order", "error": res.get("error"),
            "trade": res.get("trade"), **plan}

@app.post("/trade/execute")
async def trade_execute(req: TradeExecuteRequest):
    return await _execute_trade_plan(req)

class TestPlaceRequest(BaseModel):
    session_id: str
    instrument: str = "NIFTY"
    # 0 means "calculate automatically". The previous 0.05 default
    # unintentionally capped every test order at five paise.
    price: float = 0.0
    qty_lots: int = 1
    side: str = "AUTO"
    max_deploy_pct: float = 95.0
    n_strikes: int = 60

@app.post("/orders/test_place")
async def test_place(req: TestPlaceRequest):
    """Connectivity test: choose wallet-affordable strike, place a low-limit BUY,
    then cancel immediately. This no longer blindly selects ATM CE.
    """
    side = req.side.upper().strip()
    if side == "AUTO":
        # For a test order we do not need a directional signal; use CE as broker-connectivity test.
        side = "CE"
    chain = await _select_affordable_option(
        req.session_id, req.instrument, side, n_strikes=req.n_strikes,
        max_deploy_pct=req.max_deploy_pct, min_option_ltp=0.05,
    )
    if not chain.get("success"):
        return {"success": False, "stage": "affordable_chain", "error": chain.get("error"), "chain": chain}
    sess = get_session(req.session_id)
    sel = chain["selected"]
    # This is a REAL broker order, not a simulation. The limit sits 20% below
    # LTP so it is very unlikely to fill before the cancel lands.
    try:
        ltp = float(sel["ltp"])
        lot_size = int(sel["lot_size"])
        lots = int(req.qty_lots)
    except (TypeError, ValueError, KeyError) as exc:
        return {"success": False, "stage": "order_validation",
                "error": f"Invalid selected contract data: {exc}", "selected": sel}

    if not math.isfinite(ltp) or ltp <= 0:
        return {"success": False, "stage": "order_validation",
                "error": f"Invalid option LTP: {ltp}", "selected": sel}
    if lot_size <= 0 or lots <= 0:
        return {"success": False, "stage": "order_validation",
                "error": "Lot size and qty_lots must both be positive", "selected": sel}
    if lots > 1:
        logger.warning("Test order requested for %s lots; test with one lot first", lots)

    tick_size = 0.05
    safe_limit = max(tick_size, _round_to_tick(ltp * 0.80))
    # A user-supplied price is an optional upper cap. Ignore 0/0.05 because
    # older frontends may still send the old default value of ₹0.05.
    if req.price is not None and float(req.price) > tick_size:
        requested_cap = math.floor(float(req.price) / tick_size + 1e-9) * tick_size
        safe_limit = min(safe_limit, requested_cap)
    safe_limit = round(safe_limit, 2)
    qty = lots * lot_size
    place_url = f"{sess['base_url']}/quick/order/rule/ms/place"
    jData = {
        "am": "NO", "dq": "0", "es": chain["fo_segment"], "mp": "0",
        "pc": "NRML", "pf": "N", "pr": f"{safe_limit:.2f}", "pt": "L",
        "qt": str(qty), "rt": "DAY", "tp": "0", "ts": sel["p_trd_symbol"], "tt": "B",
    }
    place_diag = {"url": place_url, "jData": jData, "selected": sel,
                  "limit_price_reason": "20% below selected option LTP; optional user cap applied",
                  "tick_size_assumption": tick_size,
                  "chain_summary": {k: chain.get(k) for k in ("wallet", "budget", "spot", "atm", "expiry")}}
    if not rl.check_order():
        return {"success": False, "stage": "rate_limit",
                "error": f"Order rate limit exceeded: {rl.status()['order_api']}",
                "place": place_diag}
    logger.info("TEST order attempt: symbol=%s qty=%s limit=%s ltp=%s",
                sel.get("p_trd_symbol"), qty, safe_limit, ltp)
    async with http_client(timeout=20) as c:
        try:
            r = await c.post(place_url, headers={"accept": "application/json", "Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY, "Content-Type": "application/x-www-form-urlencoded"}, data={"jData": json.dumps(jData)})
        except httpx.HTTPError as e:
            return {"success": False, "stage": "place_http", "error": f"{type(e).__name__}: {e}", "place": place_diag}
    body, parse_err = safe_json(r)
    place_diag.update({"http_status": r.status_code, "body_snippet": (r.text or "")[:600], "body": body, "parse_error": parse_err})
    order_no = body.get("nOrdNo") if isinstance(body, dict) else None
    cancel_diag = {}
    if order_no:
        async with http_client(timeout=15) as c:
            try:
                cr = await c.post(f"{sess['base_url']}/quick/order/cancel", headers={"accept": "application/json", "Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY, "Content-Type": "application/x-www-form-urlencoded"}, data={"jData": json.dumps({"am": "NO", "on": str(order_no)})})
                cb, cerr = safe_json(cr)
                cancel_diag = {"http_status": cr.status_code, "body": cb, "parse_error": cerr}
            except httpx.HTTPError as e:
                cancel_diag = {"transport_error": f"{type(e).__name__}: {e}"}
    if not order_no:
        logger.warning(f"test_place rejected: price={safe_limit} http={r.status_code} body={(r.text or '')[:600]}")
    protected = None
    if order_no:
        # The test order can fill before the cancel lands. If it did, or that
        # can't be confirmed, track it so any filled quantity gets a stop loss.
        try:
            book = await trade_manager.order_book(req.session_id)
        except Exception:
            book = None
        row = next((o for o in book or [] if o["order_no"] == str(order_no)), None)
        if row is None or row["filled"] or row["state"] == "working":
            protected = trade_manager.adopt_filled(
                req.session_id, symbol=sel["p_trd_symbol"], segment=chain["fo_segment"],
                token=sel["p_symbol"], side=side, lot_size=lot_size, tp_pct=3.0, sl_pct=3.5,
                order={"order_no": str(order_no), "qty": qty, "price": safe_limit})
    rejected_reason = body.get("emsg") or body.get("message") if isinstance(body, dict) else None
    cancel_body = cancel_diag.get("body") if isinstance(cancel_diag, dict) else None
    cancel_confirmed = isinstance(cancel_body, dict) and cancel_body.get("stat") == "Ok"
    if order_no and cancel_confirmed:
        verdict = "accepted_and_cancel_confirmed"
    elif order_no:
        verdict = "accepted_but_cancel_not_confirmed_check_orders"
    else:
        verdict = "rejected"
    return {
        "success": bool(order_no),
        "verdict": verdict,
        "rejected_reason": rejected_reason,
        "place": place_diag,
        "cancel": cancel_diag,
        "tracked_trade": protected,
        "warning": "A test order is a real order and may execute before cancellation. Verify the Kotak order book immediately.",
        "note": "Test order uses affordable strike selection, not fixed ATM CE. Inspect place.body/emsg and place.body_snippet for broker rejection details.",
    }

class ResolveStrikeRequest(BaseModel):
    session_id: str
    instrument: str
    strike:     float
    side:       str

@app.post("/chain/resolve_strike")
async def resolve_strike(req: ResolveStrikeRequest):
    sess = get_session(req.session_id)
    inst = INSTRUMENT_TOKENS.get(req.instrument.upper())
    if not inst:
        raise HTTPException(status_code=400, detail=f"Unknown instrument: {req.instrument}")
    side = req.side.upper()
    if side not in ("CE", "PE"):
        raise HTTPException(status_code=400, detail="side must be CE or PE")
    spot, err = await _ltp_via_script_details(kotak_client(), sess, inst["neo_symbol"], inst["exchange_segment"])
    if not spot or spot <= 0:
        return {"ok": False, "error": f"spot fetch failed: {err}"}
    step = 100 if req.instrument.upper() in ("BANKNIFTY", "SENSEX") else 50
    n = max(6, int(abs(req.strike - spot) / step) + 2)
    try:
        chain_meta = await scrip_master.find_atm_chain(sess, req.instrument, spot, n=n)
    except Exception as e:
        return {"ok": False, "error": f"scrip master: {e}"}
    row = next((r for r in chain_meta["strikes"] if r["strike"] == req.strike), None)
    if not row:
        return {"ok": False, "error": f"strike {req.strike} not in chain"}
    leg = row.get("ce") if side == "CE" else row.get("pe")
    if not leg:
        return {"ok": False, "error": f"no {side} leg for strike {req.strike}"}
    fo_seg = _fo_segment(req.instrument)
    ltp, err = await _ltp_via_script_details(kotak_client(), sess, leg["p_symbol"], fo_seg)
    if ltp is None or ltp <= 0:
        return {"ok": False, "error": f"option ltp: {err or 'no data'}"}
    return {
        "ok":            True,
        "p_trd_symbol":  leg["p_trd_symbol"],
        "p_symbol":      leg["p_symbol"],
        "lot_size":      leg["lot_size"],
        "ltp":           ltp,
        "expiry":        chain_meta.get("expiry"),
        "spot":          spot,
        "strike":        req.strike,
        "side":          side,
        "exchange_segment": fo_seg,
    }

@app.post("/trades")
async def trades(req: SessionRequest):
    sess = get_session(req.session_id)
    async with http_client(timeout=15) as c:
        try:
            r = await c.get(f"{sess['base_url']}/quick/user/trades",
                headers={"Auth": sess["session_token"], "Sid": sess["session_sid"], "neo-fin-key": NEO_FIN_KEY})
            data, err = safe_json(r)
            if err:
                return {"success": False, "error": err}
            return data
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

# =============================================================================
# ANALYZER — fully-parameterized backtest engine for the interactive tuner UI.
# Every constant that's normally hardcoded in _technical_from_market(),
# _market_regime_score(), and the composite formula is exposed here as a
# request field with the SAME default as the live values, so "run with
# defaults" reproduces the live bot's behavior, and moving any slider changes
# exactly one thing at a time. This is intentionally kept separate from the
# live trading functions above — it never touches sessions, orders, or risk
# state; it only fetches public Yahoo data and runs a synthetic Black-Scholes
# backtest, identical in spirit to backtest.py but reachable from the UI.
# =============================================================================

def _analyzer_macd(values: list[float], fast: int, slow: int, signal_period: int) -> dict:
    if len(values) < slow:
        return {"macd": None, "signal": None, "histogram": None}
    macd_line = (_ema(values, fast) or 0) - (_ema(values, slow) or 0)
    macd_series = []
    for i in range(slow, len(values) + 1):
        sub = values[:i]
        macd_series.append((_ema(sub, fast) or 0) - (_ema(sub, slow) or 0))
    signal = _ema(macd_series, signal_period) if macd_series else None
    hist = macd_line - signal if signal is not None else None
    return {"macd": macd_line, "signal": signal, "histogram": hist}


class AnalyzerParams(BaseModel):
    # --- data window ---
    instrument: str = "NIFTY"
    days_back: int = 60
    interval: str = "15m"

    # --- EMA ---
    ema_fast_period: int = 20
    ema_slow_period: int = 50
    ema_price_above_score: float = 0.18
    ema_cross_score: float = 0.16

    # --- RSI ---
    rsi_period: int = 14
    rsi_bull_low: float = 55
    rsi_bull_high: float = 70
    rsi_bull_score: float = 0.16
    rsi_bear_low: float = 30
    rsi_bear_high: float = 45
    rsi_bear_score: float = 0.16
    rsi_overbought: float = 78
    rsi_overbought_score: float = 0.10
    rsi_oversold: float = 22
    rsi_oversold_score: float = 0.10

    # --- MACD ---
    macd_fast: int = 12
    macd_slow: int = 26
    macd_signal: int = 9
    macd_score: float = 0.14

    # --- VWAP proxy ---
    vwap_score: float = 0.10

    # --- breakout / momentum (require min_ticks before trusting these) ---
    min_ticks_for_noisy_signals: int = 20
    breakout_range_pct: float = 0.06   # fraction of day range counted as "near extreme"
    breakout_score: float = 0.14
    momentum_threshold_pct: float = 0.20
    momentum_score: float = 0.10

    # --- pivot support/resistance ---
    pivot_tolerance_range_pct: float = 0.10
    pivot_tolerance_price_pct: float = 0.0015
    pivot_reject_score: float = 0.12
    pivot_breakout_score: float = 0.12

    # --- market regime (VIX / index-move) ---
    vix_high_threshold: float = 22
    vix_high_score: float = -0.25
    change_threshold_pct: float = 0.35
    change_score: float = 0.10

    # --- composite weights (no-news path; news isn't backtestable historically) ---
    technical_weight: float = 0.85
    regime_weight: float = 0.15

    # --- decision thresholds ---
    min_confidence: int = 60
    composite_threshold: float = 0.22

    # --- trade management ---
    sl_pct: float = 3.5
    tp_pct: float = 3.0
    entry_open_min: int = 9 * 60 + 40
    entry_close_min: int = 15 * 60 + 15
    cooldown_min: int = 3

    # --- multi-factor confirmation (optional, off by default) ---
    use_multifactor: bool = False
    vote_threshold: float = 0.15


def _analyzer_technical(p: AnalyzerParams, ltp, open_, high, low, change, momentum_5m, prices, pivots):
    ema_fast = _ema(prices, p.ema_fast_period) if prices else None
    ema_slow = _ema(prices, p.ema_slow_period) if prices else None
    have_enough_data = len(prices) >= p.min_ticks_for_noisy_signals
    rsi = _rsi(prices, p.rsi_period) if (prices and have_enough_data) else None
    macd = _analyzer_macd(prices, p.macd_fast, p.macd_slow, p.macd_signal) if prices else {"histogram": None}
    day_range = max(high - low, 0.01)
    vwap_proxy = (high + low + ltp) / 3 if ltp else 0

    core = 0.0
    if ltp and ema_fast:
        core += p.ema_price_above_score if ltp > ema_fast else -p.ema_price_above_score
    if ema_fast and ema_slow:
        core += p.ema_cross_score if ema_fast > ema_slow else -p.ema_cross_score
    if rsi is not None:
        if p.rsi_bull_low <= rsi <= p.rsi_bull_high:
            core += p.rsi_bull_score
        elif p.rsi_bear_low <= rsi <= p.rsi_bear_high:
            core -= p.rsi_bear_score
        elif rsi > p.rsi_overbought:
            core -= p.rsi_overbought_score
        elif rsi < p.rsi_oversold:
            core += p.rsi_oversold_score
    if macd.get("histogram") is not None:
        core += p.macd_score if macd["histogram"] > 0 else -p.macd_score
    if ltp > vwap_proxy:
        core += p.vwap_score
    elif ltp:
        core -= p.vwap_score
    if have_enough_data:
        if ltp >= high - day_range * p.breakout_range_pct and change > 0:
            core += p.breakout_score
        if ltp <= low + day_range * p.breakout_range_pct and change < 0:
            core -= p.breakout_score
        if momentum_5m > p.momentum_threshold_pct:
            core += p.momentum_score
        elif momentum_5m < -p.momentum_threshold_pct:
            core -= p.momentum_score

    pivot_score = 0.0
    if pivots and ltp:
        levels = sorted([pivots["s3"], pivots["s2"], pivots["s1"], pivots["pivot"],
                          pivots["r1"], pivots["r2"], pivots["r3"]])
        res_above = min([lv for lv in levels if lv > ltp], default=None)
        sup_below = max([lv for lv in levels if lv < ltp], default=None)
        tolerance = max(day_range * p.pivot_tolerance_range_pct, ltp * p.pivot_tolerance_price_pct) if ltp else 0
        near_res = res_above is not None and (res_above - ltp) <= tolerance
        near_sup = sup_below is not None and (ltp - sup_below) <= tolerance
        broke_res = res_above is not None and ltp > res_above + tolerance * 0.3
        broke_sup = sup_below is not None and ltp < sup_below - tolerance * 0.3
        if near_res and not broke_res:
            pivot_score -= p.pivot_reject_score
        if near_sup and not broke_sup:
            pivot_score += p.pivot_reject_score
        if have_enough_data:
            if broke_res and momentum_5m > 0:
                pivot_score += p.pivot_breakout_score
            if broke_sup and momentum_5m < 0:
                pivot_score -= p.pivot_breakout_score

    score = _clamp(core + pivot_score, -1.0, 1.0)
    data_quality = min(100, 25 + len(prices) * 3)
    confidence = int(_clamp(abs(score) * 100 * 0.75 + data_quality * 0.25, 0, 100))
    return {"technical_score": score, "confidence": confidence, "core_score": core, "pivot_score": pivot_score}


def _analyzer_regime(p: AnalyzerParams, vix, change):
    score = 0.0
    if vix >= p.vix_high_threshold:
        score += p.vix_high_score
    if abs(change) >= p.change_threshold_pct:
        score += p.change_score if change > 0 else -p.change_score
    return _clamp(score, -1, 1)


def _analyzer_composite(p: AnalyzerParams, technical, regime_score):
    composite = technical["technical_score"] * p.technical_weight + regime_score * p.regime_weight
    confidence = int(_clamp(
        technical["confidence"] * p.technical_weight + abs(regime_score) * 100 * p.regime_weight + 10,
        0, 100
    ))
    composite = _clamp(composite, -1.0, 1.0)
    if confidence < p.min_confidence or abs(composite) < p.composite_threshold:
        action = "WAIT"
    elif composite > 0:
        action = "BUY_CE"
    else:
        action = "BUY_PE"

    if p.use_multifactor and action != "WAIT":
        composite_sign = 1 if composite > 0 else -1
        votes = []
        if abs(technical.get("core_score", 0)) >= p.vote_threshold:
            votes.append(1 if technical["core_score"] > 0 else -1)
        if abs(technical.get("pivot_score", 0)) >= 0.01:
            votes.append(1 if technical["pivot_score"] > 0 else -1)
        if abs(regime_score) >= 0.01:
            votes.append(1 if regime_score > 0 else -1)
        agreeing = sum(1 for v in votes if v == composite_sign)
        if len(votes) < 2 or agreeing < 2:
            action = "WAIT"
    return action, composite, confidence


def _analyzer_bs_price(S, K, T, sigma, r, opt_type):
    if T <= 0 or sigma <= 0:
        return max(0.0, S - K if opt_type == "CE" else K - S)
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    def N(x):
        return 0.5 * (1 + math.erf(x / math.sqrt(2)))
    if opt_type == "CE":
        return max(0.0, S * N(d1) - K * math.exp(-r * T) * N(d2))
    return max(0.0, K * math.exp(-r * T) * N(-d2) - S * N(-d1))


@app.post("/analyzer/backtest")
async def analyzer_backtest(p: AnalyzerParams):
    """Runs the fully-parameterized backtest against real Yahoo Finance data,
    for the interactive tuner UI. Read-only, no session/order/risk interaction —
    safe to call repeatedly while experimenting with parameters."""
    interval_minutes = {"5m": 5, "15m": 15, "30m": 30, "60m": 60, "1h": 60}.get(p.interval, 15)
    bar_years = interval_minutes / (60 * 24 * 365)
    cooldown_bars = max(1, math.ceil(p.cooldown_min / interval_minutes))

    async with http_client(timeout=20) as c:
        bars, err = await _yahoo_intraday_bars(c, p.instrument, p.days_back, p.interval)
        if err:
            return {"success": False, "error": f"index fetch: {err}"}
        daily_bars, derr = await _yahoo_intraday_bars(c, p.instrument, p.days_back + 5, "1d")
        vix_daily, verr = await _yahoo_intraday_bars(c, "VIX", p.days_back + 5, "1d")
    if not bars:
        return {"success": False, "error": "no bars returned"}

    vix_by_date = {}
    for b in (vix_daily or []):
        d = datetime.fromtimestamp(b["t"], _ist_now().tzinfo).date()
        vix_by_date[d] = b["close"]
    daily_by_date = {}
    for b in (daily_bars or []):
        d = datetime.fromtimestamp(b["t"], _ist_now().tzinfo).date()
        daily_by_date[d] = b
    sorted_dates = sorted(daily_by_date.keys())
    prev_day_map = {}
    for i, d in enumerate(sorted_dates):
        if i == 0:
            continue
        prev_day_map[d] = daily_by_date[sorted_dates[i - 1]]

    trades = []
    prices_by_day, day_hl = {}, {}
    cooldown_until, open_trade = 0, None

    for i, bar in enumerate(bars):
        dt = datetime.fromtimestamp(bar["t"], _ist_now().tzinfo)
        d = dt.date()
        mins = dt.hour * 60 + dt.minute
        ltp = bar["close"]
        prices_by_day.setdefault(d, []).append(ltp)
        oh = day_hl.setdefault(d, {"open": bar["open"], "high": bar["high"], "low": bar["low"]})
        oh["high"] = max(oh["high"], bar["high"]); oh["low"] = min(oh["low"], bar["low"])

        if open_trade:
            bars_elapsed = i - open_trade["entry_i"]
            remaining_dte = max(0.0001, open_trade["dte"] - bars_elapsed * bar_years)
            cur_vix = vix_by_date.get(d, open_trade["iv"] * 100) / 100
            cur_premium = _analyzer_bs_price(ltp, open_trade["strike"], remaining_dte, cur_vix, 0.06, open_trade["side"])
            hit_tp = cur_premium >= open_trade["tp_premium"]
            hit_sl = cur_premium <= open_trade["sl_premium"]
            if hit_tp or hit_sl or remaining_dte <= 0.0001:
                result = "WIN" if hit_tp and not hit_sl else "LOSS" if hit_sl else ("WIN" if cur_premium >= open_trade["entry_premium"] else "LOSS")
                pnl_pct = (cur_premium - open_trade["entry_premium"]) / open_trade["entry_premium"] * 100
                trades.append({**open_trade, "exit_premium": cur_premium, "result": result,
                               "pnl_pct": pnl_pct, "exit_time": dt.isoformat()})
                open_trade = None
                cooldown_until = i + cooldown_bars

        if open_trade or i < cooldown_until:
            continue
        if mins < p.entry_open_min or mins >= p.entry_close_min or dt.weekday() >= 5:
            continue

        prev = prev_day_map.get(d)
        pivots = _pivot_levels(prev["high"], prev["low"], prev["close"]) if prev else None
        vix = vix_by_date.get(d, 15.0)
        open_ = oh["open"]
        change = (ltp - open_) / open_ * 100 if open_ else 0
        prev_close = prices_by_day[d][-2] if len(prices_by_day[d]) >= 2 else ltp
        momentum_5m = (ltp - prev_close) / prev_close * 100 if prev_close else 0
        prices_window = prices_by_day[d][-120:]

        technical = _analyzer_technical(p, ltp, open_, oh["high"], oh["low"], change, momentum_5m, prices_window, pivots)
        regime_score = _analyzer_regime(p, vix, change)
        action, composite, confidence = _analyzer_composite(p, technical, regime_score)
        if action == "WAIT":
            continue

        side = "CE" if action == "BUY_CE" else "PE"
        strike = round(ltp / 50) * 50
        days_to_tue = (1 - dt.weekday()) % 7
        dte = max(0.5, days_to_tue) / 365
        iv = vix / 100
        entry_premium = _analyzer_bs_price(ltp, strike, dte, iv, 0.06, side)
        if entry_premium < 0.5:
            continue
        open_trade = {
            "entry_time": dt.isoformat(), "side": side, "strike": strike, "dte": dte, "iv": iv,
            "entry_index": ltp, "entry_premium": entry_premium,
            "tp_premium": entry_premium * (1 + p.tp_pct / 100),
            "sl_premium": entry_premium * (1 - p.sl_pct / 100),
            "confidence": confidence, "composite": composite, "entry_i": i,
        }

    if not trades:
        return {"success": True, "trades": 0, "message": "No trades fired with these parameters — try lowering min_confidence or composite_threshold."}
    wins = [t for t in trades if t["result"] == "WIN"]
    losses = [t for t in trades if t["result"] == "LOSS"]
    win_rate = len(wins) / len(trades) * 100
    avg_pnl = sum(t["pnl_pct"] for t in trades) / len(trades)
    ce_count = len([t for t in trades if t["side"] == "CE"])
    pe_count = len([t for t in trades if t["side"] == "PE"])
    return {
        "success": True,
        "bars_fetched": len(bars),
        "total_trades": len(trades),
        "wins": len(wins), "losses": len(losses),
        "win_probability": round(win_rate, 1),
        "avg_pnl_pct": round(avg_pnl, 3),
        "ce_trades": ce_count, "pe_trades": pe_count,
        "sample_trades": [
            {"time": t["entry_time"], "side": t["side"], "strike": t["strike"],
             "entry": round(t["entry_premium"], 2), "exit": round(t["exit_premium"], 2),
             "result": t["result"], "pnl_pct": round(t["pnl_pct"], 2)}
            for t in trades[:15]
        ],
    }
