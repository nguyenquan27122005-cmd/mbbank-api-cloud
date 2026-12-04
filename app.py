"""FastAPI MB Bank Reader + Instant Event-Driven Webhook Worker for Render Free + Aiven Free (24/7).

Key latency & efficiency optimizations:
- Adaptive fast-polling: 12s idle default, automatically accelerates to 4s during active customer
  checkouts via `POST /api/public/bank/v1/boost`, plus `POST /api/public/bank/v1/poll-now` instant check.
- Event-driven webhook dispatch: `asyncio.Event` wakes webhook worker in <5ms the instant a payment
  arrives, and sleeps until next retry when idle (eliminating ~57k idle DB queries/day).
- Persistent HTTP keep-alive pool for both MB Bank polling and webhook delivery.
- Bounded in-memory seen-tx fast-path so unchanged polls perform 0 PostgreSQL queries while still
  forwarding every new or altered transaction (conflict check) to PostgreSQL.
"""
from __future__ import annotations

import asyncio
import hmac
import logging
import os
import re
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from datetime import timedelta
from urllib.parse import urlparse

import httpx
from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from mb_client import MBAdapter, MBAdapterError, probe_mb_reachability
from store import LedgerStore, iso_utc, parse_iso_utc, utc_now

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("mbbank-api-cloud")

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
POLL_BACKOFF_STEPS = (15, 30, 60, 120, 300)
WEBHOOK_RETRY_STEPS = (3, 8, 20, 60, 180, 300)
CONNECTED_FRESHNESS_SEC = 90
SEEN_CACHE_MAX = 2000


class BoostRequest(BaseModel):
    seconds: int = Field(default=180, ge=10, le=600)


class PauseRequest(BaseModel):
    auto_resume_minutes: int = Field(default=0, ge=0, le=1440)


class LocalSetupRequest(BaseModel):
    username: str = Field(min_length=3, max_length=64)
    password: str = Field(min_length=1, max_length=128)
    account_no: str = Field(min_length=4, max_length=32)


LOCAL_SETUP_HTML = """<!doctype html>
<html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Dang nhap MB Bank API (Local)</title>
<style>
body{font-family:system-ui,Segoe UI,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;justify-content:center;align-items:center;min-height:100vh;margin:0}
.card{background:#1e293b;padding:24px;border-radius:12px;width:100%;max-width:420px;box-shadow:0 10px 30px rgba(0,0,0,.4)}
h2{margin:0 0 8px;font-size:20px}p{margin:0 0 16px;color:#94a3b8;font-size:13px}
label{display:block;font-size:13px;margin:10px 0 4px;color:#cbd5e1}
input{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:8px;border:1px solid #334155;background:#0f172a;color:#fff;font-size:14px}
button{width:100%;margin-top:16px;padding:11px;border:0;border-radius:8px;background:#22c55e;color:#052e16;font-weight:700;font-size:15px;cursor:pointer}
button:disabled{opacity:.6;cursor:wait}
#out{margin-top:14px;padding:10px 12px;border-radius:8px;background:#0f172a;font-size:13px;white-space:pre-wrap;display:none}
.ok{border:1px solid #22c55e;color:#86efac}.err{border:1px solid #ef4444;color:#fca5a5}
</style></head><body><div class="card">
<h2>Dang nhap MB Bank API</h2>
<p>Trang nay chi mo duoc tren 127.0.0.1 cua may ban (bi chan tu Internet). Mat khau chi luu cuc bo trong .env.</p>
<form id="f">
<label>Ten dang nhap MB (SDT)</label><input id="u" autocomplete="username" required>
<label>Mat khau MB</label><input id="p" type="password" autocomplete="current-password" required>
<label>So tai khoan nhan tien MB</label><input id="a" required>
<button id="b" type="submit">Dang nhap &amp; Bat LIVE</button>
</form><div id="out"></div></div>
<script>
const f=document.getElementById('f'),b=document.getElementById('b'),o=document.getElementById('out');
f.onsubmit=async e=>{e.preventDefault();b.disabled=true;b.textContent='Dang dang nhap MB & tao baseline...';
o.style.display='block';o.className='';o.textContent='Dang ket noi MB Bank (mat ~3-8 giay)...';
try{const r=await fetch('/local/setup',{method:'POST',headers:{'Content-Type':'application/json'},
body:JSON.stringify({username:u.value.trim(),password:p.value,account_no:a.value.trim()})});
const d=await r.json();if(r.ok&&d.ok){o.className='ok';o.textContent=
'THANH CONG! Da ket noi MB & bat LIVE.\\nSTK: '+d.account_masked+'\\nMode: '+d.mode+'\\nLive since: '+d.live_since+
'\\n\\nGio vao Telegram go /bank va bank thu giao dich nho!';p.value='';}
else{o.className='err';o.textContent='Loi: '+(d.detail||d.error_code||JSON.stringify(d));}}
catch(err){o.className='err';o.textContent='Loi mang: '+err;}
finally{b.disabled=false;b.textContent='Dang nhap & Bat LIVE';}};
</script></body></html>"""


@dataclass
class Settings:
    bank_api_key: str = ""
    management_key: str = ""
    database_url: str = ""
    sqlite_path: str = "data/ledger.sqlite3"
    mb_username: str = ""
    mb_password: str = ""
    mb_account_no: str = ""
    mb_proxy_url: str = ""
    mb_encryption_backend: str = "native"
    mb_captcha_retry_times: int = 4
    poll_interval_sec: int = 12
    poll_boost_interval_sec: int = 4
    poll_now_min_gap_sec: float = 2.0
    lookback_days: int = 1
    webhook_url: str = ""
    webhook_token: str = ""
    webhook_timeout_sec: float = 8.0
    enable_background_workers: bool = True

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bank_api_key=os.getenv("BANK_API_KEY", "").strip(),
            management_key=os.getenv("MB_MANAGEMENT_KEY", "").strip(),
            database_url=os.getenv("DATABASE_URL", "").strip(),
            sqlite_path=os.getenv("SQLITE_PATH", "data/ledger.sqlite3").strip(),
            mb_username=os.getenv("MB_USERNAME", "").strip(),
            mb_password=os.getenv("MB_PASSWORD", ""),
            mb_account_no=os.getenv("MB_ACCOUNT_NO", "").strip(),
            mb_proxy_url=os.getenv("MB_PROXY_URL", "").strip(),
            mb_encryption_backend=os.getenv("MB_ENCRYPTION_BACKEND", "native").strip(),
            mb_captcha_retry_times=int(os.getenv("MB_CAPTCHA_RETRY_TIMES", "4")),
            poll_interval_sec=max(5, int(os.getenv("POLL_INTERVAL_SEC", "12"))),
            poll_boost_interval_sec=max(3, int(os.getenv("POLL_BOOST_INTERVAL_SEC", "4"))),
            poll_now_min_gap_sec=max(1.5, float(os.getenv("POLL_NOW_MIN_GAP_SEC", "2.0"))),
            lookback_days=max(1, min(int(os.getenv("LOOKBACK_DAYS", "1")), 7)),
            webhook_url=os.getenv("WEBHOOK_URL", "").strip(),
            webhook_token=os.getenv("WEBHOOK_TOKEN", "").strip(),
            webhook_timeout_sec=float(os.getenv("WEBHOOK_TIMEOUT_SEC", "8")),
            enable_background_workers=os.getenv("ENABLE_WORKERS", "1").strip() != "0",
        )

    @property
    def is_mb_configured(self) -> bool:
        return bool(self.mb_username and self.mb_password and self.mb_account_no)


def validate_webhook_url(url: str) -> str:
    if not url:
        return ""
    parsed = urlparse(url)
    if parsed.scheme == "https" and parsed.netloc:
        return url
    if parsed.scheme == "http" and parsed.hostname in ("127.0.0.1", "localhost"):
        return url
    raise ValueError("WEBHOOK_URL must use https:// (http:// is allowed only for localhost/127.0.0.1)")


@dataclass
class ReaderRuntime:
    settings: Settings
    store: LedgerStore
    adapter: Any
    login_state: str = "unconfigured"
    error_code: str | None = None
    last_poll_ok_at: str | None = None
    last_poll_mono: float = 0.0
    last_poll_ms: int | None = None
    _poll_ms_sum: int = 0
    _poll_ok_count: int = 0
    db_skipped_polls: int = 0
    consecutive_failures: int = 0
    reconnect_pending: bool = False
    boost_until_mono: float = 0.0
    _baseline_ready_cached: bool = False
    _seen_cache: OrderedDict[str, tuple[int, str]] = field(default_factory=OrderedDict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _poll_wakeup: asyncio.Event = field(default_factory=asyncio.Event)
    _outbox_wakeup: asyncio.Event = field(default_factory=asyncio.Event)
    _webhook_client: httpx.AsyncClient | None = None

    def __post_init__(self) -> None:
        if self.settings.is_mb_configured:
            self.login_state = "authenticating"
            self._baseline_ready_cached = self.store.has_baseline(self.settings.mb_account_no)
            if self._baseline_ready_cached:
                for tx_id, sig in self.store.load_recent_seen(
                    self.settings.mb_account_no, limit=SEEN_CACHE_MAX
                ).items():
                    self._remember_seen(tx_id, sig[0], sig[1])
        else:
            self.login_state = "unconfigured"

    def _remember_seen(self, tx_id: str, amount: int, tx_date: str) -> None:
        self._seen_cache[tx_id] = (int(amount), str(tx_date))
        self._seen_cache.move_to_end(tx_id)
        while len(self._seen_cache) > SEEN_CACHE_MAX:
            self._seen_cache.popitem(last=False)

    def _effective_poll_interval(self) -> int:
        if time.monotonic() < self.boost_until_mono:
            return min(self.settings.poll_interval_sec, self.settings.poll_boost_interval_sec)
        return self.settings.poll_interval_sec

    def activate_boost(self, seconds: int = 180) -> int:
        now = time.monotonic()
        target = now + seconds
        if target > self.boost_until_mono:
            self.boost_until_mono = target
        self._poll_wakeup.set()
        return max(0, int(self.boost_until_mono - now))

    def bank_connected(self) -> bool:
        if self.login_state != "authenticated" or not self.last_poll_ok_at:
            return False
        age = (utc_now() - parse_iso_utc(self.last_poll_ok_at)).total_seconds()
        return age <= max(CONNECTED_FRESHNESS_SEC, self.settings.poll_interval_sec * 3)

    def masked_account(self) -> str | None:
        acc = self.settings.mb_account_no
        if not acc:
            return None
        return ("*" * max(0, len(acc) - 4)) + acc[-4:]

    def status_payload(self) -> dict[str, Any]:
        outbox = self.store.outbox_stats()
        acc = self.settings.mb_account_no
        now_m = time.monotonic()
        boost_rem = max(0, int(self.boost_until_mono - now_m))
        avg_ms = (self._poll_ms_sum // self._poll_ok_count) if self._poll_ok_count else None
        return {
            "bank_connected": self.bank_connected(),
            "login_state": self.login_state,
            "error_code": self.error_code,
            "reconnect_pending": self.reconnect_pending,
            "paused": self.store.is_paused(),
            "pause_until": self.store.get_pause_until(),
            "mode": self.store.get_mode(),
            "live_since": self.store.get_live_since(),
            "baseline_ready": self.store.has_baseline(acc) if acc else False,
            "account_masked": self.masked_account(),
            "last_poll_ok_at": self.last_poll_ok_at,
            "last_poll_ms": self.last_poll_ms,
            "avg_poll_ms": avg_ms,
            "poll_interval_effective_sec": self._effective_poll_interval(),
            "boost_active": boost_rem > 0,
            "boost_remaining_sec": boost_rem,
            "seen_cache_size": len(self._seen_cache),
            "db_skipped_polls": self.db_skipped_polls,
            "consecutive_failures": self.consecutive_failures,
            "storage_backend": "postgres" if self.store.is_pg else "sqlite",
            "webhook_configured": bool(self.settings.webhook_url and self.settings.webhook_token),
            "outbox": outbox,
            "delivery_error": outbox["last_delivery_error"],
        }

    async def poll_once(self) -> tuple[int, int]:
        """Execute one poll cycle. Returns `(next_delay_sec, inserted_count)`."""
        if not self.settings.is_mb_configured or self.adapter is None:
            self.login_state = "unconfigured"
            return self._effective_poll_interval(), 0
        if self.store.is_paused():
            pause_until = self.store.get_pause_until()
            if pause_until and utc_now() >= parse_iso_utc(pause_until):
                self.store.set_paused(False)
                logger.info("poll_auto_resumed pause_until=%s", pause_until)
            else:
                return self._effective_poll_interval(), 0
        if self.login_state in ("invalid_credentials", "locked", "blocked"):
            return POLL_BACKOFF_STEPS[-1], 0

        async with self._lock:
            t0 = time.monotonic()
            try:
                payments = await asyncio.to_thread(self.adapter.fetch_recent_transactions)
                elapsed_ms = int((time.monotonic() - t0) * 1000)

                # Fast-path: once baseline is established, skip DB roundtrip completely when
                # every returned transaction already matches our in-memory `(amount, date)` signature.
                if self._baseline_ready_cached:
                    to_ingest = [
                        p
                        for p in payments
                        if self._seen_cache.get(p["transaction_id"]) != (int(p["amount"]), str(p["date"]))
                    ]
                else:
                    to_ingest = payments

                if to_ingest or not self._baseline_ready_cached:
                    stats = self.store.ingest_payments(
                        self.settings.mb_account_no,
                        to_ingest,
                        enqueue_webhook=bool(self.settings.webhook_url),
                    )
                    self._baseline_ready_cached = True
                    # Only cache non-conflicting transactions (original DB rows stay authoritative).
                    for p in to_ingest:
                        tx_id = p["transaction_id"]
                        if tx_id not in self._seen_cache:
                            self._remember_seen(tx_id, int(p["amount"]), str(p["date"]))
                else:
                    stats = {"inserted": 0, "duplicates": len(payments), "conflicts": 0}
                    self.db_skipped_polls += 1

                self.login_state = "authenticated"
                self.error_code = None
                self.consecutive_failures = 0
                self.reconnect_pending = False
                self.last_poll_ok_at = iso_utc()
                self.last_poll_mono = time.monotonic()
                self.last_poll_ms = elapsed_ms
                self._poll_ms_sum += elapsed_ms
                self._poll_ok_count += 1

                if stats["inserted"] > 0 and self.settings.webhook_url:
                    # Wake webhook delivery worker immediately (<5ms dispatch latency!).
                    self._outbox_wakeup.set()

                if stats["inserted"] or stats["conflicts"]:
                    logger.info(
                        "poll_ok ms=%d inserted=%d duplicates=%d conflicts=%d",
                        elapsed_ms,
                        stats["inserted"],
                        stats["duplicates"],
                        stats["conflicts"],
                    )
                return self._effective_poll_interval(), stats["inserted"]
            except MBAdapterError as exc:
                self.consecutive_failures += 1
                self.login_state = exc.state
                self.error_code = exc.error_code
                self.last_poll_mono = time.monotonic()
                if exc.fatal:
                    logger.error("poll_halted state=%s code=%s", exc.state, exc.error_code)
                    return POLL_BACKOFF_STEPS[-1], 0
                if self.consecutive_failures >= 2 and hasattr(self.adapter, "reset_session"):
                    self.reconnect_pending = self.adapter.reset_session(force=False)
                delay = POLL_BACKOFF_STEPS[min(self.consecutive_failures - 1, len(POLL_BACKOFF_STEPS) - 1)]
                logger.warning(
                    "poll_failed state=%s code=%s failures=%d next_delay=%ds",
                    exc.state,
                    exc.error_code,
                    self.consecutive_failures,
                    delay,
                )
                return delay, 0

    async def deliver_outbox_once(self, http_client: httpx.AsyncClient | None = None) -> int:
        """Claim up to 4 due outbox jobs and deliver up to 2 concurrently over keep-alive HTTP."""
        if not (self.settings.webhook_url and self.settings.webhook_token):
            return 0
        jobs = self.store.claim_outbox_batch(limit=4, lease_seconds=90)
        if not jobs:
            return 0

        sem = asyncio.Semaphore(2)
        own_client = False
        client = http_client or self._webhook_client
        if client is None:
            own_client = True
            client = httpx.AsyncClient(
                timeout=self.settings.webhook_timeout_sec,
                trust_env=False,
                limits=httpx.Limits(max_connections=4, max_keepalive_connections=2, keepalive_expiry=120.0),
            )
        delivered = 0

        async def _send_one(job: dict[str, Any]) -> None:
            nonlocal delivered
            async with sem:
                body = {"token": self.settings.webhook_token, "payment": job["payload"]}
                retry_delay = WEBHOOK_RETRY_STEPS[min(job["attempts"], len(WEBHOOK_RETRY_STEPS) - 1)]
                try:
                    resp = await client.post(
                        self.settings.webhook_url,
                        json=body,
                        headers={"Content-Type": "application/json"},
                    )
                    if resp.status_code == 200:
                        try:
                            ok = bool(resp.json().get("success") is True)
                        except Exception:
                            ok = False
                        if ok:
                            self.store.finish_outbox(job["transaction_id"], job["lease_id"], state="delivered")
                            delivered += 1
                            return
                        self.store.finish_outbox(
                            job["transaction_id"],
                            job["lease_id"],
                            state="pending",
                            error="HTTP_200_MISSING_SUCCESS_TRUE",
                            retry_delay_sec=retry_delay,
                        )
                        return

                    if resp.status_code in (400, 401, 403, 404, 422):
                        self.store.finish_outbox(
                            job["transaction_id"],
                            job["lease_id"],
                            state="attention",
                            error=f"HTTP_{resp.status_code}",
                        )
                        return

                    if resp.status_code == 429:
                        ra_header = resp.headers.get("Retry-After", "").strip()
                        if ra_header.isdigit():
                            retry_delay = min(600, int(ra_header))
                    self.store.finish_outbox(
                        job["transaction_id"],
                        job["lease_id"],
                        state="pending",
                        error=f"HTTP_{resp.status_code}",
                        retry_delay_sec=retry_delay,
                    )
                except Exception as exc:
                    self.store.finish_outbox(
                        job["transaction_id"],
                        job["lease_id"],
                        state="pending",
                        error=type(exc).__name__,
                        retry_delay_sec=retry_delay,
                    )

        try:
            await asyncio.gather(*(_send_one(j) for j in jobs))
        finally:
            if own_client:
                await client.aclose()
        return delivered


def _const_eq(a: str, b: str) -> bool:
    return bool(a) and bool(b) and hmac.compare_digest(a.encode("utf-8"), b.encode("utf-8"))


async def _wait_event_or_timeout(event: asyncio.Event, timeout_sec: float) -> None:
    try:
        await asyncio.wait_for(event.wait(), timeout=max(0.1, timeout_sec))
    except asyncio.TimeoutError:
        pass
    finally:
        event.clear()


def create_app(
    settings: Settings | None = None,
    store: LedgerStore | None = None,
    adapter: Any = None,
) -> FastAPI:
    cfg = settings or Settings.from_env()
    if cfg.webhook_url:
        validate_webhook_url(cfg.webhook_url)

    db = store or LedgerStore(database_url=cfg.database_url or None, sqlite_path=cfg.sqlite_path)
    if adapter is None and cfg.is_mb_configured:
        adapter = MBAdapter(
            username=cfg.mb_username,
            password=cfg.mb_password,
            account_no=cfg.mb_account_no,
            proxy_url=cfg.mb_proxy_url or None,
            captcha_retry_times=cfg.mb_captcha_retry_times,
            encryption_backend=cfg.mb_encryption_backend,
            lookback_days=cfg.lookback_days,
        )
    runtime = ReaderRuntime(settings=cfg, store=db, adapter=adapter)

    async def _poll_loop() -> None:
        while True:
            delay, _ = await runtime.poll_once()
            await _wait_event_or_timeout(runtime._poll_wakeup, delay)

    async def _webhook_loop() -> None:
        while True:
            try:
                # Drain any immediately due jobs back-to-back before sleeping.
                while True:
                    delivered = await runtime.deliver_outbox_once()
                    if delivered == 0:
                        break
                wait_sec = (
                    db.next_outbox_due_seconds(max_wait=30.0)
                    if (cfg.webhook_url and cfg.webhook_token)
                    else 30.0
                )
            except Exception as exc:
                logger.warning("webhook_loop_error type=%s", type(exc).__name__)
                wait_sec = 5.0
            await _wait_event_or_timeout(runtime._outbox_wakeup, wait_sec)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        runtime._webhook_client = httpx.AsyncClient(
            timeout=cfg.webhook_timeout_sec,
            trust_env=False,
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=2, keepalive_expiry=120.0),
        )
        tasks: list[asyncio.Task[Any]] = []
        if cfg.enable_background_workers:
            tasks.append(asyncio.create_task(_poll_loop()))
            tasks.append(asyncio.create_task(_webhook_loop()))
        try:
            yield
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if runtime._webhook_client is not None:
                await runtime._webhook_client.aclose()
                runtime._webhook_client = None
            if runtime.adapter is not None and hasattr(runtime.adapter, "close"):
                runtime.adapter.close()
            db.close()

    app = FastAPI(title="MB Bank Cloud API", version="1.1.0", lifespan=lifespan)
    app.state.runtime = runtime

    def require_bank_api_key(authorization: str | None = Header(default=None)) -> None:
        if len(cfg.bank_api_key) < 16:
            raise HTTPException(status_code=503, detail="BANK_API_KEY not configured (min 16 chars)")
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing Bearer token")
        token = authorization[7:].strip()
        if not _const_eq(token, cfg.bank_api_key):
            raise HTTPException(status_code=401, detail="Invalid API key")

    def require_management_key(x_management_key: str | None = Header(default=None)) -> None:
        if len(cfg.management_key) < 16:
            raise HTTPException(status_code=503, detail="MB_MANAGEMENT_KEY not configured (min 16 chars)")
        if not x_management_key or not _const_eq(x_management_key.strip(), cfg.management_key):
            raise HTTPException(status_code=401, detail="Invalid management key")

    @app.get("/health/live")
    def health_live() -> dict[str, Any]:
        return {"status": "ok", "ts": iso_utc()}

    def _require_direct_loopback(request: Request) -> None:
        if os.getenv("ENABLE_LOCAL_SETUP", "0").strip() != "1":
            raise HTTPException(status_code=404, detail="Not found")
        host = request.client.host if request.client else ""
        has_proxy_hdr = any(
            request.headers.get(h)
            for h in ("cf-connecting-ip", "x-forwarded-for", "x-real-ip", "cf-ray")
        )
        if host not in ("127.0.0.1", "::1") or has_proxy_hdr:
            raise HTTPException(status_code=403, detail="Loopback only")

    @app.get("/setup", response_class=HTMLResponse)
    def local_setup_page(request: Request) -> str:
        _require_direct_loopback(request)
        return LOCAL_SETUP_HTML

    @app.post("/local/setup")
    async def local_setup_submit(request: Request, req: LocalSetupRequest) -> dict[str, Any]:
        _require_direct_loopback(request)
        # Persist credentials locally to .env (gitignored) without logging password
        env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
        if os.path.exists(env_path):
            kv: dict[str, str] = {}
            order: list[str] = []
            with open(env_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    t = line.strip()
                    if not t or t.startswith("#") or "=" not in t:
                        continue
                    k, v = t.split("=", 1)
                    k = k.strip()
                    if k not in kv:
                        order.append(k)
                    kv[k] = v.strip()
            for k, v in (
                ("MB_USERNAME", req.username.strip()),
                ("MB_PASSWORD", req.password),
                ("MB_ACCOUNT_NO", req.account_no.strip()),
            ):
                if k not in kv:
                    order.append(k)
                kv[k] = v
            with open(env_path, "w", encoding="utf-8") as fh:
                fh.write("\n".join(f"{k}={kv[k]}" for k in order) + "\n")

        # Hot-load credentials into running server (no restart needed)
        cfg.mb_username = req.username.strip()
        cfg.mb_password = req.password
        cfg.mb_account_no = req.account_no.strip()
        if runtime.adapter is not None and hasattr(runtime.adapter, "close"):
            runtime.adapter.close()
        runtime.adapter = MBAdapter(
            username=cfg.mb_username,
            password=cfg.mb_password,
            account_no=cfg.mb_account_no,
            proxy_url=cfg.mb_proxy_url or None,
            captcha_retry_times=cfg.mb_captcha_retry_times,
            encryption_backend=cfg.mb_encryption_backend,
            lookback_days=cfg.lookback_days,
        )
        runtime.login_state = "authenticating"
        runtime.error_code = None
        runtime.consecutive_failures = 0
        runtime._baseline_ready_cached = db.has_baseline(cfg.mb_account_no)
        db.set_paused(False)

        # Immediately test login + establish baseline
        await runtime.poll_once()
        if not runtime.bank_connected():
            raise HTTPException(
                status_code=400,
                detail=f"Khong ket noi duoc MB ({runtime.login_state} / {runtime.error_code})",
            )
        live_since = db.get_live_since()
        if db.get_mode() != "live":
            live_since = db.enable_live(cfg.mb_account_no)
        runtime._poll_wakeup.set()
        return {
            "ok": True,
            "bank_connected": True,
            "account_masked": runtime.masked_account(),
            "mode": db.get_mode(),
            "live_since": live_since,
        }

    @app.get("/probe/mb", dependencies=[Depends(require_bank_api_key)])
    async def probe_mb() -> dict[str, Any]:
        return await asyncio.to_thread(probe_mb_reachability, cfg.mb_proxy_url or None)

    @app.get("/api/public/bank/v1/status", dependencies=[Depends(require_bank_api_key)])
    @app.get("/api/bank/v1/status", dependencies=[Depends(require_bank_api_key)])
    def bank_status() -> dict[str, Any]:
        return runtime.status_payload()

    @app.get("/api/public/bank/v1/transactions", dependencies=[Depends(require_bank_api_key)])
    @app.get("/api/bank/v1/transactions", dependencies=[Depends(require_bank_api_key)])
    def bank_transactions(
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0, le=1_000_000),
        date_from: str | None = Query(default=None),
        date_to: str | None = Query(default=None),
        direction: str = Query(default="all", pattern="^(all|in|out)$"),
    ) -> dict[str, Any]:
        for d in (date_from, date_to):
            if d and not DATE_RE.match(d):
                raise HTTPException(status_code=422, detail="Date must be YYYY-MM-DD")
        return db.list_transactions(
            limit=limit, offset=offset, date_from=date_from, date_to=date_to, direction=direction
        )

    @app.post("/api/public/bank/v1/boost", dependencies=[Depends(require_bank_api_key)])
    @app.post("/api/bank/v1/boost", dependencies=[Depends(require_bank_api_key)])
    def boost_polling(req: BoostRequest = Body(default_factory=BoostRequest)) -> dict[str, Any]:
        """Call when a customer creates a VietQR deposit to accelerate polling to 3-4s temporarily."""
        remaining = runtime.activate_boost(req.seconds)
        return {
            "ok": True,
            "boost_active": True,
            "boost_remaining_sec": remaining,
            "poll_interval_effective_sec": runtime._effective_poll_interval(),
        }

    @app.post("/api/public/bank/v1/poll-now", dependencies=[Depends(require_bank_api_key)])
    @app.post("/api/bank/v1/poll-now", dependencies=[Depends(require_bank_api_key)])
    async def poll_now() -> dict[str, Any]:
        """Trigger an immediate MB Bank poll (e.g. customer clicked 'I transferred'), with anti-spam floor."""
        now_m = time.monotonic()
        since_last = now_m - runtime.last_poll_mono
        if runtime.last_poll_mono > 0 and since_last < cfg.poll_now_min_gap_sec:
            return {
                "ok": True,
                "triggered": False,
                "cooldown_remaining_sec": round(cfg.poll_now_min_gap_sec - since_last, 2),
                "inserted": 0,
            }
        t0 = time.monotonic()
        _, inserted = await runtime.poll_once()
        # If new payment arrived and background workers are active, webhook is already woken up.
        return {
            "ok": True,
            "triggered": True,
            "inserted": inserted,
            "elapsed_ms": int((time.monotonic() - t0) * 1000),
            "bank_connected": runtime.bank_connected(),
        }

    @app.get("/internal/manage/status", dependencies=[Depends(require_management_key)])
    def manage_status() -> dict[str, Any]:
        return runtime.status_payload()

    @app.post("/internal/manage/actions/pause", dependencies=[Depends(require_management_key)])
    def manage_pause(req: PauseRequest = Body(default_factory=PauseRequest)) -> dict[str, Any]:
        pause_until = (
            iso_utc(utc_now() + timedelta(minutes=req.auto_resume_minutes))
            if req.auto_resume_minutes > 0
            else None
        )
        db.set_paused(True, pause_until=pause_until)
        # Immediately release MB Bank session so the owner can open the MB mobile app without session conflict.
        if runtime.adapter is not None and hasattr(runtime.adapter, "reset_session"):
            runtime.adapter.reset_session(force=True)
        runtime.login_state = "paused" if cfg.is_mb_configured else "unconfigured"
        return {"ok": True, "paused": True, "pause_until": pause_until}

    @app.post("/internal/manage/actions/resume", dependencies=[Depends(require_management_key)])
    def manage_resume() -> dict[str, Any]:
        db.set_paused(False)
        if runtime.login_state in ("invalid_credentials", "locked", "blocked", "paused"):
            runtime.login_state = "authenticating"
            runtime.error_code = None
            runtime.consecutive_failures = 0
        if runtime.adapter is not None and hasattr(runtime.adapter, "reset_session"):
            runtime.adapter.reset_session(force=True)
        runtime._poll_wakeup.set()
        return {"ok": True, "paused": False, "pause_until": None, "login_state": runtime.login_state}

    @app.post("/internal/manage/actions/observe", dependencies=[Depends(require_management_key)])
    def manage_observe() -> dict[str, Any]:
        db.set_observe()
        return {"ok": True, "mode": "observe"}

    @app.post("/internal/manage/actions/enable-live", dependencies=[Depends(require_management_key)])
    def manage_enable_live() -> dict[str, Any]:
        if not cfg.mb_account_no:
            raise HTTPException(status_code=400, detail="MB_ACCOUNT_NO is not configured")
        try:
            cutoff = db.enable_live(cfg.mb_account_no)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"ok": True, "mode": "live", "live_since": cutoff}

    return app


# ASGI factory entrypoint: `uvicorn app:create_app --factory --host 0.0.0.0 --port ${PORT:-3000} --workers 1`
