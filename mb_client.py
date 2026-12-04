"""MB Bank adapter (thedtvn/MBBank) + strict VND normalization + persistent keep-alive polling.

Performance & RAM optimizations for Render Free (0.1 CPU / 512 MB):
- Reuses ONE persistent `httpx.Client` (HTTP keep-alive) for `get-account-transaction-history`,
  skipping the 250-600ms TCP+TLS handshake on every poll.
- Uses `mbbank-lib` (`NativeBackend` AES-GCM+TOTP + `mb-capcha-ocr`) only when logging in / refreshing
  session, then releases the ONNX OCR model from RAM (`release_ocr_after_login=True`) to save ~60-90 MB.
- Smart midnight-aware date window: queries today-only during daytime for smallest/fastest JSON response,
  and automatically widens to `lookback_days` on first poll, after reconnect, or between 00:00-00:20 UTC+7.
"""
from __future__ import annotations

import datetime as dt
import gc
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

UTC7 = dt.timezone(dt.timedelta(hours=7))
CASHFLOW_VERSION = "mbbank-vnd-signed-v1"
MB_CAPTCHA_URL = "https://online.mbbank.com.vn/api/retail-internetbankingms/getCaptchaImage"
MB_HISTORY_URL = (
    "https://online.mbbank.com.vn/api/retail-transactionms/transactionms/get-account-transaction-history"
)
MB_DEFAULT_HEADERS = {
    "Cache-Control": "max-age=0",
    "Accept": "application/json, text/plain, */*",
    "Authorization": "Basic RU1CUkVUQUlMV0VCOlNEMjM0ZGZnMzQlI0BGR0AzNHNmc2RmNDU4NDNm",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36"
    ),
    "Origin": "https://online.mbbank.com.vn",
    "Referer": "https://online.mbbank.com.vn/",
    "App": "MB_WEB",
    "Sec-Ch-Ua": '"Not.A/Brand";v="8", "Chromium";v="134", "Google Chrome";v="134"',
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": '"Windows"',
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
}

# Known MB Bank response codes that must halt auto-retries to protect the account from lockout.
INVALID_CREDENTIAL_CODES = {"GW21", "GW27", "GW28", "GW48", "GW49", "GW289"}
LOCKED_ACCOUNT_CODES = {"GW22", "GW23", "GW32", "GW35", "GW290", "GW340"}
SESSION_EXPIRED_CODES = {"GW200", "GW201"}


@dataclass
class MBAdapterError(Exception):
    state: str
    error_code: str
    fatal: bool = False  # True => stop automatic retries until operator resumes

    def __str__(self) -> str:
        return f"{self.state}:{self.error_code}"


def _parse_vnd(raw: Any) -> Decimal:
    text = str(raw if raw is not None else "0").strip().replace(",", "")
    if not text:
        return Decimal(0)
    try:
        val = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError("invalid_decimal") from exc
    if val < 0 or val != val.to_integral_value():
        raise ValueError("non_integral_or_negative_vnd")
    return val


def normalize_mb_transactions(
    raw_items: list[dict[str, Any]],
    expected_account: str,
) -> list[dict[str, Any]]:
    """Normalize raw MB transaction dicts according to HUONG_DAN_CODE_MBBANK.md section 5."""
    expected = expected_account.strip()
    normalized: list[dict[str, Any]] = []
    for item in raw_items:
        account_no = str(item.get("accountNo") or "").strip()
        if account_no != expected:
            continue
        currency = str(item.get("currency") or "").strip().upper()
        if currency != "VND":
            continue
        ref_no = str(item.get("refNo") or "").strip()
        if not ref_no or len(ref_no) > 128:
            continue

        credit = _parse_vnd(item.get("creditAmount"))
        debit = _parse_vnd(item.get("debitAmount"))
        if credit > 0 and debit > 0:
            raise ValueError(f"ambiguous_credit_and_debit:{ref_no}")
        signed = credit - debit
        if signed == 0:
            continue

        raw_date = str(item.get("transactionDate") or item.get("postingDate") or "").strip()
        tx_dt = dt.datetime.strptime(raw_date, "%d/%m/%Y %H:%M:%S").replace(tzinfo=UTC7)
        iso_date = tx_dt.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        desc = str(item.get("description") or "").strip()
        add_desc = str(item.get("addDescription") or "").strip()
        content = desc if (not add_desc or add_desc in desc) else f"{desc} {add_desc}".strip()
        content = content[:1024]

        normalized.append(
            {
                "transaction_id": f"mbbank-{ref_no}",
                "amount": int(signed),
                "content": content,
                "date": iso_date,
                "account_receiver": expected,
                "gate": "MBBANK",
                "cashflow_version": CASHFLOW_VERSION,
            }
        )
    return normalized


def compute_poll_window(
    now_vn: dt.datetime,
    *,
    lookback_days: int = 1,
    wide: bool = False,
) -> tuple[str, str]:
    """Return `(fromDate, toDate)` in `dd/MM/yyyy` (UTC+7).

    Uses today-only during normal daytime polls for faster MB API response,
    and automatically widens to `lookback_days` on first/recovery poll or near midnight (00:00-00:20 UTC+7).
    """
    near_midnight = now_vn.hour == 0 and now_vn.minute < 20
    days_back = lookback_days if (wide or near_midnight) else 0
    from_date = (now_vn - dt.timedelta(days=days_back)).strftime("%d/%m/%Y")
    to_date = now_vn.strftime("%d/%m/%Y")
    return from_date, to_date


def _mb_timestamp(now: dt.datetime | None = None) -> str:
    cur = now or dt.datetime.now(UTC7)
    return cur.strftime("%Y%m%d%H%M") + f"{cur.microsecond // 10000:02d}"


def probe_mb_reachability(proxy_url: str | None = None, timeout: float = 15.0) -> dict[str, Any]:
    """Zero-credential probe to verify whether the hosting IP can reach MB Bank without WAF 403/428."""
    stamp = _mb_timestamp()
    device_id = f"abi2jojr-mbib-0000-0000-{stamp}"
    rid = f"PROBE-{stamp}"
    headers = dict(MB_DEFAULT_HEADERS)
    headers.update({"X-Request-Id": rid, "Deviceid": device_id, "Refno": rid})
    payload = {"sessionId": "", "refNo": rid, "deviceIdCommon": device_id}

    t0 = time.monotonic()
    try:
        with httpx.Client(timeout=timeout, proxy=proxy_url or None, trust_env=False) as client:
            resp = client.post(MB_CAPTCHA_URL, headers=headers, json=payload)
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        if resp.status_code == 428:
            return {
                "ok": False,
                "http_status": 428,
                "has_captcha_image": False,
                "blocked_reason": "crypto_verification_required_need_vn_proxy",
                "elapsed_ms": elapsed_ms,
                "proxy_used": bool(proxy_url),
            }
        if resp.status_code == 403:
            return {
                "ok": False,
                "http_status": 403,
                "has_captcha_image": False,
                "blocked_reason": "waf_access_denied_need_vn_proxy",
                "elapsed_ms": elapsed_ms,
                "proxy_used": bool(proxy_url),
            }
        has_img = False
        result_ok = False
        if resp.status_code == 200:
            data = resp.json()
            has_img = bool(data.get("imageString"))
            result_ok = bool((data.get("result") or {}).get("ok"))
        return {
            "ok": resp.status_code == 200 and has_img,
            "http_status": resp.status_code,
            "has_captcha_image": has_img,
            "result_ok": result_ok,
            "blocked_reason": None if (resp.status_code == 200 and has_img) else f"http_{resp.status_code}",
            "elapsed_ms": elapsed_ms,
            "proxy_used": bool(proxy_url),
        }
    except Exception as exc:
        return {
            "ok": False,
            "http_status": None,
            "has_captcha_image": False,
            "blocked_reason": type(exc).__name__,
            "elapsed_ms": int((time.monotonic() - t0) * 1000),
            "proxy_used": bool(proxy_url),
        }


class MBAdapter:
    """Fast keep-alive MB Bank adapter using `thedtvn/MBBank` for auth and persistent httpx for polls."""

    def __init__(
        self,
        *,
        username: str,
        password: str,
        account_no: str,
        proxy_url: str | None = None,
        captcha_retry_times: int = 4,
        encryption_backend: str = "native",
        timeout: float = 15.0,
        lookback_days: int = 1,
        release_ocr_after_login: bool = True,
        http_client: httpx.Client | None = None,
    ):
        self._username = username.strip()
        self._password = password
        self.account_no = account_no.strip()
        self._proxy_url = (proxy_url or "").strip() or None
        self._captcha_retry_times = max(1, min(captcha_retry_times, 6))
        self._encryption_backend_name = encryption_backend.strip().lower()
        self._timeout = timeout
        self._lookback_days = max(1, min(lookback_days, 7))
        self._release_ocr_after_login = release_ocr_after_login

        self._session_id: str | None = None
        self._device_id: str | None = None
        self._last_session_reset_ts: float = 0.0
        self._needs_wide_poll: bool = True  # First poll & post-recovery poll always include lookback_days

        self._own_http = http_client is None
        self._http = http_client or self._create_http_client()

    def _create_http_client(self) -> httpx.Client:
        return httpx.Client(
            timeout=httpx.Timeout(connect=8.0, read=self._timeout, write=8.0, pool=8.0),
            proxy=self._proxy_url,
            trust_env=False,
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=2, keepalive_expiry=120.0),
        )

    def close(self) -> None:
        if self._own_http and self._http is not None:
            try:
                self._http.close()
            except Exception:
                pass

    def reset_session(self, force: bool = False) -> bool:
        now = time.monotonic()
        if not force and (now - self._last_session_reset_ts) < 300.0:
            return False
        self._session_id = None
        self._device_id = None
        self._needs_wide_poll = True
        self._last_session_reset_ts = now
        if self._own_http:
            try:
                self._http.close()
            except Exception:
                pass
            self._http = self._create_http_client()
        return True

    def _authenticate_session(self) -> None:
        """Use `thedtvn/MBBank` to solve captcha + encrypted login, then drop ONNX model to save RAM."""
        from mbbank import MBBank
        from mbbank.encryption_backend import NativeBackend
        from mbbank.errors import CapchaError, CryptoVerifyError, MBBankAPIError

        backend: Any = NativeBackend()
        if self._encryption_backend_name == "wasm":
            from mbbank.encryption_backend.wasm_backend import WasmBackend

            backend = WasmBackend()

        client = None
        try:
            client = MBBank(
                username=self._username,
                password=self._password,
                proxy=self._proxy_url,
                encryption_backend=backend,
                retry_times=self._captcha_retry_times,
                timeout=self._timeout,
            )
            client._authenticate()
            if not client.sessionId:
                raise MBAdapterError(state="unavailable", error_code="EMPTY_SESSION_ID", fatal=False)
            self._session_id = str(client.sessionId)
            self._device_id = str(client.deviceIdCommon)
        except MBAdapterError:
            raise
        except CryptoVerifyError as exc:
            raise MBAdapterError(state="blocked", error_code="MB_CRYPTO_VERIFY_428", fatal=True) from exc
        except CapchaError as exc:
            raise MBAdapterError(state="captcha_failed", error_code="MB_CAPTCHA_MAX_RETRY", fatal=False) from exc
        except MBBankAPIError as exc:
            code = str(getattr(exc, "code", "UNKNOWN"))
            if code in INVALID_CREDENTIAL_CODES:
                raise MBAdapterError(state="invalid_credentials", error_code=code, fatal=True) from exc
            if code in LOCKED_ACCOUNT_CODES:
                raise MBAdapterError(state="locked", error_code=code, fatal=True) from exc
            raise MBAdapterError(state="api_blocked", error_code=code, fatal=False) from exc
        except Exception as exc:
            status_code = getattr(getattr(exc, "response", None), "status_code", None)
            if status_code in (403, 428):
                raise MBAdapterError(state="blocked", error_code=f"HTTP_{status_code}", fatal=True) from exc
            raise MBAdapterError(state="unavailable", error_code=type(exc).__name__, fatal=False) from exc
        finally:
            if self._release_ocr_after_login and client is not None:
                del client
                gc.collect()

    def _post_history(self, from_date: str, to_date: str) -> dict[str, Any]:
        rid = f"{self._username}-{_mb_timestamp()}"
        headers = dict(MB_DEFAULT_HEADERS)
        headers["X-Request-Id"] = rid
        headers["RefNo"] = rid
        headers["DeviceId"] = self._device_id or ""
        payload = {
            "sessionId": self._session_id or "",
            "refNo": rid,
            "deviceIdCommon": self._device_id or "",
            "accountNo": self.account_no,
            "fromDate": from_date,
            "toDate": to_date,
        }
        try:
            resp = self._http.post(MB_HISTORY_URL, headers=headers, json=payload)
        except httpx.HTTPError:
            # Retry once on fresh socket while preserving MB sessionId (per HUONG_DAN section 10).
            if self._own_http:
                try:
                    self._http.close()
                except Exception:
                    pass
                self._http = self._create_http_client()
            resp = self._http.post(MB_HISTORY_URL, headers=headers, json=payload)

        if resp.status_code in (403, 428):
            raise MBAdapterError(state="blocked", error_code=f"HTTP_{resp.status_code}", fatal=True)
        resp.raise_for_status()
        return resp.json()

    def fetch_recent_transactions(self, wide: bool = False) -> list[dict[str, Any]]:
        """Fetch transactions over persistent keep-alive HTTP socket; auto re-auth on GW200."""
        if not self._session_id or not self._device_id:
            self._authenticate_session()

        use_wide = wide or self._needs_wide_poll
        from_date, to_date = compute_poll_window(
            dt.datetime.now(UTC7), lookback_days=self._lookback_days, wide=use_wide
        )

        for attempt in range(2):
            try:
                data = self._post_history(from_date, to_date)
            except MBAdapterError:
                self._needs_wide_poll = True
                raise
            except Exception as exc:
                self._needs_wide_poll = True
                raise MBAdapterError(state="unavailable", error_code=type(exc).__name__, fatal=False) from exc

            result = data.get("result") or {}
            if result.get("ok") is True:
                self._needs_wide_poll = False
                raw_list = data.get("transactionHistoryList") or []
                return normalize_mb_transactions(raw_list, self.account_no)

            code = str(result.get("responseCode") or "UNKNOWN")
            if code in SESSION_EXPIRED_CODES and attempt == 0:
                self._session_id = None
                self._needs_wide_poll = True
                self._authenticate_session()
                continue
            if code in INVALID_CREDENTIAL_CODES:
                raise MBAdapterError(state="invalid_credentials", error_code=code, fatal=True)
            if code in LOCKED_ACCOUNT_CODES:
                raise MBAdapterError(state="locked", error_code=code, fatal=True)
            self._needs_wide_poll = True
            raise MBAdapterError(state="api_blocked", error_code=code, fatal=False)

        raise MBAdapterError(state="unavailable", error_code="SESSION_REFRESH_FAILED", fatal=False)
