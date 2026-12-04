"""Persistent Ledger + Outbox + State store (PostgreSQL for Aiven Free, SQLite for local/tests).

Performance optimizations for Render Free (0.1 CPU / 512 MB) + Aiven Free:
- Reuses a single persistent PostgreSQL connection with TCP keepalives + auto-reconnect
  (eliminates 100-250ms TLS handshake on every query, uses only 1 of Aiven's 20 connections).
- Exposes `load_recent_seen()` to warm in-memory dedup fast-path so idle polls do 0 DB writes.
- Exposes `next_outbox_due_seconds()` so the webhook worker sleeps without polling DB every second.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

UTC7 = timezone(timedelta(hours=7))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(dt: datetime | None = None) -> str:
    return (dt or utc_now()).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


class LedgerStore:
    """Supports PostgreSQL (`DATABASE_URL`) and SQLite (`sqlite_path`) with identical semantics."""

    def __init__(self, database_url: str | None = None, sqlite_path: str = "data/ledger.sqlite3"):
        self.database_url = (database_url or "").strip()
        self.is_pg = bool(self.database_url)
        self.sqlite_path = sqlite_path
        self._pg_lock = threading.Lock()
        self._pg_conn: Any = None
        if not self.is_pg and sqlite_path != ":memory:":
            parent = os.path.dirname(sqlite_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._init_schema()

    def _get_pg_conn(self) -> Any:
        import psycopg

        if self._pg_conn is not None and not self._pg_conn.closed:
            return self._pg_conn
        self._pg_conn = psycopg.connect(
            self.database_url,
            autocommit=False,
            connect_timeout=10,
            keepalives=1,
            keepalives_idle=30,
            keepalives_interval=10,
            keepalives_count=3,
        )
        return self._pg_conn

    def _reset_pg_conn(self) -> None:
        conn = self._pg_conn
        self._pg_conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def close(self) -> None:
        with self._pg_lock:
            self._reset_pg_conn()

    @contextmanager
    def _tx(self, immediate: bool = False) -> Iterator[Any]:
        if self.is_pg:
            import psycopg

            with self._pg_lock:
                # Reconnect once transparently if Aiven recycled an idle TLS socket.
                conn = self._get_pg_conn()
                try:
                    conn.execute("SELECT 1")
                except (psycopg.OperationalError, psycopg.InterfaceError):
                    self._reset_pg_conn()
                    conn = self._get_pg_conn()
                try:
                    yield conn
                    conn.commit()
                except (psycopg.OperationalError, psycopg.InterfaceError):
                    self._reset_pg_conn()
                    raise
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        self._reset_pg_conn()
                    raise
        else:
            conn = sqlite3.connect(self.sqlite_path, timeout=30.0, isolation_level=None)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=NORMAL")
                conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
                yield conn
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def _p(self, sql: str) -> str:
        return sql.replace("?", "%s") if self.is_pg else sql

    def _exec(self, conn: Any, sql: str, params: tuple[Any, ...] = ()) -> Any:
        cur = conn.cursor()
        cur.execute(self._p(sql), params)
        return cur

    def _init_schema(self) -> None:
        ddl = [
            """
            CREATE TABLE IF NOT EXISTS transactions (
                id BIGSERIAL PRIMARY KEY,
                account_receiver TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                amount_vnd BIGINT NOT NULL,
                content TEXT NOT NULL,
                tx_date_utc TEXT NOT NULL,
                gate TEXT NOT NULL,
                cashflow_version TEXT NOT NULL,
                credit_eligible INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(account_receiver, transaction_id)
            )
            """ if self.is_pg else """
            CREATE TABLE IF NOT EXISTS transactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account_receiver TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                amount_vnd INTEGER NOT NULL,
                content TEXT NOT NULL,
                tx_date_utc TEXT NOT NULL,
                gate TEXT NOT NULL,
                cashflow_version TEXT NOT NULL,
                credit_eligible INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(account_receiver, transaction_id)
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_tx_date ON transactions(tx_date_utc DESC)",
            """
            CREATE TABLE IF NOT EXISTS outbox (
                transaction_id TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at TEXT NOT NULL,
                lease_id TEXT,
                lease_until TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox(state, next_attempt_at)",
            """
            CREATE TABLE IF NOT EXISTS kv_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS conflicts (
                id BIGSERIAL PRIMARY KEY,
                account_receiver TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                existing_amount BIGINT NOT NULL,
                incoming_amount BIGINT NOT NULL,
                existing_date TEXT NOT NULL,
                incoming_date TEXT NOT NULL,
                detected_at TEXT NOT NULL
            )
            """ if self.is_pg else """
            CREATE TABLE IF NOT EXISTS conflicts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account_receiver TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                existing_amount INTEGER NOT NULL,
                incoming_amount INTEGER NOT NULL,
                existing_date TEXT NOT NULL,
                incoming_date TEXT NOT NULL,
                detected_at TEXT NOT NULL
            )
            """,
        ]
        with self._tx(immediate=True) as conn:
            for stmt in ddl:
                self._exec(conn, stmt)

    def get_state(self, key: str, default: str | None = None) -> str | None:
        with self._tx() as conn:
            row = self._exec(conn, "SELECT value FROM kv_state WHERE key = ?", (key,)).fetchone()
            return row[0] if row else default

    def set_state(self, key: str, value: str) -> None:
        with self._tx(immediate=True) as conn:
            self._exec(
                conn,
                "INSERT INTO kv_state(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    def has_baseline(self, account: str) -> bool:
        return self.get_state(f"baseline:{account}") is not None

    def mark_baseline(self, account: str, now_iso: str | None = None) -> None:
        self.set_state(f"baseline:{account}", now_iso or iso_utc())

    def get_mode(self) -> str:
        return self.get_state("mode", "observe") or "observe"

    def get_live_since(self) -> str | None:
        return self.get_state("live_since")

    def set_observe(self) -> None:
        self.set_state("mode", "observe")

    def enable_live(self, account: str, now_iso: str | None = None) -> str:
        if not self.has_baseline(account):
            raise ValueError("Cannot enable live before baseline poll succeeds")
        cutoff = now_iso or iso_utc()
        with self._tx(immediate=True) as conn:
            for k, v in (("mode", "live"), ("live_since", cutoff)):
                self._exec(
                    conn,
                    "INSERT INTO kv_state(key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (k, v),
                )
        return cutoff

    def is_paused(self) -> bool:
        return self.get_state("paused", "0") == "1"

    def get_pause_until(self) -> str | None:
        val = self.get_state("pause_until")
        return val or None

    def set_paused(self, paused: bool, pause_until: str | None = None) -> None:
        with self._tx(immediate=True) as conn:
            self._exec(
                conn,
                "INSERT INTO kv_state(key, value) VALUES ('paused', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                ("1" if paused else "0",),
            )
            self._exec(
                conn,
                "INSERT INTO kv_state(key, value) VALUES ('pause_until', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                ((pause_until or "") if paused else "",),
            )

    def load_recent_seen(self, account: str, limit: int = 500) -> dict[str, tuple[int, str]]:
        """Pre-warm in-memory dedup cache with recent `(transaction_id -> (amount_vnd, tx_date_utc))`."""
        with self._tx() as conn:
            rows = self._exec(
                conn,
                "SELECT transaction_id, amount_vnd, tx_date_utc FROM transactions "
                "WHERE account_receiver = ? ORDER BY id DESC LIMIT ?",
                (account, limit),
            ).fetchall()
        return {str(r[0]): (int(r[1]), str(r[2])) for r in rows}

    def ingest_payments(
        self,
        account: str,
        payments: list[dict[str, Any]],
        enqueue_webhook: bool = True,
        now_iso: str | None = None,
    ) -> dict[str, int]:
        """Atomically persist new transactions + outbox entries; detect conflicts without overwriting."""
        now = now_iso or iso_utc()
        inserted = 0
        duplicates = 0
        conflicts = 0

        with self._tx(immediate=True) as conn:
            baseline_row = self._exec(
                conn, "SELECT value FROM kv_state WHERE key = ?", (f"baseline:{account}",)
            ).fetchone()
            has_baseline = baseline_row is not None
            mode_row = self._exec(conn, "SELECT value FROM kv_state WHERE key = ?", ("mode",)).fetchone()
            mode = mode_row[0] if mode_row else "observe"
            live_row = self._exec(
                conn, "SELECT value FROM kv_state WHERE key = ?", ("live_since",)
            ).fetchone()
            live_since_dt = parse_iso_utc(live_row[0]) if live_row else None

            for p in payments:
                tx_id = p["transaction_id"]
                amount = int(p["amount"])
                tx_date = p["date"]
                existing = self._exec(
                    conn,
                    "SELECT amount_vnd, tx_date_utc FROM transactions "
                    "WHERE account_receiver = ? AND transaction_id = ?",
                    (account, tx_id),
                ).fetchone()
                if existing is not None:
                    if int(existing[0]) == amount and str(existing[1]) == tx_date:
                        duplicates += 1
                    else:
                        conflicts += 1
                        self._exec(
                            conn,
                            "INSERT INTO conflicts("
                            "account_receiver, transaction_id, existing_amount, incoming_amount, "
                            "existing_date, incoming_date, detected_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                            (account, tx_id, int(existing[0]), amount, str(existing[1]), tx_date, now),
                        )
                    continue

                tx_dt = parse_iso_utc(tx_date)
                credit_eligible = bool(
                    has_baseline
                    and mode == "live"
                    and live_since_dt is not None
                    and tx_dt >= live_since_dt
                    and amount > 0
                )
                payload = {
                    "transaction_id": tx_id,
                    "amount": amount,
                    "content": p["content"],
                    "date": tx_date,
                    "account_receiver": account,
                    "gate": p["gate"],
                    "cashflow_version": p["cashflow_version"],
                    "credit_eligible": credit_eligible,
                }
                self._exec(
                    conn,
                    "INSERT INTO transactions("
                    "account_receiver, transaction_id, amount_vnd, content, tx_date_utc, "
                    "gate, cashflow_version, credit_eligible, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        account,
                        tx_id,
                        amount,
                        p["content"],
                        tx_date,
                        p["gate"],
                        p["cashflow_version"],
                        1 if credit_eligible else 0,
                        now,
                    ),
                )
                if enqueue_webhook:
                    self._exec(
                        conn,
                        "INSERT INTO outbox("
                        "transaction_id, payload_json, state, attempts, next_attempt_at, "
                        "lease_id, lease_until, last_error, created_at, updated_at) "
                        "VALUES (?, ?, 'pending', 0, ?, NULL, NULL, NULL, ?, ?) "
                        "ON CONFLICT(transaction_id) DO NOTHING",
                        (tx_id, json.dumps(payload, ensure_ascii=False), now, now, now),
                    )
                inserted += 1

            if not has_baseline:
                self._exec(
                    conn,
                    "INSERT INTO kv_state(key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (f"baseline:{account}", now),
                )

        return {"inserted": inserted, "duplicates": duplicates, "conflicts": conflicts}

    def claim_outbox_batch(
        self, limit: int = 4, lease_seconds: int = 90, now: datetime | None = None
    ) -> list[dict[str, Any]]:
        """Claim up to `limit` due outbox jobs with a 90s lease, committing before HTTP calls."""
        now_dt = now or utc_now()
        now_iso = iso_utc(now_dt)
        lease_until = iso_utc(now_dt + timedelta(seconds=lease_seconds))
        lease_id = uuid.uuid4().hex
        claimed: list[dict[str, Any]] = []

        with self._tx(immediate=True) as conn:
            select_sql = (
                "SELECT transaction_id, payload_json, attempts FROM outbox "
                "WHERE state = 'pending' AND next_attempt_at <= ? "
                "AND (lease_until IS NULL OR lease_until <= ?) "
                "ORDER BY next_attempt_at ASC LIMIT ?"
            )
            if self.is_pg:
                select_sql += " FOR UPDATE SKIP LOCKED"
            rows = self._exec(conn, select_sql, (now_iso, now_iso, limit)).fetchall()
            for row in rows:
                tx_id, payload_json, attempts = row[0], row[1], int(row[2])
                self._exec(
                    conn,
                    "UPDATE outbox SET lease_id = ?, lease_until = ?, updated_at = ? "
                    "WHERE transaction_id = ?",
                    (lease_id, lease_until, now_iso, tx_id),
                )
                claimed.append(
                    {
                        "transaction_id": tx_id,
                        "payload": json.loads(payload_json),
                        "attempts": attempts,
                        "lease_id": lease_id,
                    }
                )
        return claimed

    def next_outbox_due_seconds(self, max_wait: float = 30.0, now: datetime | None = None) -> float:
        """Return seconds until next pending outbox job is due, or `max_wait` if queue is empty."""
        now_dt = now or utc_now()
        with self._tx() as conn:
            row = self._exec(
                conn,
                "SELECT MIN(CASE WHEN lease_until IS NOT NULL AND lease_until > next_attempt_at "
                "THEN lease_until ELSE next_attempt_at END) FROM outbox WHERE state = 'pending'",
            ).fetchone()
        if not row or not row[0]:
            return max_wait
        due_dt = parse_iso_utc(str(row[0]))
        delta = (due_dt - now_dt).total_seconds()
        return max(0.2, min(max_wait, delta))

    def finish_outbox(
        self,
        transaction_id: str,
        lease_id: str,
        *,
        state: str,
        error: str | None = None,
        retry_delay_sec: int = 0,
        now: datetime | None = None,
    ) -> bool:
        """Update job result ONLY if our lease still matches."""
        now_dt = now or utc_now()
        now_iso = iso_utc(now_dt)
        next_at = iso_utc(now_dt + timedelta(seconds=max(0, retry_delay_sec)))
        with self._tx(immediate=True) as conn:
            cur = self._exec(
                conn,
                "UPDATE outbox SET state = ?, attempts = attempts + 1, next_attempt_at = ?, "
                "lease_id = NULL, lease_until = NULL, last_error = ?, updated_at = ? "
                "WHERE transaction_id = ? AND lease_id = ?",
                (state, next_at, (error or "")[:300] if error else None, now_iso, transaction_id, lease_id),
            )
            return cur.rowcount > 0

    def outbox_stats(self) -> dict[str, Any]:
        with self._tx() as conn:
            rows = self._exec(conn, "SELECT state, COUNT(*) FROM outbox GROUP BY state").fetchall()
            counts = {str(r[0]): int(r[1]) for r in rows}
            err_row = self._exec(
                conn,
                "SELECT last_error FROM outbox WHERE last_error IS NOT NULL "
                "ORDER BY updated_at DESC LIMIT 1",
            ).fetchone()
            conflict_row = self._exec(conn, "SELECT COUNT(*) FROM conflicts").fetchone()
            return {
                "pending": counts.get("pending", 0),
                "delivered": counts.get("delivered", 0),
                "attention": counts.get("attention", 0),
                "conflicts": int(conflict_row[0]) if conflict_row else 0,
                "last_delivery_error": err_row[0] if err_row else None,
            }

    def list_transactions(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
        date_from: str | None = None,
        date_to: str | None = None,
        direction: str = "all",
    ) -> dict[str, Any]:
        where = ["1=1"]
        params: list[Any] = []
        if date_from:
            start_utc = datetime.strptime(date_from, "%Y-%m-%d").replace(tzinfo=UTC7).astimezone(timezone.utc)
            where.append("tx_date_utc >= ?")
            params.append(iso_utc(start_utc))
        if date_to:
            end_utc = (
                datetime.strptime(date_to, "%Y-%m-%d").replace(tzinfo=UTC7) + timedelta(days=1)
            ).astimezone(timezone.utc)
            where.append("tx_date_utc < ?")
            params.append(iso_utc(end_utc))
        if direction == "in":
            where.append("amount_vnd > 0")
        elif direction == "out":
            where.append("amount_vnd < 0")

        clause = " AND ".join(where)
        with self._tx() as conn:
            total = int(
                self._exec(conn, f"SELECT COUNT(*) FROM transactions WHERE {clause}", tuple(params)).fetchone()[0]
            )
            rows = self._exec(
                conn,
                f"SELECT transaction_id, amount_vnd, tx_date_utc, content, account_receiver, "
                f"gate, cashflow_version, credit_eligible FROM transactions WHERE {clause} "
                f"ORDER BY tx_date_utc DESC, id DESC LIMIT ? OFFSET ?",
                tuple(params) + (limit, offset),
            ).fetchall()

        items = [
            {
                "transaction_id": r[0],
                "amount": int(r[1]),
                "date": r[2],
                "content": r[3],
                "account_receiver": r[4],
                "gate": r[5],
                "cashflow_version": r[6],
                "credit_eligible": bool(r[7]),
            }
            for r in rows
        ]
        return {"total": total, "limit": limit, "offset": offset, "items": items}
