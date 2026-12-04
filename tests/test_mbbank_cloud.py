"""Offline verification tests for mbbank-api-cloud covering ledger, outbox, auth, normalization, and safety."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

import httpx
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import Settings, create_app, validate_webhook_url
from mb_client import MBAdapter, MBAdapterError, UTC7, compute_poll_window, normalize_mb_transactions
from store import LedgerStore, iso_utc


class FakeAdapter:
    def __init__(self, batches=None, error: MBAdapterError | None = None):
        self.batches = list(batches or [])
        self.error = error
        self.reset_calls = 0

    def fetch_recent_transactions(self):
        if self.error is not None:
            raise self.error
        if not self.batches:
            return []
        return self.batches.pop(0) if len(self.batches) > 1 else self.batches[0]

    def reset_session(self, force: bool = False) -> bool:
        self.reset_calls += 1
        return True


class TestMBBankCloud(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "ledger.sqlite3")
        self.store = LedgerStore(sqlite_path=self.db_path)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_normalize_rules_vnd_signed_utc7_midnight(self) -> None:
        raw = [
            {
                "accountNo": "0123456789",
                "currency": "VND",
                "refNo": "FT001",
                "creditAmount": "50000",
                "debitAmount": "0",
                "transactionDate": "12/11/2026 00:05:00",
                "description": "NAP123456",
                "addDescription": "",
            },
            {
                "accountNo": "0123456789",
                "currency": "VND",
                "refNo": "FT002",
                "creditAmount": "0",
                "debitAmount": "20000",
                "transactionDate": "12/11/2026 23:59:59",
                "description": "CHI PHI",
                "addDescription": "EXTRA",
            },
            # Wrong account => skipped
            {
                "accountNo": "9999999999",
                "currency": "VND",
                "refNo": "FT003",
                "creditAmount": "10000",
                "debitAmount": "0",
                "transactionDate": "12/11/2026 10:00:00",
                "description": "OTHER",
            },
            # Non-VND => skipped
            {
                "accountNo": "0123456789",
                "currency": "USD",
                "refNo": "FT004",
                "creditAmount": "10",
                "debitAmount": "0",
                "transactionDate": "12/11/2026 10:00:00",
                "description": "USD",
            },
            # Zero amount => skipped
            {
                "accountNo": "0123456789",
                "currency": "VND",
                "refNo": "FT005",
                "creditAmount": "0",
                "debitAmount": "0",
                "transactionDate": "12/11/2026 10:00:00",
                "description": "ZERO",
            },
        ]
        out = normalize_mb_transactions(raw, "0123456789")
        self.assertEqual(len(out), 2)
        # 12/11/2026 00:05:00 UTC+7 == 11/11/2026 17:05:00Z
        self.assertEqual(out[0]["transaction_id"], "mbbank-FT001")
        self.assertEqual(out[0]["amount"], 50000)
        self.assertEqual(out[0]["date"], "2026-11-11T17:05:00Z")
        self.assertEqual(out[1]["transaction_id"], "mbbank-FT002")
        self.assertEqual(out[1]["amount"], -20000)
        self.assertEqual(out[1]["content"], "CHI PHI EXTRA")

        # Both credit and debit > 0 must raise
        with self.assertRaises(ValueError):
            normalize_mb_transactions(
                [
                    {
                        "accountNo": "0123456789",
                        "currency": "VND",
                        "refNo": "FTBAD",
                        "creditAmount": "100",
                        "debitAmount": "50",
                        "transactionDate": "12/11/2026 10:00:00",
                        "description": "BAD",
                    }
                ],
                "0123456789",
            )

    def test_baseline_observe_live_cutoff_and_conflict_detection(self) -> None:
        # Cannot enable live before baseline
        with self.assertRaises(ValueError):
            self.store.enable_live("0123456789")

        p_old = {
            "transaction_id": "mbbank-OLD1",
            "amount": 50000,
            "content": "NAP001",
            "date": "2026-11-12T01:00:00Z",
            "gate": "MBBANK",
            "cashflow_version": "mbbank-vnd-signed-v1",
        }
        # First poll establishes baseline => credit_eligible MUST be False
        res1 = self.store.ingest_payments("0123456789", [p_old], now_iso="2026-11-12T02:00:00Z")
        self.assertEqual(res1, {"inserted": 1, "duplicates": 0, "conflicts": 0})
        self.assertTrue(self.store.has_baseline("0123456789"))

        # Re-polling exact same tx => idempotent duplicate
        res2 = self.store.ingest_payments("0123456789", [p_old], now_iso="2026-11-12T02:01:00Z")
        self.assertEqual(res2, {"inserted": 0, "duplicates": 1, "conflicts": 0})

        # Same tx_id with different amount => conflict recorded, NOT overwritten
        p_tampered = dict(p_old, amount=99999)
        res3 = self.store.ingest_payments("0123456789", [p_tampered], now_iso="2026-11-12T02:02:00Z")
        self.assertEqual(res3, {"inserted": 0, "duplicates": 0, "conflicts": 1})
        self.assertEqual(self.store.outbox_stats()["conflicts"], 1)

        # Enable live at 03:00:00Z
        self.store.enable_live("0123456789", now_iso="2026-11-12T03:00:00Z")

        # Tx before live_since, positive after live_since, negative after live_since
        p_before = dict(p_old, transaction_id="mbbank-PRE", date="2026-11-12T02:59:59Z")
        p_live_in = dict(p_old, transaction_id="mbbank-LIVE1", date="2026-11-12T03:00:01Z", amount=75000)
        p_live_out = dict(p_old, transaction_id="mbbank-LIVE2", date="2026-11-12T03:05:00Z", amount=-10000)
        self.store.ingest_payments(
            "0123456789", [p_before, p_live_in, p_live_out], now_iso="2026-11-12T03:06:00Z"
        )

        txs = {
            item["transaction_id"]: item
            for item in self.store.list_transactions(limit=50)["items"]
        }
        self.assertEqual(txs["mbbank-OLD1"]["amount"], 50000)  # original preserved
        self.assertFalse(txs["mbbank-OLD1"]["credit_eligible"])
        self.assertFalse(txs["mbbank-PRE"]["credit_eligible"])
        self.assertTrue(txs["mbbank-LIVE1"]["credit_eligible"])
        self.assertFalse(txs["mbbank-LIVE2"]["credit_eligible"])

        # Direction & UTC+7 date filters
        ins = self.store.list_transactions(direction="in", date_from="2026-11-12", date_to="2026-11-12")
        outs = self.store.list_transactions(direction="out", date_from="2026-11-12", date_to="2026-11-12")
        self.assertEqual(ins["total"], 3)
        self.assertEqual(outs["total"], 1)

    def test_outbox_lease_expiry_and_webhook_delivery_states(self) -> None:
        now = datetime(2026, 11, 12, 3, 0, 0, tzinfo=timezone.utc)
        self.store.ingest_payments(
            "0123456789",
            [
                {
                    "transaction_id": "mbbank-W1",
                    "amount": 50000,
                    "content": "NAP1",
                    "date": "2026-11-12T02:55:00Z",
                    "gate": "MBBANK",
                    "cashflow_version": "mbbank-vnd-signed-v1",
                }
            ],
            now_iso=iso_utc(now),
        )
        # Worker A claims lease for 90s
        batch_a = self.store.claim_outbox_batch(limit=4, lease_seconds=90, now=now)
        self.assertEqual(len(batch_a), 1)
        # Worker B cannot claim while lease active
        batch_b = self.store.claim_outbox_batch(limit=4, lease_seconds=90, now=now + timedelta(seconds=30))
        self.assertEqual(len(batch_b), 0)
        # After 91s lease expires, Worker C can reclaim; stale lease from A is rejected
        batch_c = self.store.claim_outbox_batch(limit=4, lease_seconds=90, now=now + timedelta(seconds=91))
        self.assertEqual(len(batch_c), 1)
        self.assertFalse(
            self.store.finish_outbox("mbbank-W1", batch_a[0]["lease_id"], state="delivered", now=now + timedelta(seconds=92))
        )
        self.assertTrue(
            self.store.finish_outbox("mbbank-W1", batch_c[0]["lease_id"], state="delivered", now=now + timedelta(seconds=92))
        )

    def test_api_auth_webhook_and_fatal_lockout_halt(self) -> None:
        with self.assertRaises(ValueError):
            validate_webhook_url("http://example.com/webhook")
        self.assertEqual(validate_webhook_url("https://pay.example.com/webhook"), "https://pay.example.com/webhook")
        self.assertEqual(validate_webhook_url("http://127.0.0.1:8788/webhook"), "http://127.0.0.1:8788/webhook")

        adapter = FakeAdapter(
            batches=[
                [
                    {
                        "transaction_id": "mbbank-TX100",
                        "amount": 100000,
                        "content": "NAP999",
                        "date": "2026-11-12T04:00:00Z",
                        "account_receiver": "0123456789",
                        "gate": "MBBANK",
                        "cashflow_version": "mbbank-vnd-signed-v1",
                    }
                ]
            ]
        )
        cfg = Settings(
            bank_api_key="bank_secret_key_1234567890",
            management_key="mgmt_secret_key_1234567890",
            mb_username="0900000000",
            mb_password="secret_password_not_logged",
            mb_account_no="0123456789",
            webhook_url="https://shop.example.com/webhook/payment-service",
            webhook_token="wh_token_1234567890",
            enable_background_workers=False,
        )
        app = create_app(settings=cfg, store=self.store, adapter=adapter)
        client = TestClient(app)

        # Health unauthenticated
        self.assertEqual(client.get("/health/live").status_code, 200)
        # Missing/wrong key => 401
        self.assertEqual(client.get("/api/public/bank/v1/status").status_code, 401)
        self.assertEqual(
            client.get("/api/public/bank/v1/status", headers={"Authorization": "Bearer wrong"}).status_code, 401
        )
        # Management without key => 401
        self.assertEqual(client.post("/internal/manage/actions/pause").status_code, 401)

        # Run poll once => establishes baseline & queues webhook
        asyncio.run(app.state.runtime.poll_once())
        st = client.get(
            "/api/public/bank/v1/status", headers={"Authorization": "Bearer bank_secret_key_1234567890"}
        ).json()
        self.assertTrue(st["bank_connected"])
        self.assertEqual(st["login_state"], "authenticated")
        self.assertTrue(st["baseline_ready"])
        self.assertEqual(st["account_masked"], "******6789")
        self.assertNotIn("secret_password_not_logged", str(st))

        # Deliver webhook using mocked httpx transport
        received: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            import json as _json

            received.append(_json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"success": True})

        async def _deliver():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as hc:
                return await app.state.runtime.deliver_outbox_once(http_client=hc)

        self.assertEqual(asyncio.run(_deliver()), 1)
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["token"], "wh_token_1234567890")
        self.assertEqual(received[0]["payment"]["transaction_id"], "mbbank-TX100")
        self.assertFalse(received[0]["payment"]["credit_eligible"])  # baseline tx!

        # Fatal credential error halts further retries until /internal/manage/actions/resume
        adapter.error = MBAdapterError(state="invalid_credentials", error_code="GW21", fatal=True)
        asyncio.run(app.state.runtime.poll_once())
        self.assertEqual(app.state.runtime.login_state, "invalid_credentials")
        self.assertFalse(app.state.runtime.bank_connected())

        # Management pause drops session immediately and supports auto_resume_minutes
        p = client.post(
            "/internal/manage/actions/pause",
            headers={"X-Management-Key": "mgmt_secret_key_1234567890"},
            json={"auto_resume_minutes": 15},
        )
        self.assertEqual(p.status_code, 200)
        self.assertTrue(p.json()["paused"])
        self.assertIsNotNone(p.json()["pause_until"])
        self.assertEqual(app.state.runtime.login_state, "paused")
        self.assertGreaterEqual(adapter.reset_calls, 1)

        # Management resume resets state and clears pause_until
        r = client.post(
            "/internal/manage/actions/resume", headers={"X-Management-Key": "mgmt_secret_key_1234567890"}
        )
        self.assertEqual(r.status_code, 200)
        self.assertIsNone(r.json()["pause_until"])
        self.assertEqual(app.state.runtime.login_state, "authenticating")

    def test_seen_cache_boost_poll_now_and_instant_wakeup(self) -> None:
        tx1 = {
            "transaction_id": "mbbank-FAST1",
            "amount": 50000,
            "content": "NAPFAST",
            "date": "2026-11-12T04:00:00Z",
            "account_receiver": "0123456789",
            "gate": "MBBANK",
            "cashflow_version": "mbbank-vnd-signed-v1",
        }
        tx1_tampered = dict(tx1, amount=99999)
        tx2 = dict(tx1, transaction_id="mbbank-FAST2", amount=80000, date="2026-11-12T04:01:00Z")

        adapter = FakeAdapter(batches=[[tx1], [tx1], [tx1, tx1_tampered], [tx1, tx2]])
        cfg = Settings(
            bank_api_key="bank_secret_key_1234567890",
            management_key="mgmt_secret_key_1234567890",
            mb_username="0900000000",
            mb_password="pw",
            mb_account_no="0123456789",
            poll_interval_sec=12,
            poll_boost_interval_sec=4,
            poll_now_min_gap_sec=2.0,
            webhook_url="https://shop.example.com/webhook/payment-service",
            webhook_token="wh_token_1234567890",
            enable_background_workers=False,
        )
        app = create_app(settings=cfg, store=self.store, adapter=adapter)
        client = TestClient(app)
        auth = {"Authorization": "Bearer bank_secret_key_1234567890"}

        # Poll #1 (baseline): inserts tx1, wakes outbox event
        _, inserted1 = asyncio.run(app.state.runtime.poll_once())
        self.assertEqual(inserted1, 1)
        self.assertTrue(app.state.runtime._outbox_wakeup.is_set())
        app.state.runtime._outbox_wakeup.clear()

        # Poll #2 (identical batch): hits in-memory seen cache => 0 DB writes, db_skipped_polls == 1
        _, inserted2 = asyncio.run(app.state.runtime.poll_once())
        self.assertEqual(inserted2, 0)
        self.assertEqual(app.state.runtime.db_skipped_polls, 1)
        self.assertFalse(app.state.runtime._outbox_wakeup.is_set())

        # Poll #3 (tampered amount for same tx_id): bypasses seen cache and records DB conflict
        _, inserted3 = asyncio.run(app.state.runtime.poll_once())
        self.assertEqual(inserted3, 0)
        self.assertEqual(self.store.outbox_stats()["conflicts"], 1)

        # Boost mode accelerates effective interval 12s -> 4s
        b = client.post("/api/public/bank/v1/boost", headers=auth, json={"seconds": 120})
        self.assertEqual(b.status_code, 200)
        self.assertEqual(b.json()["poll_interval_effective_sec"], 4)
        self.assertTrue(b.json()["boost_active"])

        # Immediate poll-now right after poll_once hits anti-spam cooldown
        pn_cool = client.post("/api/public/bank/v1/poll-now", headers=auth).json()
        self.assertFalse(pn_cool["triggered"])

        # Reset cooldown timestamp and call /poll-now => detects tx2 immediately and wakes webhook
        app.state.runtime.last_poll_mono = 0.0
        pn = client.post("/api/public/bank/v1/poll-now", headers=auth).json()
        self.assertTrue(pn["triggered"])
        self.assertEqual(pn["inserted"], 1)
        self.assertTrue(app.state.runtime._outbox_wakeup.is_set())

    def test_midnight_window_and_keepalive_gw200_reauth(self) -> None:
        day_vn = datetime(2026, 11, 12, 14, 30, 0, tzinfo=UTC7)
        midnight_vn = datetime(2026, 11, 12, 0, 5, 0, tzinfo=UTC7)
        self.assertEqual(compute_poll_window(day_vn, lookback_days=1, wide=False), ("12/11/2026", "12/11/2026"))
        self.assertEqual(compute_poll_window(day_vn, lookback_days=1, wide=True), ("11/11/2026", "12/11/2026"))
        self.assertEqual(compute_poll_window(midnight_vn, lookback_days=1, wide=False), ("11/11/2026", "12/11/2026"))

        # Verify persistent httpx keep-alive history fetch + transparent GW200 re-auth
        calls = {"n": 0, "auth": 0}

        def mb_handler(_request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(200, json={"result": {"ok": False, "responseCode": "GW200"}})
            return httpx.Response(
                200,
                json={
                    "result": {"ok": True, "responseCode": "00"},
                    "transactionHistoryList": [
                        {
                            "accountNo": "0123456789",
                            "currency": "VND",
                            "refNo": "FTKEEP1",
                            "creditAmount": "25000",
                            "debitAmount": "0",
                            "transactionDate": "12/11/2026 14:30:00",
                            "description": "NAPKEEP",
                        }
                    ],
                },
            )

        hc = httpx.Client(transport=httpx.MockTransport(mb_handler))
        adapter = MBAdapter(
            username="0900000000",
            password="pw",
            account_no="0123456789",
            http_client=hc,
        )

        def fake_auth() -> None:
            calls["auth"] += 1
            adapter._session_id = f"sess-{calls['auth']}"
            adapter._device_id = "dev-1"

        adapter._authenticate_session = fake_auth  # type: ignore[method-assign]
        txs = adapter.fetch_recent_transactions()
        self.assertEqual(calls["auth"], 2)  # initial login + auto re-login after GW200
        self.assertEqual(calls["n"], 2)
        self.assertEqual(len(txs), 1)
        self.assertEqual(txs[0]["transaction_id"], "mbbank-FTKEEP1")
        hc.close()


if __name__ == "__main__":
    unittest.main()
