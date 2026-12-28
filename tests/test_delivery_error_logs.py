"""验证 gw.delivery_error_logs 只追加写入、重试恢复后仍可检索以及 /internal/v1/errors 完整筛选。"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

from gateway.config import Settings
from gateway.dispatcher import DeliveryDispatcher
from gateway.internal_api import router as internal_router
from gateway.routing import RouteRegistry


class _FakeErrorLogDb:
    def __init__(self) -> None:
        self.error_logs: list[dict[str, Any]] = []
        self.delivery_updates: list[tuple[str, tuple[Any, ...]]] = []

    @asynccontextmanager
    async def transaction(self):
        yield self

    @asynccontextmanager
    async def connection(self):
        yield self

    async def execute(self, sql: str, *args: Any):
        if "INSERT INTO gw.delivery_error_logs" in sql:
            self.error_logs.append(
                {
                    "log_id": len(self.error_logs) + 1,
                    "delivery_id": args[0],
                    "event_id": args[1],
                    "event_key": args[2],
                    "event_type": args[3],
                    "msg_id": args[4],
                    "target_name": args[5],
                    "attempt": args[6],
                    "http_status": args[7],
                    "error_code": args[8],
                    "error_message": args[9],
                    "duration_ms": args[10],
                    "retryable": args[11],
                    "is_dead_letter": args[12],
                    "source": "LIVE_DISPATCH",
                    "created_at": datetime(2026, 12, 19, 6, 3, 30, tzinfo=timezone.utc),
                    "reserve_no": None,
                    "biz_id": "M2026121914032352420513",
                    "trace_id": "tr-102784",
                    "raw_body": {"type": "mei_open_trade"},
                    "decoded_msg": {"orderNo": "M2026121914032352420513"},
                    "headers": {"Event-Type": "mei_open_trade"},
                }
            )
            return "INSERT 0 1"
        if "UPDATE gw.deliveries" in sql:
            self.delivery_updates.append((sql, args))
        return "OK"

    async def fetch(self, sql: str, *args: Any):
        if "FROM gw.deliveries WHERE event_id = $1" in sql and "SELECT status" in sql:
            return [{"status": "RETRY_WAIT" if len(self.delivery_updates) == 1 else "DELIVERED"}]
        if "SELECT l.target_name, COUNT(*)::int AS cnt" in sql:
            counts: dict[str, int] = {}
            for row in self.error_logs:
                counts[row["target_name"]] = counts.get(row["target_name"], 0) + 1
            return [{"target_name": k, "cnt": v} for k, v in counts.items()]
        if "FROM gw.delivery_error_logs" in sql:
            return list(reversed(self.error_logs))
        if "FROM gw.deliveries WHERE event_id = $1" in sql:
            return [
                {
                    "delivery_id": 124328,
                    "target_name": "delivery-service",
                    "delivery_mode": "normalized_envelope",
                    "status": "DELIVERED",
                    "attempts": 2,
                    "max_attempts": 6,
                    "last_http_status": 200,
                    "last_error_code": None,
                    "last_error_message": None,
                    "last_duration_ms": 405,
                    "delivered_at": datetime(2026, 12, 19, 6, 3, 35, tzinfo=timezone.utc),
                    "next_retry_at": None,
                }
            ]
        return []

    async def fetchval(self, sql: str, *args: Any):
        if "FROM gw.delivery_error_logs" in sql:
            return len(self.error_logs)
        return 0

    async def fetchrow(self, sql: str, *args: Any):
        if "FROM gw.delivery_error_logs" in sql:
            lid = int(args[0])
            return next((r for r in self.error_logs if r["log_id"] == lid), None)
        if "FROM gw.events WHERE event_id = $1" in sql:
            return {
                "event_id": 102784,
                "event_key": "evt_4b66877cafa6152eea8a02c4",
                "provider": "YOUZAN",
                "kdt_id": 41740917,
                "event_type": "mei_open_trade",
                "msg_id": "752f1266-3589-4f89-a759-ff4c5454a873",
                "reserve_no": None,
                "biz_id": "M2026121914032352420513",
                "status": "PAID",
                "version": 1,
                "send_count": 1,
                "source": "YOUZAN_DIRECT",
                "client_ip": "1.2.3.4",
                "verified": True,
                "is_test": False,
                "route_result": "ROUTED",
                "overall_status": "DELIVERED",
                "ack_duration_ms": 5,
                "trace_id": "tr-102784",
                "received_at": datetime(2026, 12, 19, 6, 3, 28, tzinfo=timezone.utc),
                "completed_at": datetime(2026, 12, 19, 6, 3, 35, tzinfo=timezone.utc),
                "raw_body": {"type": "mei_open_trade"},
                "decoded_msg": {"orderNo": "M2026121914032352420513"},
                "headers": {"Event-Type": "mei_open_trade"},
            }
        return None


def test_failed_attempt_persists_after_retry_recovery_and_shows_in_internal_errors():
    db = _FakeErrorLogDb()
    settings = Settings(
        gateway_branch="ci_test",
        gateway_env="staging",
        gateway_internal_token="gw-tok",
        delivery_route_enabled=True,
    )
    routes = RouteRegistry.from_yaml(settings)

    calls = 0

    def _downstream(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, json={"code": 503, "msg": "YOUZAN_API_UNAVAILABLE"})
        return httpx.Response(200, json={"code": 0, "data": {"handled": True}})

    async def _run_dispatch() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(_downstream)) as http:
            disp = DeliveryDispatcher(db=db, settings=settings, routes=routes, http=http)  # type: ignore[arg-type]
            base_item = {
                "delivery_id": 124328,
                "event_id": 102784,
                "event_key": "evt_4b66877cafa6152eea8a02c4",
                "event_type": "mei_open_trade",
                "msg_id": "752f1266-3589-4f89-a759-ff4c5454a873",
                "target_name": "delivery-service",
                "delivery_mode": "normalized_envelope",
                "target_url": "http://127.0.0.1:8091/internal/v1/events/youzan",
                "max_attempts": 6,
                "is_backfill": False,
                "kdt_id": 41740917,
                "status": "PAID",
                "version": 1,
                "is_test": False,
                "trace_id": "tr-102784",
                "raw_body_text": "{}",
                "decoded_msg": {"orderNo": "M2026121914032352420513"},
                "headers": {},
                "received_at": datetime(2026, 12, 19, 6, 3, 28, tzinfo=timezone.utc),
            }
            # 第 1 次失败（503）
            await disp._deliver_one({**base_item, "attempts": 1})
            # 第 2 次重试成功（200），gw.deliveries 清空 last_error_*，但 gw.delivery_error_logs 仍完整保留！
            await disp._deliver_one({**base_item, "attempts": 2})

    asyncio.run(_run_dispatch())
    assert len(db.error_logs) == 1
    assert db.error_logs[0]["error_code"] == "HTTP_503"
    assert db.error_logs[0]["target_name"] == "delivery-service"

    app = FastAPI()
    app.state.db = db
    app.state.settings = settings
    app.state.routes = routes
    app.include_router(internal_router)
    client = TestClient(app)
    headers = {"X-Internal-Token": "gw-tok"}

    r_list = client.get(
        "/internal/v1/errors",
        params={"stage": "gateway->delivery-service", "error_code": "HTTP_503", "retryable": "true", "event_id": "102784"},
        headers=headers,
    )
    assert r_list.status_code == 200
    body = r_list.json()["data"]
    assert body["total"] == 1
    assert body["summary"]["gateway->delivery-service"] == 1
    assert body["items"][0]["delivery_id"] == 124328
    assert body["items"][0]["stage"] == "gateway->delivery-service"

    r_det = client.get("/internal/v1/errors/1", headers=headers)
    assert r_det.status_code == 200 and r_det.json()["data"]["http_status"] == 503

    r_evt = client.get("/internal/v1/events/102784", headers=headers)
    assert r_evt.status_code == 200
    assert len(r_evt.json()["data"]["error_logs"]) == 1
    assert r_evt.json()["data"]["error_logs"][0]["error_code"] == "HTTP_503"


def test_target_timeline_one_query_and_no_raw_error():
    from gateway.internal_api import _targets
    class Ledger:
        calls = 0
        async def fetch(self, sql, ids):
            self.calls += 1
            assert ids == [10,11] and "last_error_message" not in sql
            return [dict(event_id=10,delivery_id=i,target_name=name,delivery_mode="LIVE",
                         status=status,attempts=i,last_http_status=200 if i==1 else 503,
                         delivered_at=datetime.now(timezone.utc) if i==1 else None,
                         next_retry_at=None,updated_at=None,last_error_message="private")
                    for i,name,status in [(1,"reservation","DELIVERED"),(2,"delivery","RETRY_WAIT")]]
    db = Ledger()
    result = asyncio.run(_targets(db,[10,11]))
    assert asyncio.run(_targets(db,[])) == {} and db.calls == 1
    assert len(result[10]) == 2 and "private" not in str(result)
    assert result[10][0]["delivered_at"] and result[10][1]["delivered_at"] is None
