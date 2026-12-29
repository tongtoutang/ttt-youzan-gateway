"""Mirror verified catalog events via a server-side pipe, never copy target addresses or headers."""

import argparse
import asyncio
from collections import Counter
from contextlib import asynccontextmanager
from hashlib import sha256
import json
import sys
from datetime import datetime

import asyncpg

TYPES = ("mei_open_goods", "youzan_mei_ShopStatusChange")
DESTINATION = "http://127.0.0.1:8091/internal/v1/events/youzan"
SOURCE = "PROD_CATALOG_SYNC"


def catalog_data(kind, data):
    if kind == TYPES[0]:
        fields = (
            "kdtId",
            "deptId",
            "eventType",
            "goodsTypeMap",
            "deptList",
            "goodsList",
        )
        if not isinstance(data.get("goodsList"), list):
            raise ValueError("unsupported goods payload")
        if any(
            not isinstance(item, dict) or not str(item.get("goodsId", "")).isdigit()
            for item in data["goodsList"]
        ):
            raise ValueError("invalid goods list")
    elif kind == TYPES[1]:
        fields = (
            "deptId",
            "dept_id",
            "shopId",
            "shop_id",
            "node_kdt_id",
            "shopStatus",
            "shop_status",
            "status",
            "businessStatus",
        )
        if not any(str(data.get(k, "")).isdigit() for k in fields[:5]) or not any(
            data.get(k) is not None for k in fields[5:]
        ):
            raise ValueError("missing shop id/status")
    else:
        raise ValueError("unsupported event")
    return {k: data[k] for k in fields if k in data}


def digest(rows):
    return sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()


def stream(rows):
    if sys.stdout.isatty():
        raise ValueError("use a server-side pipe")
    print(json.dumps(rows))


async def export(conn, grant):
    rows = await conn.fetch(
        """
        SELECT event_key,event_type,msg_id,kdt_id,status,version,received_at,decoded_msg
        FROM gw.events WHERE verified AND NOT is_test AND provider='YOUZAN'
          AND source='YOUZAN_DIRECT' AND event_type=ANY($1::text[]) AND kdt_id=$2
          AND overall_status='DELIVERED' AND 'delivery-service'=ANY(matched_targets)
        ORDER BY received_at,event_id LIMIT 5001
    """,
        list(TYPES),
        grant,
    )
    if len(rows) > 5000:
        raise ValueError("add a reviewed export window")
    return [
        dict(
            r,
            received_at=r["received_at"].isoformat(),
            decoded_msg=catalog_data(r["event_type"], json.loads(r["decoded_msg"])),
        )
        for r in rows
    ]


async def missing(conn, rows, grant):
    if len(rows) > 5000:
        raise ValueError("batch too large")
    for r in rows:
        if r["kdt_id"] != grant or r["decoded_msg"] != catalog_data(
            r["event_type"], r["decoded_msg"]
        ):
            raise ValueError("unexpected grant or fields")
    known = await conn.fetch(
        """SELECT event_type,msg_id FROM gw.events WHERE provider='YOUZAN'
        AND event_type=ANY($1::text[]) AND msg_id=ANY($2::text[])""",
        list(TYPES),
        [r["msg_id"] for r in rows],
    )
    seen = set(map(tuple, known))
    return [r for r in rows if (r["event_type"], r["msg_id"]) not in seen]


async def enqueue(conn, rows, attempts):
    from gateway.db import write_ops_audit

    for r in rows:
        eid = await conn.fetchval(
            """
            INSERT INTO gw.events(event_key,event_type,msg_id,kdt_id,status,version,received_at,
                decoded_msg,source,trace_id,raw_body_text,matched_targets)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$1,'{}',ARRAY['delivery-service'])
            ON CONFLICT(provider,event_type,msg_id) DO NOTHING RETURNING event_id
        """,
            r["event_key"],
            r["event_type"],
            r["msg_id"],
            r["kdt_id"],
            r["status"],
            r["version"],
            datetime.fromisoformat(r["received_at"]),
            json.dumps(r["decoded_msg"]),
            SOURCE,
        )
        if not eid:
            raise ValueError("concurrent import, recheck batch")
        await conn.execute(
            """
            INSERT INTO gw.deliveries(event_id,event_key,event_type,msg_id,target_name,
                  delivery_mode,target_url,max_attempts,is_backfill)
            VALUES ($1,$2,$3,$4,'delivery-service','normalized_envelope',$5,$6,true)
        """,
            eid,
            r["event_key"],
            r["event_type"],
            r["msg_id"],
            DESTINATION,
            attempts,
        )
    if rows:
        await write_ops_audit(
            conn,
            action="STAGING_CATALOG_SYNC",
            target_name="delivery-service",
            detail={
                "batch": digest(rows),
                "counts": dict(Counter(r["event_type"] for r in rows)),
            },
        )


async def gateway(mode, approved):
    from gateway.config import get_settings
    from gateway.db import normalize_pg_dsn
    from gateway.routing import RouteRegistry

    cfg = get_settings()
    prod = mode == "export"
    if (cfg.gateway_branch, cfg.gateway_env) != (
        ("main", "prod") if prod else ("ci_test", "staging")
    ):
        raise ValueError("wrong gateway environment")
    conn = await asyncpg.connect(
        normalize_pg_dsn(cfg.database_url), ssl=cfg.database_ssl or None
    )
    try:
        async with conn.transaction(readonly=mode != "apply"):
            if await conn.fetchval("SELECT current_database()") != (
                "youzan_gateway" if prod else "youzan_gateway_test"
            ):
                raise ValueError("wrong database")
            grant = int(cfg.youzan_grant_id)
            if prod:
                stream(await export(conn, grant))
                return
            rule = RouteRegistry.from_yaml(cfg).get("delivery-service")
            if (
                not rule
                or not rule.enabled
                or rule.mode != "normalized_envelope"
                or rule.target_url != DESTINATION
            ):
                raise ValueError("unexpected staging delivery route")
            if mode == "apply":
                await conn.execute("SELECT pg_advisory_xact_lock(88201417)")
            rows = await missing(conn, json.load(sys.stdin), grant)
            if mode == "plan":
                stream(rows)
                return
            if not approved or approved != digest(rows):
                raise ValueError("dry run required or batch changed")
            await enqueue(conn, rows, cfg.dispatch_max_attempts)
        print("enqueued", len(rows))
    finally:
        await conn.close()


async def validate(rows):
    from delivery.config import get_settings
    from delivery.sync.youzan_events import (
        GatewayEventEnvelope,
        YouzanGatewayEventProcessor,
    )

    cfg = get_settings()
    if (cfg.delivery_branch, cfg.delivery_env) != ("ci_test", "staging"):
        raise ValueError("wrong delivery environment")
    conn = await asyncpg.connect(
        cfg.database_url.replace("postgresql+asyncpg://", "postgresql://"),
        ssl=cfg.database_ssl or None,
    )
    try:
        if await conn.fetchval("SELECT current_database()") != "delivery_test":
            raise ValueError("wrong delivery database")

        class Pool:
            @asynccontextmanager
            async def transaction(self):
                async with conn.transaction():
                    yield conn

        handler = YouzanGatewayEventProcessor(db=Pool(), settings=cfg)
        tx = conn.transaction()
        await tx.start()
        actions = Counter()
        try:
            for r in rows:
                if (
                    r["kdt_id"] != int(cfg.youzan_cloud_grant_id)
                    or r["event_type"] not in TYPES
                ):
                    raise ValueError("wrong event scope")
                result = await handler.process(
                    GatewayEventEnvelope(**r), trace_id=r["event_key"]
                )
                if not result.get("handled"):
                    raise ValueError("event rejected")
                actions[result["action"]] += 1
            print("dry run", dict(actions), "total", len(rows), "batch", digest(rows))
        finally:
            await tx.rollback()
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("export", "plan", "validate", "apply"))
    parser.add_argument("--batch")
    args = parser.parse_args()
    asyncio.run(
        validate(json.load(sys.stdin))
        if args.mode == "validate"
        else gateway(args.mode, args.batch)
    )
