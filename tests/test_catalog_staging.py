import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path

import asyncpg
import pytest

from scripts.sync_catalog_staging import (
    TYPES,
    catalog_data,
    enqueue,
    missing,
    digest,
    DESTINATION,
)


def test_scope_and_projection():
    with pytest.raises(ValueError):
        catalog_data("mei_open_member", {})
    with pytest.raises(ValueError):
        catalog_data(TYPES[1], {"deptId": 10})
    assert catalog_data(
        TYPES[1], dict(deptId=10, shopStatus="OPEN", unrelated="x")
    ) == dict(deptId=10, shopStatus="OPEN")
    assert digest([1, 2]) != digest([2, 1])


@pytest.mark.skipif(not os.getenv("GW_TEST_DSN"), reason="run scripts/test_pg.sh")
def test_staging_mirror():
    async def run():
        assert os.environ[
            "GW_TEST_DSN"
        ] == "postgresql:///gw_priority_test" and os.environ["PGHOST"].startswith(
            "/tmp/tttpg."
        )
        admin = await asyncpg.connect(os.environ["GW_TEST_DSN"])
        await admin.execute("CREATE DATABASE gw_catalog_sync_test")
        await admin.close()
        conn = await asyncpg.connect("postgresql:///gw_catalog_sync_test")
        try:
            for file in sorted(Path("migrations").glob("*.sql")):
                await conn.execute(file.read_text())
            samples = [
                dict(goodsList=[dict(goodsId=33)]),
                dict(deptId=10, shopStatus="CLOSE"),
            ]
            rows = [
                dict(
                    event_type=t,
                    event_key=f"mirror{i}",
                    msg_id=f"mirror{i}",
                    kdt_id=12,
                    status=None,
                    version=1,
                    received_at=datetime.now(timezone.utc).isoformat(),
                    decoded_msg=samples[i],
                )
                for i, t in enumerate(TYPES)
            ]
            assert await missing(conn, rows, 12) == rows
            with pytest.raises(ValueError):
                await missing(conn, rows, 13)
            await enqueue(conn, rows, 5)
            assert await missing(conn, rows, 12) == []
            tasks = await conn.fetch("""SELECT target_url,delivery_mode,is_backfill FROM gw.deliveries
                                       WHERE event_key IN ('mirror0','mirror1')""")
            assert (
                list(map(tuple, tasks))
                == [(DESTINATION, "normalized_envelope", True)] * 2
            )
        finally:
            await conn.close()

    asyncio.run(run())
