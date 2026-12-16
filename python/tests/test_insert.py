"""Python から River にジョブを入れる検証。"""

import hashlib
import json
from datetime import UTC, datetime, timedelta

import riverqueue
import sqlalchemy as sa
from riverqueue.driver import riversqlalchemy
from sqlalchemy.ext.asyncio import create_async_engine

from river_py.jobs import MonthlyReportArgs, NoopArgs, SendReceiptArgs
from river_py.orders import create_order, database_url, make_client


def jobs(engine: sa.Engine) -> list[sa.Row]:
    with engine.connect() as conn:
        return list(
            conn.execute(
                sa.text("SELECT id, kind, args, state, priority, queue FROM river_job ORDER BY id")
            )
        )


def test_rollback_leaves_nothing(engine: sa.Engine) -> None:
    """注文とジョブを同じトランザクションで入れると、ロールバックで両方とも消える。"""
    client = make_client(engine)
    with engine.connect() as conn, conn.begin() as tx:
        create_order(conn, client, "green tea")
        tx.rollback()

    with engine.connect() as conn:
        assert conn.execute(sa.text("SELECT count(*) FROM orders")).scalar_one() == 0
    assert jobs(engine) == []


def test_commit_inserts_job_that_go_can_read(engine: sa.Engine) -> None:
    """コミットすると、Go のワーカーが読める kind と JSON でジョブが入る。"""
    client = make_client(engine)
    with engine.begin() as conn:
        order_id = create_order(conn, client, "green tea")

    [job] = jobs(engine)
    assert job.kind == "send_receipt"
    assert job.args == {"order_id": order_id}  # Go の `json:"order_id"` と同じキー
    assert job.state == "available"


def test_insert_opts(engine: sa.Engine) -> None:
    """優先度・キュー・予定時刻などのオプションは Python からも指定できる。"""
    client = make_client(engine)
    run_at = datetime.now(UTC) + timedelta(hours=1)
    client.insert(
        NoopArgs(n=1),
        insert_opts=riverqueue.InsertOpts(priority=1, queue="default", scheduled_at=run_at),
    )

    [job] = jobs(engine)
    assert job.priority == 1
    assert job.state == "scheduled"


def test_unique_by_args(engine: sa.Engine) -> None:
    """同じ月のレポートを2回入れても、2つ目は重複としてスキップされる。"""
    client = make_client(engine)
    first = client.insert(MonthlyReportArgs(month="2026-11"))
    second = client.insert(MonthlyReportArgs(month="2026-11"))
    other = client.insert(MonthlyReportArgs(month="2026-10"))

    assert not first.unique_skipped_as_duplicated
    assert second.unique_skipped_as_duplicated
    assert second.job.id == first.job.id
    assert not other.unique_skipped_as_duplicated
    assert len(jobs(engine)) == 2


def test_unique_key_differs_from_go(engine: sa.Engine) -> None:
    """重複判定のキーが Go と Python で一致しないことを確かめる（注意点）。

    Go（v0.51）は "&kind=...&args=..." の SHA-256 をキーにするが、
    Python クライアントは末尾に "&state=..." も足す。
    そのため、同じジョブを Go と Python の両方から unique 指定で入れると、
    重複として弾かれずに2件入ってしまう。
    """
    client = make_client(engine)
    client.insert(MonthlyReportArgs(month="2026-11"))

    args = json.dumps({"month": "2026-11"}, separators=(",", ":"))
    go_key = hashlib.sha256(f"&kind=monthly_report&args={args}".encode()).digest()

    with engine.connect() as conn:
        py_key = conn.execute(sa.text("SELECT unique_key FROM river_job")).scalar_one()
    assert py_key != go_key


def test_insert_many(engine: sa.Engine) -> None:
    """insert_many でまとめて入れられる（1回の SQL で済むので速い）。"""
    client = make_client(engine)
    results = client.insert_many([NoopArgs(n=i) for i in range(100)])
    assert len(results) == 100
    assert len(jobs(engine)) == 100


async def test_async_client(engine: sa.Engine) -> None:
    """asyncio のアプリ（FastAPI など）からは AsyncClient を使う。"""
    # psycopg の async は INSERT をサーバー側カーソルで流せないため、asyncpg を使う。
    async_engine = create_async_engine(
        database_url().replace("+psycopg", "+asyncpg").replace("?sslmode=disable", "")
    )
    client = riverqueue.AsyncClient(riversqlalchemy.AsyncDriver(async_engine))

    async with async_engine.begin() as conn:
        await client.insert_tx(conn, SendReceiptArgs(order_id=42))

    await async_engine.dispose()
    [job] = jobs(engine)
    assert job.args == {"order_id": 42}
