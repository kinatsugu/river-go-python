"""注文を作り、同じトランザクションで領収書ジョブを入れる（Python 版）。"""

import os

import riverqueue
import sqlalchemy as sa
from riverqueue.driver import riversqlalchemy

from river_py.jobs import SendReceiptArgs


def database_url() -> str:
    """SQLAlchemy 用の接続文字列。Go と同じ DATABASE_URL を psycopg 向けに読み替える。"""
    url = os.environ.get(
        "DATABASE_URL", "postgres://postgres:postgres@localhost:5432/river?sslmode=disable"
    )
    return url.replace("postgres://", "postgresql+psycopg://", 1)


def make_client(engine: sa.Engine) -> riverqueue.Client:
    return riverqueue.Client(riversqlalchemy.Driver(engine))


def create_order(conn: sa.Connection, client: riverqueue.Client, item: str) -> int:
    """注文を1件作り、領収書ジョブを入れる。どちらも conn のトランザクションに乗る。"""
    order_id = conn.execute(
        sa.text("INSERT INTO orders (item) VALUES (:item) RETURNING id"), {"item": item}
    ).scalar_one()
    client.insert_tx(conn, SendReceiptArgs(order_id=order_id))
    return order_id


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="注文を作り、領収書ジョブを入れる")
    parser.add_argument("--item", default="green tea")
    parser.add_argument("--count", type=int, default=1)
    args = parser.parse_args()

    engine = sa.create_engine(database_url())
    client = make_client(engine)
    with engine.begin() as conn:  # ブロックを抜けるとコミット、例外ならロールバック
        ids = [create_order(conn, client, args.item) for _ in range(args.count)]
    print(f"created orders {ids} and enqueued send_receipt jobs")
