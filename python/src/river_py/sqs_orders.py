"""注文を作り、領収書のメッセージを Amazon SQS に送る（River 版 orders.py との比較用）。

River 版は注文とジョブを同じトランザクションで入れました。
SQS は DB とは別のサービスなので、注文をコミットしてから送ります。
コミットのあと送る前に落ちると、メッセージが無いまま注文だけが残ります（README の注意点を参照）。
"""

import json

import boto3
import sqlalchemy as sa

from river_py.orders import database_url

# Go 側（go/internal/sqsjobs）と同じキュー名。
RECEIPT_QUEUE_NAME = "send-receipt"


def queue_url(sqs) -> str:
    """キューを作り（あれば何もしない）、URL を返す。"""
    return sqs.create_queue(QueueName=RECEIPT_QUEUE_NAME)["QueueUrl"]


def receipt_body(order_id: int) -> str:
    """Go の SendReceiptArgs（json:"order_id"）と同じ形にする。"""
    return json.dumps({"order_id": order_id})


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="注文を作り、領収書のメッセージを SQS に送る")
    parser.add_argument("--item", default="green tea")
    parser.add_argument("--count", type=int, default=1)
    args = parser.parse_args()

    engine = sa.create_engine(database_url())
    with engine.begin() as conn:
        ids = [
            conn.execute(
                sa.text("INSERT INTO orders (item) VALUES (:item) RETURNING id"),
                {"item": args.item},
            ).scalar_one()
            for _ in range(args.count)
        ]

    # AWS_ENDPOINT_URL を設定しておけば、AWS の代わりに AWS Emulator に送る。
    sqs = boto3.client("sqs")
    url = queue_url(sqs)
    # 10件ずつまとめて送る（SendMessageBatch の上限が10件）。
    for start in range(0, len(ids), 10):
        chunk = ids[start : start + 10]
        sqs.send_message_batch(
            QueueUrl=url,
            Entries=[{"Id": str(i), "MessageBody": receipt_body(i)} for i in chunk],
        )
    print(f"created orders {ids} and sent send_receipt messages to SQS")
