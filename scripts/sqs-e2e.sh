#!/usr/bin/env bash
# e2e.sh の SQS 版です。Python で送ったメッセージを Go のワーカーが処理できるかを確かめます。
# AWS Emulator を起動しておいてから実行します（接続先は scripts/aws-emulator-env.sh で切り替える）。
#   1. Go でテーブルを作る
#   2. Python で注文を作り、領収書のメッセージを SQS に送る
#   3. Go のワーカーを「メッセージが来なくなったら終わる」モードで動かす
#   4. 全部の注文が receipt_sent = true になったかを見る
set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=scripts/aws-emulator-env.sh
. ./scripts/aws-emulator-env.sh
export DATABASE_URL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/river?sslmode=disable}"
COUNT="${COUNT:-50}"

psql_q() { psql "$DATABASE_URL" -tAc "$1"; }

(cd go && go run ./cmd/migrate)
psql_q "TRUNCATE orders RESTART IDENTITY"

(cd python && uv run enqueue-orders-sqs --item "green tea" --count "$COUNT")
(cd go && go run ./cmd/sqs-worker -exit-when-idle)

sent=$(psql_q "SELECT count(*) FROM orders WHERE receipt_sent")
echo "receipts sent: $sent / $COUNT"

if [[ "$sent" != "$COUNT" ]]; then
  echo "SQS E2E FAILED" >&2
  exit 1
fi
echo "SQS E2E OK"
