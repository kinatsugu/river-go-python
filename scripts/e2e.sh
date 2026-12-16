#!/usr/bin/env bash
# Python で入れたジョブを Go のワーカーが処理できるかを、端から端まで確かめます。
#   1. Go でテーブルを作る
#   2. Python で注文を作り、領収書ジョブを入れる
#   3. Go のワーカーを「処理待ちが無くなったら終わる」モードで動かす
#   4. 全部のジョブが completed になり、全部の注文が receipt_sent = true になったかを見る
set -euo pipefail

cd "$(dirname "$0")/.."
export DATABASE_URL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/river?sslmode=disable}"
COUNT="${COUNT:-50}"

psql_q() { psql "$DATABASE_URL" -tAc "$1"; }

(cd go && go run ./cmd/migrate)
psql_q "TRUNCATE river_job, orders RESTART IDENTITY"

(cd python && uv run enqueue-orders --item "green tea" --count "$COUNT")
(cd go && go run ./cmd/worker -exit-when-idle)

completed=$(psql_q "SELECT count(*) FROM river_job WHERE kind = 'send_receipt' AND state = 'completed'")
sent=$(psql_q "SELECT count(*) FROM orders WHERE receipt_sent")
echo "completed jobs: $completed / $COUNT, receipts sent: $sent / $COUNT"

if [[ "$completed" != "$COUNT" || "$sent" != "$COUNT" ]]; then
  echo "E2E FAILED" >&2
  exit 1
fi
echo "E2E OK"
