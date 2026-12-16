# River を Go と Python で使ってみる

[River](https://riverqueue.com/) は **PostgreSQL だけで動くジョブキュー**です。
このリポジトリでは、River の主な機能を Go のテストで一つずつ確かめます。
さらに「Python でジョブを入れて、Go で処理する」構成が実際に動くかを確かめます。

## ジョブキューとは

Web アプリで「注文を受けたら領収書メールを送る」という処理を考えます。
メール送信は遅く、失敗することもあります。
そこで、その場では「メールを送る」という仕事のメモ（ジョブ）だけを残して、すぐ画面を返します。
メモは別のプログラム（ワーカー）があとで拾い、実行します。
このメモ置き場が**ジョブキュー**です。

```mermaid
flowchart LR
    A["Python アプリ<br/>（ジョブを入れる）"] -- INSERT --> DB[("PostgreSQL<br/>river_job テーブル")]
    B["Go アプリ<br/>（ジョブを入れる）"] -- INSERT --> DB
    DB -- 取り出して実行 --> W["Go ワーカー<br/>（ジョブを処理する）"]
```

## River の特徴

ジョブキューには Redis などの専用サーバーを使うことが多いです。
River はアプリがもともと使っている PostgreSQL の中にジョブを置きます。
そのため、次の2つの良さがあります。

- PostgreSQL があれば動くので、サーバーが増えません。
- アプリのデータと同じトランザクションでジョブを入れられるので、「注文は保存できたのに、メールのジョブだけ消えた」というズレが起きません。

一方で、**ジョブを処理するワーカーは Go でしか書けません**。
Python・Ruby 用のライブラリは「ジョブを入れるだけ」です。
このリポジトリでも、Python はジョブを入れる係、Go は処理する係にしています。

## 確かめたこと

テストはすべて本物の PostgreSQL 18 につないで動かしています。

### Go（ジョブを入れる・処理する）

| # | 確かめたこと | 結果 | テスト |
|---|---|---|---|
| 1 | 注文とジョブを同じトランザクションで入れ、ロールバックすると両方消える | ✅ | `TestTransactionalEnqueue_RollbackLeavesNothing` |
| 2 | コミットするとワーカーが処理し、注文の更新とジョブの完了が同時に確定する | ✅ | `TestTransactionalEnqueue_CommitThenWorked` |
| 3 | 失敗したジョブは自動でリトライされる（2回失敗 → 3回目で成功） | ✅ | `TestRetry_SucceedsOnThirdAttempt` |
| 4 | 最大試行回数を超えると `discarded`（破棄）になる | ✅ | `TestRetry_DiscardedAfterMaxAttempts` |
| 5 | `JobCancel` を返すと、リトライせずに `cancelled` になる | ✅ | `TestCancel_MissingOrder` |
| 6 | `JobSnooze` で後回しにしても、エラーも試行回数も増えない | ✅ | `TestSnooze_WaitsWithoutError` |
| 7 | `ResumableStep` で区切ると、やり直し時に終わったステップを飛ばす | ✅ | `TestResumable_SkipsFinishedSteps` |
| 8 | `UniqueOpts{ByArgs: true}` で、同じ引数のジョブが二重に入らない | ✅ | `TestUnique_ByArgs` |
| 9 | `ScheduledAt` で指定した時刻より前には動かない | ✅ | `TestScheduled_RunsAfterTime` |
| 10 | `PeriodicJobs` で cron のように定期実行できる | ✅ | `TestPeriodic_RunsRepeatedly` |

テストは [go/internal/jobs/jobs_test.go](go/internal/jobs/jobs_test.go) にあります。

### Python（ジョブを入れる）

| # | 確かめたこと | 結果 | テスト |
|---|---|---|---|
| 1 | 注文とジョブを同じトランザクションで入れ、ロールバックすると両方消える | ✅ | `test_rollback_leaves_nothing` |
| 2 | Go のワーカーが読める kind と JSON でジョブが入る | ✅ | `test_commit_inserts_job_that_go_can_read` |
| 3 | 優先度・予定時刻などのオプションを付けられる | ✅ | `test_insert_opts` |
| 4 | `UniqueOpts(by_args=True)` で、同じ引数のジョブが二重に入らない | ✅ | `test_unique_by_args` |
| 5 | 重複判定のキーが Go と一致するか | ❌ 一致しない（[注意点2](#2-go-と-python-で重複判定のキーが違う)） | `test_unique_key_differs_from_go` |
| 6 | `insert_many` でまとめて入れられる | ✅ | `test_insert_many` |
| 7 | asyncio 用の `AsyncClient` で入れられる | ✅（asyncpg のみ） | `test_async_client` |

テストは [python/tests/test_insert.py](python/tests/test_insert.py) にあります。

### Python → Go（端から端まで）

[scripts/e2e.sh](scripts/e2e.sh) で、Python から注文 50 件と領収書ジョブを入れます。
そのあと Go のワーカーで処理し、50 件すべてが `completed` になることを確かめました。

## 速さ

中身が空のジョブで、River そのものの速さを測りました（[go/cmd/bench](go/cmd/bench/main.go)、[python/src/river_py/bench.py](python/src/river_py/bench.py)）。
環境は 4 vCPU の Linux と、Docker の PostgreSQL 18 です。

| 処理 | 件数 | 時間 | 速さ |
|---|---|---|---|
| Go `InsertMany`（まとめて） | 20,000 | 0.35 秒 | 約 58,000 件/秒 |
| Python `insert_many`（まとめて） | 20,000 | 0.90 秒 | 約 22,000 件/秒 |
| Go `Insert`（1件ずつ） | 2,000 | 1.6 秒 | 約 1,200 件/秒 |
| Python `insert`（1件ずつ） | 2,000 | 4〜5 秒 | 約 400〜500 件/秒 |
| Go ワーカー（`MaxWorkers: 100`） | 22,000 | 22 秒 | 約 1,000 件/秒 |
| Go ワーカー（`MaxWorkers: 1000`） | 22,000 | 2.2 秒 | 約 10,000 件/秒 |

分かったことは次の2つです。

- たくさん入れるなら、まとめて入れます。1件ずつより 20〜50 倍速くなります。
- ワーカーの速さは「`MaxWorkers` ÷ 0.1 秒」で頭打ちになります。
  River はジョブを取りに行ったあと 0.1 秒（`FetchCooldown` の既定値）休みます。
  1回に取るのは最大 `MaxWorkers` 件です。
  そのため、100 なら毎秒 1,000 件、1000 なら毎秒 10,000 件で止まります。
  軽いジョブを大量にさばくときは、`MaxWorkers` を大きくするか `FetchCooldown` を短くします。

## 注意点

### 1. PyPI 版の Python クライアントでは重複防止付きの投入が失敗する

PyPI の最新版 `riverqueue` 0.7.0 は 2024 年 8 月から更新されていません。
今の River（Go v0.51）のテーブルに `UniqueOpts` 付きで入れると、次のエラーで失敗します。

```text
psycopg.errors.InvalidColumnReference: there is no unique or exclusion
constraint matching the ON CONFLICT specification
```

River 本体の重複判定の仕組みが変わったのに、PyPI 版がまだ対応していないためです。
GitHub の main ブランチには対応済みのコードがあります。
そこでこのリポジトリでは、そのコミットを直接指定しています（[python/pyproject.toml](python/pyproject.toml)）。

### 2. Go と Python で重複判定のキーが違う

River は「種類 + 引数」などから作ったキーで、同じジョブかどうかを判断します。
ところが Python クライアントは、キーの末尾に `&state=...` を足します。
Go（v0.51）は足しません。
そのため、**同じジョブを Go と Python の両方から入れると、重複として弾かれず2件入ります**。
重複を防ぎたいジョブはどちらか一方の言語からだけ入れるようにします。

### 3. Python クライアントには `sqlalchemy[asyncio]` が必要

同期版の `Client` しか使わなくても、ライブラリが内部で asyncio 用のモジュールを読み込みます。
`sqlalchemy` だけを入れると `greenlet` が無いというエラーになります。

### 4. `AsyncClient` は psycopg では動かず、asyncpg なら動く

`AsyncClient` の `insert_tx` を psycopg（async）で使うと、SQL の構文エラーになります。
ライブラリが INSERT 文を「サーバー側カーソル」で実行しようとするためです。
asyncpg に変えると動きました。

### 5. JSON のキーを言語間でそろえる

Go のワーカーはジョブの引数を JSON から構造体に読み込みます。
Python 側の `to_json()` のキーが Go の `json:"..."` タグと違うと、値が空のまま処理されます。
このリポジトリでは、両方のファイルの先頭にその旨を書いています。

## AWS SQS との使い分け

AWS には、ジョブキューとして使える Amazon SQS があります。
AWS の上で動かすなら SQS で十分な場面も多いです。
それでも River を選ぶ一番の理由は、**DB の更新とジョブの投入を1つのトランザクションにまとめられる**ことです。

SQS は DB とは別のサービスです。
そのため「注文を DB に保存する」と「SQS にメッセージを送る」は、別々に成功したり失敗したりします。
たとえば、注文は保存できたのに送信だけ失敗すると、領収書メールが永遠に送られません。
逆に送信が先に成功して DB の保存が失敗すると、存在しない注文のメールが送られます。
これを防ぐには、いったん DB に「送るべきメッセージ」を書き、別のプログラムが SQS に転送する仕組み（Transactional Outbox パターン）を自分で作る必要があります。
River はジョブ自体が PostgreSQL の行なので、最初からこの問題が起きません。Go のテスト 1・2 で確かめたとおりです。

| 比べること | River | Amazon SQS |
|---|---|---|
| 必要なもの | PostgreSQL だけ | AWS アカウント（マネージドなので運用はほぼ不要） |
| DB 更新と同じトランザクションで入れる | できる | できない（Outbox パターンを自作する） |
| ワーカーを書ける言語 | Go だけ（入れるのは Python・Ruby も可） | AWS SDK のある言語ならどれでも。Lambda でも受けられる |
| 重複を防ぐ | `UniqueOpts`（引数・期間・キュー単位など） | 標準キューは同じメッセージが2回届くことがある。FIFO キューは重複排除 ID で5分間だけ防げる |
| 後で動かす | `ScheduledAt` で好きな時刻 | 最大 15 分まで遅らせられる |
| 定期実行 | `PeriodicJobs` | SQS 単体ではできない（EventBridge Scheduler などと組み合わせる） |
| 失敗したジョブ | `retryable` → `discarded` として DB に残り、SQL で調べられる | 指定回数を超えたらデッドレターキューへ移る |
| 1件の大きさ | PostgreSQL の JSONB に入る大きさ | 最大 1 MiB |
| 処理量 | DB の性能しだい。DB の負荷も増える | 標準キューはほぼ無制限 |

まとめると、次のように使い分けます。

- **River が向いている**：DB が PostgreSQL で、処理量が中くらいまで。DB の更新とジョブを必ずそろえたいとき（注文・決済・会員登録のあとの処理など）。
- **SQS が向いている**：毎秒何万件もの大量処理や、DB の負荷を増やしたくないとき。Lambda など、ほかの AWS サービスにつなぎたいとき。また、ワーカーを Go 以外の言語で書きたいとき。

SQS の数値は [Amazon SQS message quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)（2026 年 12 月時点）によります。

## 動かし方

必要なもの：Docker、Go 1.26 以上、[uv](https://docs.astral.sh/uv/)

```bash
# 1. PostgreSQL を起動する（管理画面も見たいときは --profile ui を付ける）
docker compose up -d

# 2. River とアプリのテーブルを作る
cd go && go run ./cmd/migrate && cd ..

# 3. テストする
(cd go && go test -p 1 ./...)
(cd python && uv run pytest)
./scripts/e2e.sh

# 4. 手で動かす：Python で入れて、Go で処理する
(cd python && uv run enqueue-orders --count 3)
(cd go && go run ./cmd/worker)   # Ctrl+C で止める
```

Go と Python の書き方の対応は [docs/cheatsheet.md](docs/cheatsheet.md) にまとめました。

## ファイル構成

```text
.
├── compose.yaml          PostgreSQL（と管理画面 River UI）
├── go/
│   ├── cmd/migrate/      テーブルを作る
│   ├── cmd/worker/       ジョブを処理し続けるワーカー
│   ├── cmd/enqueue/      Go からジョブを入れる例
│   ├── cmd/bench/        速さを測る
│   └── internal/jobs/    ジョブの定義とテスト
├── python/
│   ├── src/river_py/     Python からジョブを入れるコード
│   └── tests/            Python のテスト
└── scripts/e2e.sh        Python → Go の通しテスト
```

## 使ったバージョン（2026 年 12 月時点）

| もの | バージョン |
|---|---|
| River（Go） | v0.51.2 |
| riverqueue（Python） | GitHub main `8f9cba1`（PyPI 版は 0.7.0） |
| Go | 1.26.6 |
| Python | 3.13 |
| SQLAlchemy | 2.1 |
| PostgreSQL | 18 |
