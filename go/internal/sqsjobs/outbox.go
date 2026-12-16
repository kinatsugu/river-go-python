package sqsjobs

import (
	"context"
	"encoding/json"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/jobs"
)

// Transactional Outbox パターン。
//
// SQS は DB とは別のサービスなので、「注文を保存する」と「メッセージを送る」を1つのトランザクションにできません。
// そこで、送るべきメッセージをいったん DB の表（sqs_outbox）に書きます。注文と同じトランザクションです。
// 別の処理（RelayOutbox）がこの表を読んで SQS に送り、送れた行を消します。
// River では、この仕組みがはじめから入っている（ジョブ自体が DB の行）と言えます。

const outboxSchema = `
CREATE TABLE IF NOT EXISTS sqs_outbox (
    id         bigserial   PRIMARY KEY,
    queue_url  text        NOT NULL,
    body       jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
)`

// MigrateOutbox は sqs_outbox の表を作ります。
func MigrateOutbox(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, outboxSchema)
	return err
}

// CreateOrderWithOutbox は、注文と「送るべき領収書メッセージ」を同じトランザクションで書きます。
func CreateOrderWithOutbox(ctx context.Context, tx pgx.Tx, queueURL, item string) (int64, error) {
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO orders (item) VALUES ($1) RETURNING id`, item).Scan(&id); err != nil {
		return 0, err
	}
	body, err := json.Marshal(jobs.SendReceiptArgs{OrderID: id})
	if err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO sqs_outbox (queue_url, body) VALUES ($1, $2)`, queueURL, body); err != nil {
		return 0, err
	}
	return id, nil
}

// RelayOutbox は sqs_outbox の行を SQS に送り、送れた行を消します。送った件数を返します。
// 送ったあと行を消す前に落ちると、次の実行で同じメッセージをもう一度送ります（少なくとも1回）。
func RelayOutbox(ctx context.Context, pool *pgxpool.Pool, c *sqs.Client) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// 複数のリレーが同時に動いても同じ行を取り合わないよう、ロック中の行は飛ばす。
	rows, err := tx.Query(ctx, `SELECT id, queue_url, body::text FROM sqs_outbox ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return 0, err
	}
	type row struct {
		id             int64
		queueURL, body string
	}
	var batch []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.queueURL, &r.body); err != nil {
			return 0, err
		}
		batch = append(batch, r)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, r := range batch {
		if _, err := c.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(r.queueURL), MessageBody: aws.String(r.body)}); err != nil {
			return 0, err // 送れなかった行は残る（ロールバック）。次の実行でまた送る。
		}
		if _, err := tx.Exec(ctx, `DELETE FROM sqs_outbox WHERE id = $1`, r.id); err != nil {
			return 0, err
		}
	}
	return len(batch), tx.Commit(ctx)
}
