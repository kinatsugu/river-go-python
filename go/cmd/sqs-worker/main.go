// sqs-worker は SQS の領収書メッセージを処理し続けます。Python が送ったメッセージもここで処理されます。
// River 版の cmd/worker と比べるためのものです。
//
//	go run ./cmd/sqs-worker                  # Ctrl+C で止まるまで動く
//	go run ./cmd/sqs-worker -exit-when-idle  # メッセージが来なくなったら終わる（E2E 用）
package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
	"github.com/kinatsugu/river-go-python/go/internal/sqsjobs"
)

func main() {
	exitWhenIdle := flag.Bool("exit-when-idle", false, "メッセージが来なくなったら終了する")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, riverapp.DatabaseURL())
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	// AWS_ENDPOINT_URL を設定しておけば、AWS の代わりに AWS Emulator につながる。
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatal(err)
	}
	client := sqs.NewFromConfig(cfg)
	url, err := sqsjobs.EnsureQueue(ctx, client, sqsjobs.ReceiptQueueName, nil)
	if err != nil {
		log.Fatal(err)
	}

	w := &sqsjobs.Worker{Client: client, QueueURL: url, Handler: sqsjobs.SendReceiptHandler(pool), WaitSeconds: 2}
	log.Println("sqs worker started")
	total := 0
	for ctx.Err() == nil {
		n, err := w.PollOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Fatal(err)
		}
		total += n
		// ロングポーリングで2秒待っても1件も来なければ、空になったとみなす。
		if *exitWhenIdle && n == 0 {
			break
		}
	}
	log.Printf("sqs worker stopped (received %d messages)", total)
}
