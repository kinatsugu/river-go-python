// enqueue は Go 側からジョブを入れる例です。注文を作り、同じトランザクションで領収書ジョブを入れます。
package main

import (
	"context"
	"flag"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/jobs"
	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
)

func main() {
	item := flag.String("item", "coffee beans", "注文する商品名")
	flag.Parse()

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, riverapp.DatabaseURL())
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	client, err := riverapp.NewClient(pool, nil, 0)
	if err != nil {
		log.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	id, err := jobs.InsertOrder(ctx, tx, client, *item)
	if err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
	log.Printf("order %d created and send_receipt job enqueued", id)
}
