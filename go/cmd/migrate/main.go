// migrate は River とアプリのテーブルを作ります。
package main

import (
	"context"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
)

func main() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, riverapp.DatabaseURL())
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := riverapp.Migrate(ctx, pool); err != nil {
		log.Fatal(err)
	}
	log.Println("migrated")
}
