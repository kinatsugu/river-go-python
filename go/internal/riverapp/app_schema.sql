-- アプリ側のテーブル。River のテーブル（river_job など）は cmd/migrate が作る。
CREATE TABLE IF NOT EXISTS orders (
    id           bigserial PRIMARY KEY,
    item         text        NOT NULL,
    receipt_sent boolean     NOT NULL DEFAULT false,
    created_at   timestamptz NOT NULL DEFAULT now()
);
