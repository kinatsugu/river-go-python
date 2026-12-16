"""テスト共通の準備。

テーブル（river_job, orders）は Go の `go run ./cmd/migrate` で作っておきます。
River のスキーマは Go 側が持ち主なので、Python からはマイグレーションしません。
"""

import pytest
import sqlalchemy as sa

from river_py.orders import database_url


@pytest.fixture(scope="session")
def engine() -> sa.Engine:
    return sa.create_engine(database_url())


@pytest.fixture(autouse=True)
def clean(engine: sa.Engine) -> None:
    with engine.begin() as conn:
        conn.execute(sa.text("TRUNCATE river_job, orders RESTART IDENTITY"))
