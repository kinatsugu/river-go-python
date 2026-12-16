"""Python から入れる速さをざっくり測る。

    uv run python -m river_py.bench --n 20000
"""

import argparse
import time

import sqlalchemy as sa

from river_py.jobs import NoopArgs
from river_py.orders import database_url, make_client


def report(name: str, n: int, seconds: float) -> None:
    print(f"| {name} | {n} | {seconds:.2f}s | {n / seconds:.0f} jobs/s |")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=20000)
    args = parser.parse_args()

    engine = sa.create_engine(database_url())
    client = make_client(engine)
    with engine.begin() as conn:
        conn.execute(sa.text("TRUNCATE river_job"))

    start = time.perf_counter()
    client.insert_many([NoopArgs(n=i) for i in range(args.n)])
    report("Python insert_many", args.n, time.perf_counter() - start)

    single = args.n // 10
    start = time.perf_counter()
    for i in range(single):
        client.insert(NoopArgs(n=i))
    report("Python insert (1件ずつ)", single, time.perf_counter() - start)


if __name__ == "__main__":
    main()
