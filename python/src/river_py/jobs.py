"""Go 側と同じ kind・同じ JSON の形を持つジョブ引数。

Go の構造体タグ（`json:"order_id"`）と、ここで出す JSON のキーを必ずそろえます。
そろっていないと、Go のワーカーで引数を読み取れません。
"""

import json
from dataclasses import dataclass

from riverqueue import InsertOpts, UniqueOpts


@dataclass
class SendReceiptArgs:
    order_id: int
    kind: str = "send_receipt"

    def to_json(self) -> str:
        return json.dumps({"order_id": self.order_id})


@dataclass
class FlakyArgs:
    fail_times: int
    kind: str = "flaky"

    def to_json(self) -> str:
        return json.dumps({"fail_times": self.fail_times})


@dataclass
class MonthlyReportArgs:
    month: str
    kind: str = "monthly_report"

    def to_json(self) -> str:
        return json.dumps({"month": self.month})

    def insert_opts(self) -> InsertOpts:
        # 同じ月のレポートは1つだけにしたいので、引数で重複を防ぐ。
        return InsertOpts(unique_opts=UniqueOpts(by_args=True))


@dataclass
class NoopArgs:
    n: int
    kind: str = "noop"

    def to_json(self) -> str:
        return json.dumps({"n": self.n})
