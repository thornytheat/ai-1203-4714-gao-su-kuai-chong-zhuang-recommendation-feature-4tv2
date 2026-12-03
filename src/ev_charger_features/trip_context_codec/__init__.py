"""M1: 高速车主补能上下文解析、空值哨兵三态区分与脏数据隔离门面。"""

from .contracts import (
    DEFAULT_NULL_SENTINELS,
    FieldState,
    QuarantinedTripRecord,
    TriStateField,
    TripBatchSummary,
    TripContext,
    TripParseResult,
)
from .service import (
    TripContextCodec,
    aggregate_valid_metric,
    classify_sentinel_float,
    classify_sentinel_int,
    classify_sentinel_text,
    is_null_sentinel,
)

__all__ = [
    "DEFAULT_NULL_SENTINELS",
    "FieldState",
    "QuarantinedTripRecord",
    "TriStateField",
    "TripBatchSummary",
    "TripContext",
    "TripContextCodec",
    "TripParseResult",
    "aggregate_valid_metric",
    "classify_sentinel_float",
    "classify_sentinel_int",
    "classify_sentinel_text",
    "is_null_sentinel",
]
