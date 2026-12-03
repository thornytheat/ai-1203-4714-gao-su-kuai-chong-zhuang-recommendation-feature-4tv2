"""高速补能请求上下文数据契约与三态字段定义。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

DEFAULT_NULL_SENTINELS: frozenset[str] = frozenset(
    {
        "",
        "-",
        "--",
        "n/a",
        "na",
        "null",
        "none",
        "nil",
        "nan",
        "未知",
        "缺失",
        "暂无",
        "unknown",
    }
)


class FieldState(str, Enum):
    """字段值三态分类：有效值、明确空值哨兵、格式或边界非法。"""

    VALID = "VALID"
    MISSING = "MISSING"
    INVALID = "INVALID"


@dataclass(frozen=True)
class TriStateField:
    """带原始输入与解析原因的三态字段容器。"""

    name: str
    state: FieldState
    value: Any = None
    raw_value: Any = None
    reason: str = ""

    @property
    def is_valid(self) -> bool:
        return self.state is FieldState.VALID

    @property
    def is_missing(self) -> bool:
        return self.state is FieldState.MISSING

    @property
    def is_invalid(self) -> bool:
        return self.state is FieldState.INVALID

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "state": self.state.value,
            "value": self.value,
            "raw_value": self.raw_value,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class TripContext:
    """通过校验的高速车主补能查询上下文。"""

    request_id: str
    vehicle_id: str
    corridor_id: str
    current_km_post: float
    direction: str
    query_ts: int
    soc_pct: TriStateField
    target_soc_pct: TriStateField
    battery_kwh: TriStateField
    vehicle_voltage_v: TriStateField
    preferred_power_kw: TriStateField
    max_detour_km: TriStateField
    ambient_temp_c: TriStateField
    is_holiday_peak: bool = False
    sentinel_fields: tuple[str, ...] = field(default_factory=tuple)
    invalid_optional_fields: tuple[str, ...] = field(default_factory=tuple)

    def effective_soc_pct(self, fallback: float = 25.0) -> float:
        if self.soc_pct.is_valid and self.soc_pct.value is not None:
            return float(self.soc_pct.value)
        return fallback

    def effective_target_soc_pct(self, fallback: float = 80.0) -> float:
        if self.target_soc_pct.is_valid and self.target_soc_pct.value is not None:
            return float(self.target_soc_pct.value)
        return fallback

    def effective_battery_kwh(self, fallback: float = 75.0) -> float:
        if self.battery_kwh.is_valid and self.battery_kwh.value is not None:
            return float(self.battery_kwh.value)
        return fallback

    def effective_voltage_v(self, fallback: float = 400.0) -> float:
        if self.vehicle_voltage_v.is_valid and self.vehicle_voltage_v.value is not None:
            return float(self.vehicle_voltage_v.value)
        return fallback

    def effective_preferred_power_kw(self, fallback: float = 120.0) -> float:
        if self.preferred_power_kw.is_valid and self.preferred_power_kw.value is not None:
            return float(self.preferred_power_kw.value)
        return fallback

    def effective_max_detour_km(self, fallback: float = 6.0) -> float:
        if self.max_detour_km.is_valid and self.max_detour_km.value is not None:
            return float(self.max_detour_km.value)
        return fallback

    def effective_ambient_temp_c(self, fallback: float = 20.0) -> float:
        if self.ambient_temp_c.is_valid and self.ambient_temp_c.value is not None:
            return float(self.ambient_temp_c.value)
        return fallback

    def energy_needed_kwh(self) -> float:
        delta_pct = max(5.0, self.effective_target_soc_pct() - self.effective_soc_pct())
        return round(self.effective_battery_kwh() * (delta_pct / 100.0), 3)

    def estimated_remaining_range_km(self) -> float:
        usable_kwh = self.effective_battery_kwh() * (self.effective_soc_pct() / 100.0)
        temp_c = self.effective_ambient_temp_c()
        cold_factor = 0.78 if temp_c <= 0.0 else (0.90 if temp_c < 10.0 else 1.0)
        kwh_per_100km = 18.5 / cold_factor
        return round((usable_kwh / kwh_per_100km) * 100.0, 2)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "vehicle_id": self.vehicle_id,
            "corridor_id": self.corridor_id,
            "current_km_post": self.current_km_post,
            "direction": self.direction,
            "query_ts": self.query_ts,
            "soc_pct": self.soc_pct.to_dict(),
            "target_soc_pct": self.target_soc_pct.to_dict(),
            "battery_kwh": self.battery_kwh.to_dict(),
            "vehicle_voltage_v": self.vehicle_voltage_v.to_dict(),
            "preferred_power_kw": self.preferred_power_kw.to_dict(),
            "max_detour_km": self.max_detour_km.to_dict(),
            "ambient_temp_c": self.ambient_temp_c.to_dict(),
            "is_holiday_peak": self.is_holiday_peak,
            "sentinel_fields": list(self.sentinel_fields),
            "invalid_optional_fields": list(self.invalid_optional_fields),
            "energy_needed_kwh": self.energy_needed_kwh(),
            "estimated_remaining_range_km": self.estimated_remaining_range_km(),
        }


@dataclass(frozen=True)
class QuarantinedTripRecord:
    """因关键字段缺失、超范围或类型破坏而被隔离的脏请求记录。"""

    request_id: str
    reasons: tuple[str, ...]
    raw_payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "reasons": list(self.reasons),
            "raw_payload": dict(self.raw_payload),
        }


@dataclass(frozen=True)
class TripParseResult:
    """单条补能请求解析回执。"""

    context: TripContext | None
    quarantined: QuarantinedTripRecord | None

    @property
    def accepted(self) -> bool:
        return self.context is not None and self.quarantined is None


@dataclass(frozen=True)
class TripBatchSummary:
    """批量补能请求解析与三态聚合统计汇总。"""

    total_records: int
    accepted_count: int
    quarantined_count: int
    sentinel_field_hits: dict[str, int]
    valid_soc_count: int
    mean_valid_soc_pct: float | None
    sum_valid_battery_kwh: float
    valid_battery_count: int
    contexts: tuple[TripContext, ...]
    quarantined: tuple[QuarantinedTripRecord, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_records": self.total_records,
            "accepted_count": self.accepted_count,
            "quarantined_count": self.quarantined_count,
            "sentinel_field_hits": dict(self.sentinel_field_hits),
            "valid_soc_count": self.valid_soc_count,
            "mean_valid_soc_pct": self.mean_valid_soc_pct,
            "sum_valid_battery_kwh": self.sum_valid_battery_kwh,
            "valid_battery_count": self.valid_battery_count,
        }
