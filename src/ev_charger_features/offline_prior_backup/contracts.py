"""断流兜底先验估计、降级原因码与站点解析特征契约定义。"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class DegradeReasonCode(str, Enum):
    """站点遥测特征健康与降级原因码。"""

    LIVE_OK = "LIVE_OK"
    LIVE_WITH_LATE_FRAME = "LIVE_WITH_LATE_FRAME"
    TELEMETRY_MISSING = "TELEMETRY_MISSING"
    TELEMETRY_STALE = "TELEMETRY_STALE"
    TELEMETRY_PARTIAL_SENTINEL = "TELEMETRY_PARTIAL_SENTINEL"


class PriorLevel(str, Enum):
    """先验回退层级：同站同时段 -> 同走廊同时段 -> 同站全时段 -> 全局保守兜底。"""

    NONE = "NONE"
    STATION_HOUR_PRIOR = "STATION_HOUR_PRIOR"
    CORRIDOR_HOUR_PRIOR = "CORRIDOR_HOUR_PRIOR"
    STATION_ALL_HOUR_PRIOR = "STATION_ALL_HOUR_PRIOR"
    GLOBAL_CONSERVATIVE_PRIOR = "GLOBAL_CONSERVATIVE_PRIOR"


@dataclass(frozen=True)
class TelemetrySequencePoint:
    """用于下游排队预测器的单步历史序列点。"""

    event_ts: int
    available_ratio: float
    queued_vehicles: float
    live_power_kw: float
    fault_ratio: float
    is_late_frame: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_ts": self.event_ts,
            "available_ratio": self.available_ratio,
            "queued_vehicles": self.queued_vehicles,
            "live_power_kw": self.live_power_kw,
            "fault_ratio": self.fault_ratio,
            "is_late_frame": self.is_late_frame,
        }


@dataclass(frozen=True)
class HistoricalPriorEstimate:
    """严格基于 event_ts < as_of_ts 历史时间窗计算的时段先验统计。"""

    station_id: str
    corridor_id: str
    target_hour: int
    prior_level: PriorLevel
    cutoff_ts: int
    sample_count: int
    expected_available_connectors: float
    expected_queued_vehicles: float
    expected_live_power_kw: float
    expected_ambient_temp_c: float
    max_observed_event_ts: int | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "corridor_id": self.corridor_id,
            "target_hour": self.target_hour,
            "prior_level": self.prior_level.value,
            "cutoff_ts": self.cutoff_ts,
            "sample_count": self.sample_count,
            "expected_available_connectors": self.expected_available_connectors,
            "expected_queued_vehicles": self.expected_queued_vehicles,
            "expected_live_power_kw": self.expected_live_power_kw,
            "expected_ambient_temp_c": self.expected_ambient_temp_c,
            "max_observed_event_ts": self.max_observed_event_ts,
        }


@dataclass(frozen=True)
class ResolvedStationFeatures:
    """经过实时校验或历史先验兜底补全后的站点完整在线特征包。"""

    station_id: str
    station_name: str
    corridor_id: str
    km_post: float
    direction: str
    detour_km: float
    total_connectors: int
    rated_power_kw: float
    voltage_v: float
    available_connectors: float
    queued_vehicles: float
    live_power_kw: float
    ambient_temp_c: float
    fault_codes: tuple[str, ...]
    fallback_used: bool
    degrade_reason: DegradeReasonCode
    prior_level: PriorLevel
    prior_sample_count: int
    prior_cutoff_ts: int
    latest_event_ts: int | None
    telemetry_age_seconds: int | None
    source_schema_version: str
    config_hash: str
    frame_digest: str
    late_frame_count: int
    sequence_points: tuple[TelemetrySequencePoint, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "station_name": self.station_name,
            "corridor_id": self.corridor_id,
            "km_post": self.km_post,
            "direction": self.direction,
            "detour_km": self.detour_km,
            "total_connectors": self.total_connectors,
            "rated_power_kw": self.rated_power_kw,
            "voltage_v": self.voltage_v,
            "available_connectors": self.available_connectors,
            "queued_vehicles": self.queued_vehicles,
            "live_power_kw": self.live_power_kw,
            "ambient_temp_c": self.ambient_temp_c,
            "fault_codes": list(self.fault_codes),
            "fallback_used": self.fallback_used,
            "degrade_reason": self.degrade_reason.value,
            "prior_level": self.prior_level.value,
            "prior_sample_count": self.prior_sample_count,
            "prior_cutoff_ts": self.prior_cutoff_ts,
            "latest_event_ts": self.latest_event_ts,
            "telemetry_age_seconds": self.telemetry_age_seconds,
            "source_schema_version": self.source_schema_version,
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
            "late_frame_count": self.late_frame_count,
            "sequence_length": len(self.sequence_points),
        }
