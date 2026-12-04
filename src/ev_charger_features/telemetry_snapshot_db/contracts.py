"""遥测快照持久化、站点台账与水位线状态契约定义。"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class ArrivalStatus(str, Enum):
    """遥测帧相对于站点事件时间水位线的到达状态。"""

    ON_TIME = "ON_TIME"
    LATE_ACCEPTED = "LATE_ACCEPTED"
    LATE_EXPIRED = "LATE_EXPIRED"


@dataclass(frozen=True)
class StationProfile:
    """高速服务区快充站静态台账信息。"""

    station_id: str
    station_name: str
    corridor_id: str
    km_post: float
    direction: str
    detour_km: float
    total_connectors: int
    rated_power_kw: float
    voltage_v: float
    operator_name: str = "IntercityChargeGrid"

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
            "operator_name": self.operator_name,
        }


@dataclass(frozen=True)
class StoredTelemetrySnapshot:
    """落盘于 SQLite WAL 的规范遥测快照记录。"""

    snapshot_id: int
    station_id: str
    corridor_id: str
    event_ts: int
    ingested_ts: int
    source_schema_version: str
    target_schema_version: str
    available_connectors: int | None
    total_connectors: int | None
    queued_vehicles: int | None
    rated_power_kw: float | None
    live_power_kw: float | None
    ambient_temp_c: float | None
    voltage_v: float
    fault_codes: tuple[str, ...]
    sentinel_missing_fields: tuple[str, ...]
    migration_notes: tuple[str, ...]
    config_hash: str
    frame_digest: str
    arrival_status: ArrivalStatus
    lateness_seconds: int
    watermark_at_ingest: int

    @property
    def is_late(self) -> bool:
        return self.arrival_status is ArrivalStatus.LATE_ACCEPTED

    @property
    def is_accepted_for_window(self) -> bool:
        return self.arrival_status in {ArrivalStatus.ON_TIME, ArrivalStatus.LATE_ACCEPTED}

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "station_id": self.station_id,
            "corridor_id": self.corridor_id,
            "event_ts": self.event_ts,
            "ingested_ts": self.ingested_ts,
            "source_schema_version": self.source_schema_version,
            "target_schema_version": self.target_schema_version,
            "available_connectors": self.available_connectors,
            "total_connectors": self.total_connectors,
            "queued_vehicles": self.queued_vehicles,
            "rated_power_kw": self.rated_power_kw,
            "live_power_kw": self.live_power_kw,
            "ambient_temp_c": self.ambient_temp_c,
            "voltage_v": self.voltage_v,
            "fault_codes": list(self.fault_codes),
            "sentinel_missing_fields": list(self.sentinel_missing_fields),
            "migration_notes": list(self.migration_notes),
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
            "arrival_status": self.arrival_status.value,
            "lateness_seconds": self.lateness_seconds,
            "watermark_at_ingest": self.watermark_at_ingest,
        }


@dataclass(frozen=True)
class WatermarkState:
    """单站遥测事件时间水位线状态。"""

    station_id: str
    watermark_ts: int
    allowed_lateness_seconds: int
    on_time_count: int
    late_accepted_count: int
    late_expired_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "watermark_ts": self.watermark_ts,
            "allowed_lateness_seconds": self.allowed_lateness_seconds,
            "on_time_count": self.on_time_count,
            "late_accepted_count": self.late_accepted_count,
            "late_expired_count": self.late_expired_count,
        }


@dataclass(frozen=True)
class TelemetryIngestReceipt:
    """单条遥测写入回执，记录水位线判定与迟到标注。"""

    snapshot_id: int
    station_id: str
    event_ts: int
    arrival_status: ArrivalStatus
    lateness_seconds: int
    watermark_ts: int
    included_in_window: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "station_id": self.station_id,
            "event_ts": self.event_ts,
            "arrival_status": self.arrival_status.value,
            "lateness_seconds": self.lateness_seconds,
            "watermark_ts": self.watermark_ts,
            "included_in_window": self.included_in_window,
        }


@dataclass(frozen=True)
class TelemetryRetractionRecord:
    """单条错报遥测撤回留痕：快照本体不可变，撤回以追加表记录。"""

    retraction_id: str
    snapshot_id: int
    station_id: str
    frame_digest: str
    reason: str
    retracted_by: str
    retracted_ts: int
    evidence_version: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "retraction_id": self.retraction_id,
            "snapshot_id": self.snapshot_id,
            "station_id": self.station_id,
            "frame_digest": self.frame_digest,
            "reason": self.reason,
            "retracted_by": self.retracted_by,
            "retracted_ts": self.retracted_ts,
            "evidence_version": self.evidence_version,
        }


@dataclass(frozen=True)
class TelemetryRetractionReceipt:
    """一批错报遥测撤回的处理回执，携带最新的证据版本号。"""

    retraction_id: str
    retracted_snapshot_ids: tuple[int, ...]
    already_retracted_snapshot_ids: tuple[int, ...]
    not_found_snapshot_ids: tuple[int, ...]
    unmatched_frame_digests: tuple[str, ...]
    evidence_version: int
    retracted_ts: int
    reason: str
    retracted_by: str

    @property
    def applied_count(self) -> int:
        return len(self.retracted_snapshot_ids)

    def to_dict(self) -> dict[str, Any]:
        return {
            "retraction_id": self.retraction_id,
            "retracted_snapshot_ids": list(self.retracted_snapshot_ids),
            "already_retracted_snapshot_ids": list(self.already_retracted_snapshot_ids),
            "not_found_snapshot_ids": list(self.not_found_snapshot_ids),
            "unmatched_frame_digests": list(self.unmatched_frame_digests),
            "applied_count": self.applied_count,
            "evidence_version": self.evidence_version,
            "retracted_ts": self.retracted_ts,
            "reason": self.reason,
            "retracted_by": self.retracted_by,
        }
