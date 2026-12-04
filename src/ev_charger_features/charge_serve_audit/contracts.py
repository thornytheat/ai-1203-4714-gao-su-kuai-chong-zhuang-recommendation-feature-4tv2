"""快充推荐服务审计回执、站点明细、健康汇总与原子导出清单契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ServeRankAuditItem:
    """回执内单条快充站排序及特征版本血缘记录。"""

    rank: int
    station_id: str
    station_name: str
    calibrated_confidence: float
    expected_wait_minutes: float
    effective_power_kw: float
    release_allowed: bool
    ood_rejected: bool
    ood_reasons: tuple[str, ...]
    fallback_used: bool
    degrade_reason: str
    prior_level: str
    source_schema_version: str
    config_hash: str
    frame_digest: str
    late_frame_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "station_id": self.station_id,
            "station_name": self.station_name,
            "calibrated_confidence": self.calibrated_confidence,
            "expected_wait_minutes": self.expected_wait_minutes,
            "effective_power_kw": self.effective_power_kw,
            "release_allowed": self.release_allowed,
            "ood_rejected": self.ood_rejected,
            "ood_reasons": list(self.ood_reasons),
            "fallback_used": self.fallback_used,
            "degrade_reason": self.degrade_reason,
            "prior_level": self.prior_level,
            "source_schema_version": self.source_schema_version,
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
            "late_frame_count": self.late_frame_count,
        }


@dataclass(frozen=True)
class ServeAuditReceipt:
    """一次推荐请求的不可变审计回执。"""

    receipt_id: str
    request_id: str
    vehicle_id: str
    corridor_id: str
    served_ts: int
    active_schema_version: str
    config_hash: str
    policy_version: str
    feature_snapshot_digest: str
    total_evaluated: int
    released_count: int
    ood_rejected_count: int
    fallback_station_count: int
    late_telemetry_station_count: int
    degrade_reason_counts: dict[str, int]
    trip_sentinel_fields: tuple[str, ...]
    items: tuple[ServeRankAuditItem, ...]
    trip_payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "request_id": self.request_id,
            "vehicle_id": self.vehicle_id,
            "corridor_id": self.corridor_id,
            "served_ts": self.served_ts,
            "active_schema_version": self.active_schema_version,
            "config_hash": self.config_hash,
            "policy_version": self.policy_version,
            "feature_snapshot_digest": self.feature_snapshot_digest,
            "total_evaluated": self.total_evaluated,
            "released_count": self.released_count,
            "ood_rejected_count": self.ood_rejected_count,
            "fallback_station_count": self.fallback_station_count,
            "late_telemetry_station_count": self.late_telemetry_station_count,
            "degrade_reason_counts": dict(self.degrade_reason_counts),
            "trip_sentinel_fields": list(self.trip_sentinel_fields),
            "items": [item.to_dict() for item in self.items],
            "trip_payload": dict(self.trip_payload),
        }


@dataclass(frozen=True)
class AuditHealthSummary:
    """运营策略员视角的服务降级与特征健康看板摘要。"""

    total_receipts: int
    total_candidates_served: int
    total_released_candidates: int
    total_fallback_candidates: int
    total_ood_rejected_candidates: int
    total_late_telemetry_candidates: int
    fallback_ratio: float
    ood_rejection_ratio: float
    degrade_reason_totals: dict[str, int]
    distinct_config_hashes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_receipts": self.total_receipts,
            "total_candidates_served": self.total_candidates_served,
            "total_released_candidates": self.total_released_candidates,
            "total_fallback_candidates": self.total_fallback_candidates,
            "total_ood_rejected_candidates": self.total_ood_rejected_candidates,
            "total_late_telemetry_candidates": self.total_late_telemetry_candidates,
            "fallback_ratio": self.fallback_ratio,
            "ood_rejection_ratio": self.ood_rejection_ratio,
            "degrade_reason_totals": dict(self.degrade_reason_totals),
            "distinct_config_hashes": list(self.distinct_config_hashes),
        }


@dataclass(frozen=True)
class AtomicExportManifest:
    """原子 JSON 快照导出校验清单。"""

    output_path: str
    receipt_count: int
    sha256: str
    byte_size: int
    exported_ts: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "output_path": self.output_path,
            "receipt_count": self.receipt_count,
            "sha256": self.sha256,
            "byte_size": self.byte_size,
            "exported_ts": self.exported_ts,
        }
