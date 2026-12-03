"""快充站精排策略、置信度校准指标、OOD 拒识评估与排序输出契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class OODThresholdConfig:
    """分布外样本检测的标准化特征均值、方差与物理安全门限。"""

    feature_means: dict[str, float] = field(
        default_factory=lambda: {
            "detour_km": 3.5,
            "wait_minutes": 14.0,
            "effective_power_kw": 155.0,
            "ambient_temp_c": 18.0,
            "remaining_range_margin_km": 65.0,
        }
    )
    feature_stds: dict[str, float] = field(
        default_factory=lambda: {
            "detour_km": 3.0,
            "wait_minutes": 12.0,
            "effective_power_kw": 75.0,
            "ambient_temp_c": 14.0,
            "remaining_range_margin_km": 45.0,
        }
    )
    mahalanobis_threshold: float = 4.2
    energy_threshold: float = -0.35
    max_valid_power_kw: float = 650.0
    min_valid_temp_c: float = -45.0
    max_valid_temp_c: float = 65.0


@dataclass(frozen=True)
class RankingPolicyConfig:
    """精排权重、温度校准参数与最小放行置信度配置。"""

    policy_version: str = "rank_policy_2026_12_v1"
    calibration_temperature: float = 1.85
    wait_time_penalty: float = 0.085
    charge_time_penalty: float = 0.055
    detour_km_penalty: float = 0.22
    free_connector_bonus: float = 0.45
    high_power_bonus: float = 0.008
    degrade_fallback_penalty: float = 0.65
    late_telemetry_penalty: float = 0.25
    fault_connector_penalty: float = 0.80
    low_soc_margin_penalty: float = 1.40
    min_release_confidence: float = 0.42
    default_top_k: int = 5
    ood_config: OODThresholdConfig = field(default_factory=OODThresholdConfig)

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "calibration_temperature": self.calibration_temperature,
            "min_release_confidence": self.min_release_confidence,
            "default_top_k": self.default_top_k,
        }


@dataclass(frozen=True)
class OODAssessment:
    """单站分布外检测结论。"""

    is_ood: bool
    mahalanobis_distance: float
    energy_score: float
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "is_ood": self.is_ood,
            "mahalanobis_distance": self.mahalanobis_distance,
            "energy_score": self.energy_score,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class CalibrationReport:
    """温度缩放前后的期望校准误差（ECE）与负对数似然对比。"""

    temperature: float
    raw_ece: float
    calibrated_ece: float
    raw_nll: float
    calibrated_nll: float
    sample_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "temperature": self.temperature,
            "raw_ece": self.raw_ece,
            "calibrated_ece": self.calibrated_ece,
            "raw_nll": self.raw_nll,
            "calibrated_nll": self.calibrated_nll,
            "sample_count": self.sample_count,
        }


@dataclass(frozen=True)
class RankedStationCandidate:
    """精排后的单个快充站推荐条目。"""

    rank: int
    station_id: str
    station_name: str
    corridor_id: str
    distance_along_highway_km: float
    detour_km: float
    remaining_range_margin_km: float
    expected_wait_minutes: float
    effective_power_kw: float
    charge_duration_minutes: float
    total_stop_minutes: float
    raw_utility_logit: float
    uncalibrated_confidence: float
    calibrated_confidence: float
    ood_rejected: bool
    ood_assessment: OODAssessment
    release_allowed: bool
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
            "corridor_id": self.corridor_id,
            "distance_along_highway_km": self.distance_along_highway_km,
            "detour_km": self.detour_km,
            "remaining_range_margin_km": self.remaining_range_margin_km,
            "expected_wait_minutes": self.expected_wait_minutes,
            "effective_power_kw": self.effective_power_kw,
            "charge_duration_minutes": self.charge_duration_minutes,
            "total_stop_minutes": self.total_stop_minutes,
            "raw_utility_logit": self.raw_utility_logit,
            "uncalibrated_confidence": self.uncalibrated_confidence,
            "calibrated_confidence": self.calibrated_confidence,
            "ood_rejected": self.ood_rejected,
            "ood_assessment": self.ood_assessment.to_dict(),
            "release_allowed": self.release_allowed,
            "fallback_used": self.fallback_used,
            "degrade_reason": self.degrade_reason,
            "prior_level": self.prior_level,
            "source_schema_version": self.source_schema_version,
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
            "late_frame_count": self.late_frame_count,
        }


@dataclass(frozen=True)
class RankingResult:
    """一次补能推荐请求的精排完整输出。"""

    request_id: str
    corridor_id: str
    policy_version: str
    calibration_temperature: float
    total_evaluated: int
    released_count: int
    ood_rejected_count: int
    fallback_station_count: int
    late_telemetry_station_count: int
    candidates: tuple[RankedStationCandidate, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "corridor_id": self.corridor_id,
            "policy_version": self.policy_version,
            "calibration_temperature": self.calibration_temperature,
            "total_evaluated": self.total_evaluated,
            "released_count": self.released_count,
            "ood_rejected_count": self.ood_rejected_count,
            "fallback_station_count": self.fallback_station_count,
            "late_telemetry_station_count": self.late_telemetry_station_count,
            "candidates": [cand.to_dict() for cand in self.candidates],
        }
