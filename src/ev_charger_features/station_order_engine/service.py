"""快充站精排引擎：温度缩放置信度校准（降低 ECE）与能量+距离双门禁 OOD 拒识。"""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from ev_charger_features.offline_prior_backup import ResolvedStationFeatures
from ev_charger_features.queue_wait_predictor import QueueWaitPrediction, stable_logsumexp
from ev_charger_features.trip_context_codec import TripContext

from .contracts import (
    CalibrationReport,
    OODAssessment,
    OODThresholdConfig,
    RankedStationCandidate,
    RankingPolicyConfig,
    RankingResult,
)


def _stable_sigmoid(value: float) -> float:
    if value >= 0.0:
        exp_neg = math.exp(-min(value, 500.0))
        return 1.0 / (1.0 + exp_neg)
    exp_pos = math.exp(max(value, -500.0))
    return exp_pos / (1.0 + exp_pos)


def apply_temperature_sigmoid(raw_logit: float, temperature: float) -> float:
    """对单个二分类 logit 施加温度缩放后映射为校准概率。"""
    safe_temp = max(0.05, float(temperature))
    return _stable_sigmoid(float(raw_logit) / safe_temp)


def compute_binary_nll(probs: Sequence[float], labels: Sequence[int]) -> float:
    """计算二分类负对数似然（Log Loss）。"""
    if not probs or len(probs) != len(labels):
        raise ValueError("probs and labels must be non-empty and equal length")
    eps = 1e-12
    total_loss = 0.0
    for prob, label in zip(probs, labels):
        clipped = min(1.0 - eps, max(eps, float(prob)))
        target = 1.0 if int(label) > 0 else 0.0
        total_loss -= target * math.log(clipped) + (1.0 - target) * math.log(1.0 - clipped)
    return total_loss / float(len(probs))


def compute_expected_calibration_error(
    probs: Sequence[float],
    labels: Sequence[int],
    *,
    num_bins: int = 10,
) -> float:
    """计算等宽分桶期望校准误差（ECE）。"""
    if not probs or len(probs) != len(labels):
        raise ValueError("probs and labels must be non-empty and equal length")
    bins = max(2, int(num_bins))
    total_n = len(probs)
    ece_sum = 0.0
    for bin_idx in range(bins):
        low = bin_idx / float(bins)
        high = (bin_idx + 1) / float(bins)
        bucket_indices = [
            idx for idx, prob in enumerate(probs)
            if (low <= prob <= high if bin_idx == bins - 1 else low <= prob < high)
        ]
        if not bucket_indices:
            continue
        avg_conf = sum(float(probs[idx]) for idx in bucket_indices) / float(len(bucket_indices))
        avg_acc = sum(1.0 if int(labels[idx]) > 0 else 0.0 for idx in bucket_indices) / float(len(bucket_indices))
        ece_sum += (len(bucket_indices) / float(total_n)) * abs(avg_acc - avg_conf)
    return round(ece_sum, 6)


def fit_temperature_scaling(
    raw_logits: Sequence[float],
    labels: Sequence[int],
    *,
    num_bins: int = 10,
) -> CalibrationReport:
    """通过两阶段网格细化搜索最小化验证集 NLL，标定温度缩放因子。"""
    if not raw_logits or len(raw_logits) != len(labels):
        raise ValueError("raw_logits and labels must be non-empty and equal length")
    raw_probs = [_stable_sigmoid(logit) for logit in raw_logits]
    raw_nll = compute_binary_nll(raw_probs, labels)
    raw_ece = compute_expected_calibration_error(raw_probs, labels, num_bins=num_bins)

    best_temp = 1.0
    best_nll = raw_nll
    for step in range(5, 81):
        candidate_temp = step * 0.1
        cal_probs = [apply_temperature_sigmoid(logit, candidate_temp) for logit in raw_logits]
        nll = compute_binary_nll(cal_probs, labels)
        if nll < best_nll:
            best_nll = nll
            best_temp = candidate_temp

    refine_low = max(0.15, best_temp - 0.15)
    refine_high = best_temp + 0.15
    for step in range(31):
        candidate_temp = refine_low + (refine_high - refine_low) * (step / 30.0)
        cal_probs = [apply_temperature_sigmoid(logit, candidate_temp) for logit in raw_logits]
        nll = compute_binary_nll(cal_probs, labels)
        if nll < best_nll:
            best_nll = nll
            best_temp = candidate_temp

    final_probs = [apply_temperature_sigmoid(logit, best_temp) for logit in raw_logits]
    cal_ece = compute_expected_calibration_error(final_probs, labels, num_bins=num_bins)
    return CalibrationReport(
        temperature=round(best_temp, 4),
        raw_ece=raw_ece,
        calibrated_ece=cal_ece,
        raw_nll=round(raw_nll, 6),
        calibrated_nll=round(best_nll, 6),
        sample_count=len(raw_logits),
    )


class StationOrderEngine:
    """城际高速快充站精排、置信度校准与 OOD 拒识引擎。"""

    def __init__(self, policy: RankingPolicyConfig | None = None) -> None:
        self.policy = policy or RankingPolicyConfig()

    @classmethod
    def from_policy_dict(cls, raw_cfg: Mapping[str, Any]) -> "StationOrderEngine":
        weights = raw_cfg.get("scoring_weights", {})
        ood_raw = raw_cfg.get("ood_detection", {})
        ood_cfg = OODThresholdConfig(
            feature_means={str(key): float(val) for key, val in ood_raw.get("feature_means", {}).items()}
            or OODThresholdConfig().feature_means,
            feature_stds={str(key): float(val) for key, val in ood_raw.get("feature_stds", {}).items()}
            or OODThresholdConfig().feature_stds,
            mahalanobis_threshold=float(ood_raw.get("mahalanobis_threshold", 4.2)),
            energy_threshold=float(ood_raw.get("energy_threshold", -0.35)),
            max_valid_power_kw=float(ood_raw.get("max_valid_power_kw", 650.0)),
            min_valid_temp_c=float(ood_raw.get("min_valid_temp_c", -45.0)),
            max_valid_temp_c=float(ood_raw.get("max_valid_temp_c", 65.0)),
        )
        policy = RankingPolicyConfig(
            policy_version=str(raw_cfg.get("policy_version", "rank_policy_2026_12_v1")),
            calibration_temperature=float(raw_cfg.get("calibration_temperature", 1.85)),
            wait_time_penalty=float(weights.get("wait_time_penalty", 0.085)),
            charge_time_penalty=float(weights.get("charge_time_penalty", 0.055)),
            detour_km_penalty=float(weights.get("detour_km_penalty", 0.22)),
            free_connector_bonus=float(weights.get("free_connector_bonus", 0.45)),
            high_power_bonus=float(weights.get("high_power_bonus", 0.008)),
            degrade_fallback_penalty=float(weights.get("degrade_fallback_penalty", 0.65)),
            late_telemetry_penalty=float(weights.get("late_telemetry_penalty", 0.25)),
            fault_connector_penalty=float(weights.get("fault_connector_penalty", 0.80)),
            low_soc_margin_penalty=float(weights.get("low_soc_margin_penalty", 1.40)),
            min_release_confidence=float(raw_cfg.get("min_release_confidence", 0.42)),
            default_top_k=int(raw_cfg.get("default_top_k", 5)),
            ood_config=ood_cfg,
        )
        return cls(policy=policy)

    def _distance_along_highway(self, trip: TripContext, station: ResolvedStationFeatures) -> float:
        delta = float(station.km_post) - float(trip.current_km_post)
        if trip.direction == "DOWNBOUND":
            delta = -delta
        elif trip.direction == "BOTH":
            delta = abs(delta)
        return round(delta, 3)

    def assess_ood(
        self,
        station: ResolvedStationFeatures,
        prediction: QueueWaitPrediction,
        *,
        distance_along_km: float,
        remaining_range_margin_km: float,
    ) -> OODAssessment:
        """通过物理越界、对角马氏距离与能量分联合检测分布外样本。"""
        cfg = self.policy.ood_config
        reasons: list[str] = []

        if station.live_power_kw > cfg.max_valid_power_kw or station.rated_power_kw > cfg.max_valid_power_kw:
            reasons.append("power_exceeds_physical_limit")
        if station.live_power_kw < 0.0 or station.detour_km < 0.0:
            reasons.append("negative_physical_metric")
        if station.ambient_temp_c < cfg.min_valid_temp_c or station.ambient_temp_c > cfg.max_valid_temp_c:
            reasons.append("ambient_temp_out_of_domain")
        if distance_along_km < -10.0:
            reasons.append("station_behind_vehicle_direction")
        if station.queued_vehicles > max(25.0, float(station.total_connectors) * 4.0):
            reasons.append("extreme_queue_outlier")

        observed_map = {
            "detour_km": float(station.detour_km),
            "wait_minutes": float(prediction.expected_wait_minutes),
            "effective_power_kw": float(prediction.effective_power_kw),
            "ambient_temp_c": float(station.ambient_temp_c),
            "remaining_range_margin_km": float(remaining_range_margin_km),
        }
        sq_sum = 0.0
        for feat_name, mean_val in cfg.feature_means.items():
            std_val = max(1e-3, cfg.feature_stds.get(feat_name, 1.0))
            z_val = (observed_map.get(feat_name, mean_val) - mean_val) / std_val
            sq_sum += z_val * z_val
        mahalanobis = math.sqrt(sq_sum)
        if mahalanobis > cfg.mahalanobis_threshold:
            reasons.append(f"mahalanobis_gt_{cfg.mahalanobis_threshold:.1f}")

        temp = max(0.05, self.policy.calibration_temperature)
        scaled_wait_logits = [val / temp for val in prediction.raw_wait_logits]
        energy_score = -temp * stable_logsumexp(scaled_wait_logits)
        if energy_score > cfg.energy_threshold:
            reasons.append(f"high_energy_ood:{energy_score:.3f}")

        return OODAssessment(
            is_ood=bool(reasons),
            mahalanobis_distance=round(mahalanobis, 4),
            energy_score=round(energy_score, 4),
            reasons=tuple(reasons),
        )

    def rank_stations(
        self,
        trip: TripContext,
        stations: Sequence[ResolvedStationFeatures],
        predictions: Sequence[QueueWaitPrediction],
        *,
        top_k: int | None = None,
    ) -> RankingResult:
        """综合补能耗时、续航余量、遥测降级与 OOD 门禁生成有序快充站清单。"""
        if len(stations) != len(predictions):
            raise ValueError("stations and predictions length mismatch")
        limit_k = self.policy.default_top_k if top_k is None else max(1, int(top_k))
        remaining_range = trip.estimated_remaining_range_km()
        scored_rows: list[tuple[tuple[int, float, str], RankedStationCandidate]] = []

        for station, pred in zip(stations, predictions):
            dist_along = self._distance_along_highway(trip, station)
            total_drive_km = max(0.0, dist_along) + float(station.detour_km)
            range_margin = round(remaining_range - total_drive_km, 2)

            fault_ratio = min(1.0, len(station.fault_codes) / float(max(1, station.total_connectors)))
            low_margin_pen = self.policy.low_soc_margin_penalty if range_margin < 20.0 else 0.0
            unreachable_pen = 3.5 if range_margin < 0.0 else 0.0
            detour_excess_pen = (
                1.2 * (station.detour_km - trip.effective_max_detour_km())
                if station.detour_km > trip.effective_max_detour_km()
                else 0.0
            )

            raw_logit = (
                3.20
                - self.policy.wait_time_penalty * pred.expected_wait_minutes
                - self.policy.charge_time_penalty * pred.charge_duration_minutes
                - self.policy.detour_km_penalty * station.detour_km
                - 0.008 * max(0.0, dist_along)
                + self.policy.free_connector_bonus * min(4.0, station.available_connectors)
                + self.policy.high_power_bonus * pred.effective_power_kw
                - (self.policy.degrade_fallback_penalty if station.fallback_used else 0.0)
                - (self.policy.late_telemetry_penalty if station.late_frame_count > 0 else 0.0)
                - self.policy.fault_connector_penalty * fault_ratio
                - low_margin_pen
                - unreachable_pen
                - detour_excess_pen
            )
            uncal_conf = round(_stable_sigmoid(raw_logit), 6)
            cal_conf = round(apply_temperature_sigmoid(raw_logit, self.policy.calibration_temperature), 6)

            ood = self.assess_ood(
                station,
                pred,
                distance_along_km=dist_along,
                remaining_range_margin_km=range_margin,
            )
            if ood.is_ood:
                cal_conf = round(min(cal_conf, 0.15), 6)

            release_allowed = (
                (not ood.is_ood)
                and range_margin >= 0.0
                and cal_conf >= self.policy.min_release_confidence
            )

            sort_key = (
                0 if release_allowed else (1 if not ood.is_ood else 2),
                -cal_conf,
                station.station_id,
            )
            candidate = RankedStationCandidate(
                rank=0,
                station_id=station.station_id,
                station_name=station.station_name,
                corridor_id=station.corridor_id,
                distance_along_highway_km=dist_along,
                detour_km=station.detour_km,
                remaining_range_margin_km=range_margin,
                expected_wait_minutes=pred.expected_wait_minutes,
                effective_power_kw=pred.effective_power_kw,
                charge_duration_minutes=pred.charge_duration_minutes,
                total_stop_minutes=pred.total_stop_minutes,
                raw_utility_logit=round(raw_logit, 6),
                uncalibrated_confidence=uncal_conf,
                calibrated_confidence=cal_conf,
                ood_rejected=ood.is_ood,
                ood_assessment=ood,
                release_allowed=release_allowed,
                fallback_used=station.fallback_used,
                degrade_reason=station.degrade_reason.value,
                prior_level=station.prior_level.value,
                source_schema_version=station.source_schema_version,
                config_hash=station.config_hash,
                frame_digest=station.frame_digest,
                late_frame_count=station.late_frame_count,
            )
            scored_rows.append((sort_key, candidate))

        scored_rows.sort(key=lambda pair: pair[0])
        top_rows = scored_rows[:limit_k]

        ranked_candidates: list[RankedStationCandidate] = []
        for rank_idx, (_, cand) in enumerate(top_rows, start=1):
            ranked_candidates.append(
                RankedStationCandidate(
                    rank=rank_idx,
                    station_id=cand.station_id,
                    station_name=cand.station_name,
                    corridor_id=cand.corridor_id,
                    distance_along_highway_km=cand.distance_along_highway_km,
                    detour_km=cand.detour_km,
                    remaining_range_margin_km=cand.remaining_range_margin_km,
                    expected_wait_minutes=cand.expected_wait_minutes,
                    effective_power_kw=cand.effective_power_kw,
                    charge_duration_minutes=cand.charge_duration_minutes,
                    total_stop_minutes=cand.total_stop_minutes,
                    raw_utility_logit=cand.raw_utility_logit,
                    uncalibrated_confidence=cand.uncalibrated_confidence,
                    calibrated_confidence=cand.calibrated_confidence,
                    ood_rejected=cand.ood_rejected,
                    ood_assessment=cand.ood_assessment,
                    release_allowed=cand.release_allowed,
                    fallback_used=cand.fallback_used,
                    degrade_reason=cand.degrade_reason,
                    prior_level=cand.prior_level,
                    source_schema_version=cand.source_schema_version,
                    config_hash=cand.config_hash,
                    frame_digest=cand.frame_digest,
                    late_frame_count=cand.late_frame_count,
                )
            )

        return RankingResult(
            request_id=trip.request_id,
            corridor_id=trip.corridor_id,
            policy_version=self.policy.policy_version,
            calibration_temperature=self.policy.calibration_temperature,
            total_evaluated=len(stations),
            released_count=sum(1 for item in ranked_candidates if item.release_allowed),
            ood_rejected_count=sum(1 for item in ranked_candidates if item.ood_rejected),
            fallback_station_count=sum(1 for item in ranked_candidates if item.fallback_used),
            late_telemetry_station_count=sum(1 for item in ranked_candidates if item.late_frame_count > 0),
            candidates=tuple(ranked_candidates),
        )
