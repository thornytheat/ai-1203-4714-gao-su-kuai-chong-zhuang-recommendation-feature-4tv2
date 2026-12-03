"""排队等待与快充功率预估器：抗极值溢出 Softmax/LogSumExp 与动态 Padding 批不变推理。"""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from ev_charger_features.offline_prior_backup import (
    ResolvedStationFeatures,
    TelemetrySequencePoint,
)
from ev_charger_features.trip_context_codec import TripContext

from .contracts import (
    PaddedSequenceBatch,
    QueueWaitPrediction,
    SequenceAggregatedState,
    WaitPredictorPolicy,
)

PAD_FEATURE_VECTOR: tuple[float, float, float, float] = (0.0, 0.0, 0.0, 0.0)


def stable_logsumexp(logits: Sequence[float], mask: Sequence[float] | None = None) -> float:
    """减最大值重缩放的数值稳定 LogSumExp，抗 ±500 以上极端输入。"""
    if not logits:
        raise ValueError("logits must not be empty")
    active_vals: list[float] = []
    if mask is None:
        active_vals = [float(val) for val in logits]
    else:
        if len(mask) != len(logits):
            raise ValueError("mask length must match logits length")
        for val, keep_flag in zip(logits, mask):
            if float(keep_flag) > 0.0:
                active_vals.append(float(val))
    if not active_vals:
        return float("-inf")
    max_logit = max(active_vals)
    if not math.isfinite(max_logit):
        raise ValueError("logits must contain finite numbers")
    shifted_sum = sum(math.exp(val - max_logit) for val in active_vals)
    return max_logit + math.log(shifted_sum)


def stable_softmax(logits: Sequence[float], mask: Sequence[float] | None = None) -> tuple[float, ...]:
    """基于减最大值偏移的数值稳定 Softmax，支持显式有效掩码。"""
    if not logits:
        raise ValueError("logits must not be empty")
    if mask is not None and len(mask) != len(logits):
        raise ValueError("mask length must match logits length")
    lse = stable_logsumexp(logits, mask=mask)
    if not math.isfinite(lse):
        return tuple(0.0 for _ in logits)
    probs: list[float] = []
    for idx, val in enumerate(logits):
        if mask is not None and float(mask[idx]) <= 0.0:
            probs.append(0.0)
        else:
            probs.append(math.exp(float(val) - lse))
    norm_total = sum(probs)
    if norm_total <= 0.0:
        return tuple(0.0 for _ in logits)
    return tuple(prob / norm_total for prob in probs)


def build_padded_sequence_batch(
    sequences: Sequence[Sequence[TelemetrySequencePoint]],
) -> PaddedSequenceBatch:
    """将变长站点遥测序列动态补齐到批内最大长度并生成精确有效掩码。"""
    if not sequences:
        return PaddedSequenceBatch(max_seq_len=0, lengths=(), features=(), valid_masks=())
    lengths = tuple(len(seq) for seq in sequences)
    max_len = max(1, max(lengths))
    padded_features: list[tuple[tuple[float, float, float, float], ...]] = []
    padded_masks: list[tuple[float, ...]] = []

    for seq in sequences:
        row_feats: list[tuple[float, float, float, float]] = []
        row_mask: list[float] = []
        for point in seq:
            row_feats.append(
                (
                    float(point.available_ratio),
                    float(point.queued_vehicles),
                    float(point.live_power_kw),
                    float(point.fault_ratio),
                )
            )
            row_mask.append(1.0)
        while len(row_feats) < max_len:
            row_feats.append(PAD_FEATURE_VECTOR)
            row_mask.append(0.0)
        padded_features.append(tuple(row_feats))
        padded_masks.append(tuple(row_mask))

    return PaddedSequenceBatch(
        max_seq_len=max_len,
        lengths=lengths,
        features=tuple(padded_features),
        valid_masks=tuple(padded_masks),
    )


class QueueWaitPredictor:
    """高速快充站排队等待与有效功率预估器，保证单条与拼批推理严格等价。"""

    def __init__(self, policy: WaitPredictorPolicy | None = None) -> None:
        self.policy = policy or WaitPredictorPolicy()

    @classmethod
    def from_policy_dict(cls, raw_policy: Mapping[str, Any]) -> "QueueWaitPredictor":
        policy = WaitPredictorPolicy(
            wait_bucket_midpoints_min=tuple(
                float(item) for item in raw_policy.get("wait_bucket_midpoints_min", (2.5, 10.0, 22.5, 42.5, 75.0))
            ),
            wait_bucket_labels=tuple(
                str(item)
                for item in raw_policy.get("wait_bucket_labels", ("0-5min", "5-15min", "15-30min", "30-60min", "60min+"))
            ),
            power_tier_kw=tuple(
                float(item) for item in raw_policy.get("power_tier_kw", (60.0, 120.0, 180.0, 240.0, 360.0))
            ),
            recency_decay_alpha=float(raw_policy.get("recency_decay_alpha", 0.55)),
        )
        return cls(policy=policy)

    def _aggregate_masked_row(
        self,
        padded_row: Sequence[tuple[float, float, float, float]],
        valid_mask: Sequence[float],
        valid_length: int,
    ) -> SequenceAggregatedState:
        """严格仅对有效掩码位置执行近因注意力加权池化与趋势斜率计算。"""
        if valid_length <= 0:
            return SequenceAggregatedState(
                valid_steps=0,
                weighted_avail_ratio=0.35,
                weighted_queue_len=1.5,
                weighted_live_power_kw=120.0,
                weighted_fault_ratio=0.0,
                queue_trend_slope=0.0,
            )

        attn_logits: list[float] = []
        for step_idx, keep_flag in enumerate(valid_mask):
            if keep_flag > 0.0:
                distance_from_end = (valid_length - 1) - step_idx
                attn_logits.append(-self.policy.recency_decay_alpha * float(distance_from_end))
            else:
                attn_logits.append(-1e9)

        attn_weights = stable_softmax(attn_logits, mask=valid_mask)

        w_avail = 0.0
        w_queue = 0.0
        w_power = 0.0
        w_fault = 0.0
        for vec, weight, keep_flag in zip(padded_row, attn_weights, valid_mask):
            if keep_flag <= 0.0:
                continue
            w_avail += weight * vec[0]
            w_queue += weight * vec[1]
            w_power += weight * vec[2]
            w_fault += weight * vec[3]

        if valid_length >= 2:
            first_queue = padded_row[0][1]
            last_queue = padded_row[valid_length - 1][1]
            queue_slope = (last_queue - first_queue) / float(valid_length - 1)
        else:
            queue_slope = 0.0

        return SequenceAggregatedState(
            valid_steps=valid_length,
            weighted_avail_ratio=w_avail,
            weighted_queue_len=w_queue,
            weighted_live_power_kw=w_power,
            weighted_fault_ratio=w_fault,
            queue_trend_slope=queue_slope,
        )

    def _compute_wait_logits(
        self,
        trip: TripContext,
        station: ResolvedStationFeatures,
        seq_state: SequenceAggregatedState,
    ) -> tuple[float, ...]:
        """基于单样本固定缩放量计算各等待时长桶的原始 logits。"""
        effective_guns = max(1.0, float(station.total_connectors) * (1.0 - seq_state.weighted_fault_ratio))
        free_guns = max(0.0, float(station.available_connectors))
        queue_pressure = (
            0.65 * float(station.queued_vehicles) + 0.35 * seq_state.weighted_queue_len
        ) / effective_guns
        trend_term = max(-1.5, min(2.5, seq_state.queue_trend_slope * 0.45))
        holiday_shift = 0.55 if trip.is_holiday_peak else 0.0
        fallback_shift = 0.35 if station.fallback_used else 0.0

        congestion_index = (
            3.2 * queue_pressure
            - 0.72 * min(4.0, free_guns)
            + 1.15 * (1.0 - seq_state.weighted_avail_ratio)
            + trend_term
            + holiday_shift
            + fallback_shift
        )

        bucket_centers = (-0.8, 0.35, 1.35, 2.45, 3.85)
        bucket_slopes = (-1.4, -0.35, 0.45, 1.15, 1.75)
        clamped_index = max(-2.5, min(6.0, congestion_index))
        logits_list: list[float] = []
        for bucket_idx, (center, slope) in enumerate(zip(bucket_centers, bucket_slopes)):
            diff = clamped_index - center
            if bucket_idx == 0 and diff < 0.0:
                diff = 0.0
            elif bucket_idx == len(bucket_centers) - 1 and diff > 0.0:
                diff = 0.0
            score = 2.2 - 0.85 * (diff * diff) + 0.15 * slope * clamped_index
            logits_list.append(round(score, 8))
        return tuple(logits_list)

    def _compute_power_logits(
        self,
        trip: TripContext,
        station: ResolvedStationFeatures,
        seq_state: SequenceAggregatedState,
    ) -> tuple[float, ...]:
        """基于车桩电压匹配、环境温度与桩群实测负载计算功率档位 logits。"""
        vehicle_v = trip.effective_voltage_v()
        voltage_cap_factor = 1.0 if vehicle_v >= 700.0 and station.voltage_v >= 700.0 else 0.78
        temp_c = float(station.ambient_temp_c)
        cold_derate = 0.72 if temp_c < -5.0 else (0.86 if temp_c < 5.0 else 1.0)
        heat_derate = 0.88 if temp_c > 42.0 else 1.0
        fault_derate = max(0.45, 1.0 - 0.65 * seq_state.weighted_fault_ratio)

        blended_live_kw = 0.6 * float(station.live_power_kw) + 0.4 * seq_state.weighted_live_power_kw
        target_kw = min(
            float(station.rated_power_kw),
            max(30.0, blended_live_kw),
            trip.effective_preferred_power_kw() * 1.25,
        )
        adjusted_target_kw = target_kw * voltage_cap_factor * cold_derate * heat_derate * fault_derate

        logits = tuple(
            round(-((tier_kw - adjusted_target_kw) / 55.0) ** 2, 8)
            for tier_kw in self.policy.power_tier_kw
        )
        return logits

    def _predict_from_state(
        self,
        trip: TripContext,
        station: ResolvedStationFeatures,
        seq_state: SequenceAggregatedState,
    ) -> QueueWaitPrediction:
        wait_logits = self._compute_wait_logits(trip, station, seq_state)
        wait_lse = stable_logsumexp(wait_logits)
        wait_probs = stable_softmax(wait_logits)

        expected_wait = sum(
            prob * midpoint
            for prob, midpoint in zip(wait_probs, self.policy.wait_bucket_midpoints_min)
        )
        if station.available_connectors >= 2.0 and station.queued_vehicles <= 0.1:
            expected_wait *= 0.65

        power_logits = self._compute_power_logits(trip, station, seq_state)
        power_probs = stable_softmax(power_logits)
        expected_power = sum(
            prob * tier_kw
            for prob, tier_kw in zip(power_probs, self.policy.power_tier_kw)
        )
        effective_power = max(25.0, min(float(station.rated_power_kw), expected_power))

        energy_needed = trip.energy_needed_kwh()
        charge_minutes = (energy_needed / effective_power) * 60.0 * 1.12
        total_stop = expected_wait + charge_minutes

        return QueueWaitPrediction(
            station_id=station.station_id,
            expected_wait_minutes=round(expected_wait, 6),
            effective_power_kw=round(effective_power, 6),
            charge_duration_minutes=round(charge_minutes, 6),
            total_stop_minutes=round(total_stop, 6),
            wait_bucket_labels=self.policy.wait_bucket_labels,
            wait_bucket_probs=tuple(round(prob, 8) for prob in wait_probs),
            raw_wait_logits=wait_logits,
            wait_logsumexp=round(wait_lse, 8),
            power_tier_probs=tuple(round(prob, 8) for prob in power_probs),
            raw_power_logits=power_logits,
            sequence_state=seq_state,
        )

    def predict_batch(
        self,
        trip: TripContext,
        stations: Sequence[ResolvedStationFeatures],
    ) -> list[QueueWaitPrediction]:
        """对多站点变长遥测序列执行动态 Padding 拼批推理，严格保持 batch=1 不变性。"""
        if not stations:
            return []
        padded = build_padded_sequence_batch([station.sequence_points for station in stations])
        predictions: list[QueueWaitPrediction] = []
        for idx, station in enumerate(stations):
            seq_state = self._aggregate_masked_row(
                padded.features[idx],
                padded.valid_masks[idx],
                padded.lengths[idx],
            )
            predictions.append(self._predict_from_state(trip, station, seq_state))
        return predictions

    def predict_single(
        self,
        trip: TripContext,
        station: ResolvedStationFeatures,
    ) -> QueueWaitPrediction:
        """单条站点推理，与拼批推理共用同一掩码传播内核。"""
        return self.predict_batch(trip, [station])[0]
