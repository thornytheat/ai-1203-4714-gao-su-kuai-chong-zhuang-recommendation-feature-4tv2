"""排队等待时长、有效快充功率预测与动态 Padding 批张量契约定义。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class WaitPredictorPolicy:
    """排队桶中心值与功率档位策略参数。"""

    wait_bucket_midpoints_min: tuple[float, ...] = (2.5, 10.0, 22.5, 42.5, 75.0)
    wait_bucket_labels: tuple[str, ...] = ("0-5min", "5-15min", "15-30min", "30-60min", "60min+")
    power_tier_kw: tuple[float, ...] = (60.0, 120.0, 180.0, 240.0, 360.0)
    recency_decay_alpha: float = 0.55

    def to_dict(self) -> dict[str, Any]:
        return {
            "wait_bucket_midpoints_min": list(self.wait_bucket_midpoints_min),
            "wait_bucket_labels": list(self.wait_bucket_labels),
            "power_tier_kw": list(self.power_tier_kw),
            "recency_decay_alpha": self.recency_decay_alpha,
        }


@dataclass(frozen=True)
class PaddedSequenceBatch:
    """动态补齐后的变长遥测序列批次及对应有效掩码。"""

    max_seq_len: int
    lengths: tuple[int, ...]
    features: tuple[tuple[tuple[float, float, float, float], ...], ...]
    valid_masks: tuple[tuple[float, ...], ...]

    @property
    def batch_size(self) -> int:
        return len(self.lengths)


@dataclass(frozen=True)
class SequenceAggregatedState:
    """经掩码传播聚合得到的单站时序状态向量。"""

    valid_steps: int
    weighted_avail_ratio: float
    weighted_queue_len: float
    weighted_live_power_kw: float
    weighted_fault_ratio: float
    queue_trend_slope: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid_steps": self.valid_steps,
            "weighted_avail_ratio": self.weighted_avail_ratio,
            "weighted_queue_len": self.weighted_queue_len,
            "weighted_live_power_kw": self.weighted_live_power_kw,
            "weighted_fault_ratio": self.weighted_fault_ratio,
            "queue_trend_slope": self.queue_trend_slope,
        }


@dataclass(frozen=True)
class QueueWaitPrediction:
    """单站排队等待与快充补能耗时预估输出。"""

    station_id: str
    expected_wait_minutes: float
    effective_power_kw: float
    charge_duration_minutes: float
    total_stop_minutes: float
    wait_bucket_labels: tuple[str, ...]
    wait_bucket_probs: tuple[float, ...]
    raw_wait_logits: tuple[float, ...]
    wait_logsumexp: float
    power_tier_probs: tuple[float, ...]
    raw_power_logits: tuple[float, ...]
    sequence_state: SequenceAggregatedState

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "expected_wait_minutes": self.expected_wait_minutes,
            "effective_power_kw": self.effective_power_kw,
            "charge_duration_minutes": self.charge_duration_minutes,
            "total_stop_minutes": self.total_stop_minutes,
            "wait_bucket_distribution": {
                label: prob
                for label, prob in zip(self.wait_bucket_labels, self.wait_bucket_probs)
            },
            "raw_wait_logits": list(self.raw_wait_logits),
            "wait_logsumexp": self.wait_logsumexp,
            "power_tier_probs": list(self.power_tier_probs),
            "sequence_state": self.sequence_state.to_dict(),
        }
