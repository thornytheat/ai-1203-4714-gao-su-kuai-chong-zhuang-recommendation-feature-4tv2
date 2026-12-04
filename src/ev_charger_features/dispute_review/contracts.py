"""争议复核回执、名次变化、证据等级与名次确认裁定契约定义。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Mapping


class ReviewStatus(str, Enum):
    """争议复核处理状态。"""

    COMPLETED = "COMPLETED"
    STALE_EVIDENCE = "STALE_EVIDENCE"
    ORIGINAL_NOT_FOUND = "ORIGINAL_NOT_FOUND"
    ORIGINAL_PAYLOAD_UNAVAILABLE = "ORIGINAL_PAYLOAD_UNAVAILABLE"


class EvidenceGrade(str, Enum):
    """复核重算后单站证据等级：决定其名次的可信边际。"""

    DIRECT_LIVE = "DIRECT_LIVE"
    STATION_PRIOR = "STATION_PRIOR"
    NEIGHBOR_ONLY = "NEIGHBOR_ONLY"
    CONSERVATIVE = "CONSERVATIVE"


class RankChangeType(str, Enum):
    """单站相对原回执的名次变化类型。"""

    RANK_KEPT = "RANK_KEPT"
    RANK_MOVED_UP = "RANK_MOVED_UP"
    RANK_MOVED_DOWN = "RANK_MOVED_DOWN"
    NEW_ENTRY = "NEW_ENTRY"
    DROPPED_OUT = "DROPPED_OUT"


class RankConfirmation(str, Enum):
    """服务对单个名次的确认裁定。"""

    CONFIRMED = "CONFIRMED"
    UNCERTAIN_ORDER = "UNCERTAIN_ORDER"
    NOT_APPLICABLE = "NOT_APPLICABLE"


class ReviewRerunError(RuntimeError):
    """复核重放原始请求时流水线无法产出有效排序。"""


@dataclass(frozen=True)
class ReviewAdjudicationPolicy:
    """名次确认裁定的 logit 不确定边际配置（按证据等级分档）。"""

    neighbor_prior_logit_margin: float = 0.45
    conservative_prior_logit_margin: float = 0.75

    @classmethod
    def from_policy_dict(cls, raw_policy: Mapping[str, Any]) -> "ReviewAdjudicationPolicy":
        section = raw_policy.get("review_adjudication", {})
        if not isinstance(section, Mapping):
            section = {}
        return cls(
            neighbor_prior_logit_margin=float(
                section.get("neighbor_prior_logit_margin", 0.45)
            ),
            conservative_prior_logit_margin=float(
                section.get("conservative_prior_logit_margin", 0.75)
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "neighbor_prior_logit_margin": self.neighbor_prior_logit_margin,
            "conservative_prior_logit_margin": self.conservative_prior_logit_margin,
        }


@dataclass(frozen=True)
class DisputeRankChange:
    """复核前后单站名次对照与确认裁定明细。"""

    station_id: str
    station_name: str
    original_rank: int | None
    reviewed_rank: int | None
    change_type: RankChangeType
    evidence_grade: EvidenceGrade
    rank_confirmation: RankConfirmation
    logit_margin: float
    contestable_with_ranks: tuple[int, ...]
    reviewed_calibrated_confidence: float | None
    reviewed_degrade_reason: str
    reviewed_prior_level: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "station_name": self.station_name,
            "original_rank": self.original_rank,
            "reviewed_rank": self.reviewed_rank,
            "change_type": self.change_type.value,
            "evidence_grade": self.evidence_grade.value,
            "rank_confirmation": self.rank_confirmation.value,
            "logit_margin": self.logit_margin,
            "contestable_with_ranks": list(self.contestable_with_ranks),
            "reviewed_calibrated_confidence": self.reviewed_calibrated_confidence,
            "reviewed_degrade_reason": self.reviewed_degrade_reason,
            "reviewed_prior_level": self.reviewed_prior_level,
        }


@dataclass(frozen=True)
class DisputeReviewReceipt:
    """一次争议复核的不可变回执：说明推荐排序变化并标注可确认名次。"""

    review_id: str
    dispute_id: str
    original_receipt_id: str
    request_id: str
    corridor_id: str
    reason: str
    reviewed_ts: int
    status: ReviewStatus
    effective: bool
    attempt_count: int
    evidence_version_before: int
    evidence_version_at_commit: int
    withdrawn_snapshot_ids: tuple[int, ...]
    confirmed_ranks: tuple[int, ...]
    uncertain_ranks: tuple[int, ...]
    rank_changes: tuple[DisputeRankChange, ...]
    summary: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "review_id": self.review_id,
            "dispute_id": self.dispute_id,
            "original_receipt_id": self.original_receipt_id,
            "request_id": self.request_id,
            "corridor_id": self.corridor_id,
            "reason": self.reason,
            "reviewed_ts": self.reviewed_ts,
            "status": self.status.value,
            "effective": self.effective,
            "attempt_count": self.attempt_count,
            "evidence_version_before": self.evidence_version_before,
            "evidence_version_at_commit": self.evidence_version_at_commit,
            "withdrawn_snapshot_ids": list(self.withdrawn_snapshot_ids),
            "confirmed_ranks": list(self.confirmed_ranks),
            "uncertain_ranks": list(self.uncertain_ranks),
            "rank_changes": [change.to_dict() for change in self.rank_changes],
            "summary": dict(self.summary),
        }


@dataclass(frozen=True)
class DisputeReviewOutcome:
    """争议复核请求的处理结果（成功、幂等回放或带原因失败）。"""

    accepted: bool
    receipt: DisputeReviewReceipt | None
    idempotent_replay: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "idempotent_replay": self.idempotent_replay,
            "error": self.error,
            "review": self.receipt.to_dict() if self.receipt else None,
        }
