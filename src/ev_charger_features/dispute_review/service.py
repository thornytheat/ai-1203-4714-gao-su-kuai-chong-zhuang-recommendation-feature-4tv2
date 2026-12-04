"""争议复核服务：错报遥测撤回后的排序重算、名次确认裁定与幂等回执持久化。"""

from __future__ import annotations

from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Mapping, Sequence

from ev_charger_features.charge_serve_audit import ChargeServeAuditStore, ServeAuditReceipt
from ev_charger_features.station_order_engine import RankingResult
from ev_charger_features.telemetry_snapshot_db import TelemetrySnapshotDB

from .contracts import (
    DisputeRankChange,
    DisputeReviewOutcome,
    DisputeReviewReceipt,
    EvidenceGrade,
    RankChangeType,
    RankConfirmation,
    ReviewAdjudicationPolicy,
    ReviewRerunError,
    ReviewStatus,
)

# 各先验层级与证据等级的映射：邻站历史（走廊同时段）与全局保守值属于弱证据。
_STATION_PRIOR_LEVELS = frozenset({"STATION_HOUR_PRIOR", "STATION_ALL_HOUR_PRIOR"})


def classify_evidence_grade(*, fallback_used: bool, prior_level: str) -> EvidenceGrade:
    """按候选站特征来源划分证据等级。"""
    if not fallback_used:
        return EvidenceGrade.DIRECT_LIVE
    if prior_level in _STATION_PRIOR_LEVELS:
        return EvidenceGrade.STATION_PRIOR
    if prior_level == "CORRIDOR_HOUR_PRIOR":
        return EvidenceGrade.NEIGHBOR_ONLY
    return EvidenceGrade.CONSERVATIVE


def margin_for_grade(grade: EvidenceGrade, policy: ReviewAdjudicationPolicy) -> float:
    """证据等级对应的效用 logit 不确定边际；证据齐全（直连/本站历史）边际为零。"""
    if grade is EvidenceGrade.NEIGHBOR_ONLY:
        return float(policy.neighbor_prior_logit_margin)
    if grade is EvidenceGrade.CONSERVATIVE:
        return float(policy.conservative_prior_logit_margin)
    return 0.0


def adjudicate_review(
    original: ServeAuditReceipt,
    ranking: RankingResult,
    policy: ReviewAdjudicationPolicy,
) -> tuple[tuple[DisputeRankChange, ...], tuple[int, ...], tuple[int, ...], dict[str, int]]:
    """对照原回执与复核重排结果，逐站说明名次变化并裁定可确认名次。

    裁定规则：只剩邻站历史或全局保守值的候选带不确定边际；相邻两名次的
    logit 间距不超过两者边际之和时，该对名次可能互换，双双标记为
    UNCERTAIN_ORDER；其余名次保持 CONFIRMED，绝不整组搁置。
    """
    original_ranks = {item.station_id: item.rank for item in original.items}
    original_items = {item.station_id: item for item in original.items}

    grades: dict[int, EvidenceGrade] = {}
    margins: dict[int, float] = {}
    logits: dict[int, float] = {}
    for cand in ranking.candidates:
        grade = classify_evidence_grade(fallback_used=cand.fallback_used, prior_level=cand.prior_level)
        grades[cand.rank] = grade
        margins[cand.rank] = margin_for_grade(grade, policy)
        logits[cand.rank] = float(cand.raw_utility_logit)

    contestable: dict[int, set[int]] = {}
    ordered_ranks = sorted(logits)
    for left_rank, right_rank in zip(ordered_ranks, ordered_ranks[1:]):
        combined_margin = margins[left_rank] + margins[right_rank]
        if combined_margin <= 0.0:
            continue
        gap = abs(logits[left_rank] - logits[right_rank])
        if gap <= combined_margin + 1e-9:
            contestable.setdefault(left_rank, set()).add(right_rank)
            contestable.setdefault(right_rank, set()).add(left_rank)

    changes: list[DisputeRankChange] = []
    reviewed_station_ids: set[str] = set()
    for cand in ranking.candidates:
        reviewed_station_ids.add(cand.station_id)
        original_rank = original_ranks.get(cand.station_id)
        if original_rank is None:
            change_type = RankChangeType.NEW_ENTRY
        elif cand.rank < original_rank:
            change_type = RankChangeType.RANK_MOVED_UP
        elif cand.rank > original_rank:
            change_type = RankChangeType.RANK_MOVED_DOWN
        else:
            change_type = RankChangeType.RANK_KEPT
        contested_with = tuple(sorted(contestable.get(cand.rank, ())))
        changes.append(
            DisputeRankChange(
                station_id=cand.station_id,
                station_name=cand.station_name,
                original_rank=original_rank,
                reviewed_rank=cand.rank,
                change_type=change_type,
                evidence_grade=grades[cand.rank],
                rank_confirmation=(
                    RankConfirmation.UNCERTAIN_ORDER if contested_with else RankConfirmation.CONFIRMED
                ),
                logit_margin=round(margins[cand.rank], 6),
                contestable_with_ranks=contested_with,
                reviewed_calibrated_confidence=cand.calibrated_confidence,
                reviewed_degrade_reason=cand.degrade_reason,
                reviewed_prior_level=cand.prior_level,
            )
        )

    for station_id, item in original_items.items():
        if station_id in reviewed_station_ids:
            continue
        grade = classify_evidence_grade(fallback_used=item.fallback_used, prior_level=item.prior_level)
        changes.append(
            DisputeRankChange(
                station_id=station_id,
                station_name=item.station_name,
                original_rank=item.rank,
                reviewed_rank=None,
                change_type=RankChangeType.DROPPED_OUT,
                evidence_grade=grade,
                rank_confirmation=RankConfirmation.NOT_APPLICABLE,
                logit_margin=round(margin_for_grade(grade, policy), 6),
                contestable_with_ranks=(),
                reviewed_calibrated_confidence=None,
                reviewed_degrade_reason="",
                reviewed_prior_level="",
            )
        )

    confirmed_ranks = tuple(rank for rank in ordered_ranks if rank not in contestable)
    uncertain_ranks = tuple(sorted(contestable))
    summary = {
        "kept_count": sum(1 for c in changes if c.change_type is RankChangeType.RANK_KEPT),
        "moved_up_count": sum(1 for c in changes if c.change_type is RankChangeType.RANK_MOVED_UP),
        "moved_down_count": sum(1 for c in changes if c.change_type is RankChangeType.RANK_MOVED_DOWN),
        "new_entry_count": sum(1 for c in changes if c.change_type is RankChangeType.NEW_ENTRY),
        "dropped_out_count": sum(1 for c in changes if c.change_type is RankChangeType.DROPPED_OUT),
        "confirmed_count": len(confirmed_ranks),
        "uncertain_count": len(uncertain_ranks),
        "neighbor_only_count": sum(1 for g in grades.values() if g is EvidenceGrade.NEIGHBOR_ONLY),
        "conservative_count": sum(1 for g in grades.values() if g is EvidenceGrade.CONSERVATIVE),
    }
    return tuple(changes), confirmed_ranks, uncertain_ranks, summary


class DisputeReviewStore:
    """争议复核回执的 SQLite WAL 持久化（与服务审计库同库不同表）。"""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS dispute_reviews (
                    review_id TEXT PRIMARY KEY,
                    dispute_id TEXT NOT NULL UNIQUE,
                    original_receipt_id TEXT NOT NULL,
                    request_id TEXT NOT NULL,
                    corridor_id TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    reviewed_ts INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    effective INTEGER NOT NULL,
                    attempt_count INTEGER NOT NULL,
                    evidence_version_before INTEGER NOT NULL,
                    evidence_version_at_commit INTEGER NOT NULL,
                    withdrawn_snapshot_ids_json TEXT NOT NULL,
                    confirmed_ranks_json TEXT NOT NULL,
                    uncertain_ranks_json TEXT NOT NULL,
                    summary_json TEXT NOT NULL,
                    created_ts INTEGER NOT NULL,
                    updated_ts INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS dispute_review_rank_items (
                    item_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    review_id TEXT NOT NULL,
                    station_id TEXT NOT NULL,
                    station_name TEXT NOT NULL,
                    original_rank INTEGER,
                    reviewed_rank INTEGER,
                    change_type TEXT NOT NULL,
                    evidence_grade TEXT NOT NULL,
                    rank_confirmation TEXT NOT NULL,
                    logit_margin REAL NOT NULL,
                    contestable_with_ranks_json TEXT NOT NULL,
                    reviewed_calibrated_confidence REAL,
                    reviewed_degrade_reason TEXT NOT NULL,
                    reviewed_prior_level TEXT NOT NULL,
                    FOREIGN KEY (review_id) REFERENCES dispute_reviews(review_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_dispute_reviews_receipt
                    ON dispute_reviews (original_receipt_id, reviewed_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_dispute_rank_items_review
                    ON dispute_review_rank_items (review_id, reviewed_rank ASC);
                """
            )

    def upsert_receipt(self, receipt: DisputeReviewReceipt, *, now_ts: int | None = None) -> None:
        """按 dispute_id 幂等落盘：同一争议号只保留最新一次裁定结果。"""
        ts = int(now_ts) if now_ts is not None else int(time.time())
        with self._connect() as conn:
            old_row = conn.execute(
                "SELECT review_id, created_ts FROM dispute_reviews WHERE dispute_id = ?",
                (receipt.dispute_id,),
            ).fetchone()
            created_ts = ts
            if old_row is not None:
                created_ts = int(old_row["created_ts"])
                conn.execute(
                    "DELETE FROM dispute_review_rank_items WHERE review_id = ?",
                    (str(old_row["review_id"]),),
                )
                conn.execute(
                    "DELETE FROM dispute_reviews WHERE dispute_id = ?",
                    (receipt.dispute_id,),
                )
            conn.execute(
                """
                INSERT INTO dispute_reviews (
                    review_id, dispute_id, original_receipt_id, request_id, corridor_id,
                    reason, reviewed_ts, status, effective, attempt_count,
                    evidence_version_before, evidence_version_at_commit,
                    withdrawn_snapshot_ids_json, confirmed_ranks_json, uncertain_ranks_json,
                    summary_json, created_ts, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.review_id,
                    receipt.dispute_id,
                    receipt.original_receipt_id,
                    receipt.request_id,
                    receipt.corridor_id,
                    receipt.reason,
                    receipt.reviewed_ts,
                    receipt.status.value,
                    1 if receipt.effective else 0,
                    receipt.attempt_count,
                    receipt.evidence_version_before,
                    receipt.evidence_version_at_commit,
                    json.dumps(list(receipt.withdrawn_snapshot_ids), ensure_ascii=False),
                    json.dumps(list(receipt.confirmed_ranks), ensure_ascii=False),
                    json.dumps(list(receipt.uncertain_ranks), ensure_ascii=False),
                    json.dumps(dict(receipt.summary), ensure_ascii=False, sort_keys=True),
                    created_ts,
                    ts,
                ),
            )
            for change in receipt.rank_changes:
                conn.execute(
                    """
                    INSERT INTO dispute_review_rank_items (
                        review_id, station_id, station_name, original_rank, reviewed_rank,
                        change_type, evidence_grade, rank_confirmation, logit_margin,
                        contestable_with_ranks_json, reviewed_calibrated_confidence,
                        reviewed_degrade_reason, reviewed_prior_level
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        receipt.review_id,
                        change.station_id,
                        change.station_name,
                        change.original_rank,
                        change.reviewed_rank,
                        change.change_type.value,
                        change.evidence_grade.value,
                        change.rank_confirmation.value,
                        change.logit_margin,
                        json.dumps(list(change.contestable_with_ranks), ensure_ascii=False),
                        change.reviewed_calibrated_confidence,
                        change.reviewed_degrade_reason,
                        change.reviewed_prior_level,
                    ),
                )

    def _hydrate_receipt(self, conn: sqlite3.Connection, row: sqlite3.Row) -> DisputeReviewReceipt:
        item_rows = conn.execute(
            "SELECT * FROM dispute_review_rank_items WHERE review_id = ? "
            "ORDER BY reviewed_rank ASC, original_rank ASC, station_id ASC",
            (str(row["review_id"]),),
        ).fetchall()
        changes = tuple(
            DisputeRankChange(
                station_id=str(entry["station_id"]),
                station_name=str(entry["station_name"]),
                original_rank=None if entry["original_rank"] is None else int(entry["original_rank"]),
                reviewed_rank=None if entry["reviewed_rank"] is None else int(entry["reviewed_rank"]),
                change_type=RankChangeType(str(entry["change_type"])),
                evidence_grade=EvidenceGrade(str(entry["evidence_grade"])),
                rank_confirmation=RankConfirmation(str(entry["rank_confirmation"])),
                logit_margin=float(entry["logit_margin"]),
                contestable_with_ranks=tuple(json.loads(str(entry["contestable_with_ranks_json"]))),
                reviewed_calibrated_confidence=(
                    None
                    if entry["reviewed_calibrated_confidence"] is None
                    else float(entry["reviewed_calibrated_confidence"])
                ),
                reviewed_degrade_reason=str(entry["reviewed_degrade_reason"]),
                reviewed_prior_level=str(entry["reviewed_prior_level"]),
            )
            for entry in item_rows
        )
        return DisputeReviewReceipt(
            review_id=str(row["review_id"]),
            dispute_id=str(row["dispute_id"]),
            original_receipt_id=str(row["original_receipt_id"]),
            request_id=str(row["request_id"]),
            corridor_id=str(row["corridor_id"]),
            reason=str(row["reason"]),
            reviewed_ts=int(row["reviewed_ts"]),
            status=ReviewStatus(str(row["status"])),
            effective=bool(row["effective"]),
            attempt_count=int(row["attempt_count"]),
            evidence_version_before=int(row["evidence_version_before"]),
            evidence_version_at_commit=int(row["evidence_version_at_commit"]),
            withdrawn_snapshot_ids=tuple(json.loads(str(row["withdrawn_snapshot_ids_json"]))),
            confirmed_ranks=tuple(json.loads(str(row["confirmed_ranks_json"]))),
            uncertain_ranks=tuple(json.loads(str(row["uncertain_ranks_json"]))),
            rank_changes=changes,
            summary=dict(json.loads(str(row["summary_json"]))),
        )

    def get_by_dispute_id(self, dispute_id: str) -> DisputeReviewReceipt | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM dispute_reviews WHERE dispute_id = ?",
                (dispute_id,),
            ).fetchone()
            if row is None:
                return None
            return self._hydrate_receipt(conn, row)

    def get_by_review_id(self, review_id: str) -> DisputeReviewReceipt | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM dispute_reviews WHERE review_id = ?",
                (review_id,),
            ).fetchone()
            if row is None:
                return None
            return self._hydrate_receipt(conn, row)

    def list_reviews(
        self,
        *,
        original_receipt_id: str | None = None,
        limit: int = 50,
    ) -> list[DisputeReviewReceipt]:
        safe_limit = max(1, min(500, int(limit)))
        with self._connect() as conn:
            if original_receipt_id:
                rows = conn.execute(
                    "SELECT * FROM dispute_reviews WHERE original_receipt_id = ? "
                    "ORDER BY reviewed_ts DESC, review_id DESC LIMIT ?",
                    (original_receipt_id, safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM dispute_reviews ORDER BY reviewed_ts DESC, review_id DESC LIMIT ?",
                    (safe_limit,),
                ).fetchall()
            return [self._hydrate_receipt(conn, row) for row in rows]

    def count_reviews(self, *, effective_only: bool = False) -> int:
        clause = "WHERE effective = 1" if effective_only else ""
        with self._connect() as conn:
            row = conn.execute(f"SELECT COUNT(*) FROM dispute_reviews {clause}").fetchone()
        return int(row[0])


class DisputeReviewService:
    """从既有推荐回执发起争议复核：重算排序、裁定名次并保证并发与幂等安全。"""

    def __init__(
        self,
        *,
        audit_store: ChargeServeAuditStore,
        review_store: DisputeReviewStore,
        snapshot_db: TelemetrySnapshotDB,
        adjudication_policy: ReviewAdjudicationPolicy | None = None,
    ) -> None:
        self._audit_store = audit_store
        self._review_store = review_store
        self._snapshot_db = snapshot_db
        self._policy = adjudication_policy or ReviewAdjudicationPolicy()

    def review_receipt(
        self,
        *,
        dispute_id: str,
        original_receipt_id: str,
        reason: str = "",
        rerun_fn: Callable[[Mapping[str, Any], int], RankingResult],
        reviewed_ts: int | None = None,
        pre_commit_hook: Callable[[], None] | None = None,
    ) -> DisputeReviewOutcome:
        """复核指定推荐回执并出具新的复核回执。

        - 同一 dispute_id 已生效时直接幂等回放，不新增有效结果；
        - 重算基于当前证据（已撤回错报遥测被统一过滤）；
        - 提交前校验证据版本号，期间发生并发撤回则本次结果不生效；
        - pre_commit_hook 为故障注入接缝，用于确定性复现并发撤回。
        """
        dispute_key = str(dispute_id).strip()
        if not dispute_key:
            return DisputeReviewOutcome(accepted=False, receipt=None, error="dispute_id must be non-empty")
        now_ts = int(reviewed_ts) if reviewed_ts is not None else int(time.time())

        existing = self._review_store.get_by_dispute_id(dispute_key)
        if existing is not None and existing.effective:
            return DisputeReviewOutcome(accepted=True, receipt=existing, idempotent_replay=True)

        original = self._audit_store.get_receipt(str(original_receipt_id))
        if original is None:
            return DisputeReviewOutcome(
                accepted=False, receipt=None, error=ReviewStatus.ORIGINAL_NOT_FOUND.value
            )
        if not original.trip_payload:
            return DisputeReviewOutcome(
                accepted=False, receipt=None, error=ReviewStatus.ORIGINAL_PAYLOAD_UNAVAILABLE.value
            )

        attempt_count = (existing.attempt_count + 1) if existing is not None else 1
        evidence_before = self._snapshot_db.current_evidence_version()
        withdrawn_ids = tuple(record.snapshot_id for record in self._snapshot_db.list_retractions())

        try:
            ranking = rerun_fn(original.trip_payload, max(1, len(original.items)))
        except ReviewRerunError as exc:
            return DisputeReviewOutcome(accepted=False, receipt=None, error=str(exc))

        rank_changes, confirmed_ranks, uncertain_ranks, summary = adjudicate_review(
            original, ranking, self._policy
        )
        summary["withdrawn_snapshot_count"] = len(withdrawn_ids)

        if pre_commit_hook is not None:
            pre_commit_hook()

        review_seed = f"{dispute_key}:{original.receipt_id}:{evidence_before}:{attempt_count}"
        review_id = "rev_" + hashlib.sha256(review_seed.encode("utf-8")).hexdigest()[:16]
        receipt = DisputeReviewReceipt(
            review_id=review_id,
            dispute_id=dispute_key,
            original_receipt_id=original.receipt_id,
            request_id=original.request_id,
            corridor_id=original.corridor_id,
            reason=str(reason),
            reviewed_ts=now_ts,
            status=ReviewStatus.COMPLETED,
            effective=True,
            attempt_count=attempt_count,
            evidence_version_before=evidence_before,
            evidence_version_at_commit=evidence_before,
            withdrawn_snapshot_ids=withdrawn_ids,
            confirmed_ranks=confirmed_ranks,
            uncertain_ranks=uncertain_ranks,
            rank_changes=rank_changes,
            summary=summary,
        )

        committed = self._snapshot_db.commit_if_evidence_unchanged(
            evidence_before,
            lambda: self._review_store.upsert_receipt(receipt, now_ts=now_ts),
        )
        if committed:
            return DisputeReviewOutcome(accepted=True, receipt=receipt)

        stale_receipt = replace(
            receipt,
            status=ReviewStatus.STALE_EVIDENCE,
            effective=False,
            evidence_version_at_commit=self._snapshot_db.current_evidence_version(),
        )
        self._review_store.upsert_receipt(stale_receipt, now_ts=now_ts)
        return DisputeReviewOutcome(
            accepted=False,
            receipt=stale_receipt,
            error=ReviewStatus.STALE_EVIDENCE.value,
        )

    def get_review(
        self,
        *,
        dispute_id: str | None = None,
        review_id: str | None = None,
    ) -> DisputeReviewReceipt | None:
        if dispute_id:
            return self._review_store.get_by_dispute_id(dispute_id)
        if review_id:
            return self._review_store.get_by_review_id(review_id)
        return None

    def list_reviews(
        self,
        *,
        original_receipt_id: str | None = None,
        limit: int = 50,
    ) -> list[DisputeReviewReceipt]:
        return self._review_store.list_reviews(original_receipt_id=original_receipt_id, limit=limit)
