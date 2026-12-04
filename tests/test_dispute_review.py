"""M8 dispute_review 单元与集成测试（错报撤回、名次裁定、并发撤回守卫与复核幂等）。"""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from ev_charger_features.bootstrap import bootstrap_sample_workspace
from ev_charger_features.charge_serve_audit import ChargeServeAuditStore
from ev_charger_features.dispute_review import (
    DisputeReviewService,
    DisputeReviewStore,
    EvidenceGrade,
    RankChangeType,
    RankConfirmation,
    ReviewAdjudicationPolicy,
    ReviewStatus,
    adjudicate_review,
)
from ev_charger_features.charge_serve_audit.contracts import ServeAuditReceipt, ServeRankAuditItem
from ev_charger_features.http_api import create_http_server
from ev_charger_features.offline_prior_backup import PriorLevel, extract_hour_bucket
from ev_charger_features.pipeline import ChargerRecommendationPipeline
from ev_charger_features.schema_version_bridge import CanonicalTelemetryFrame
from ev_charger_features.station_order_engine.contracts import (
    OODAssessment,
    RankedStationCandidate,
    RankingResult,
)
from ev_charger_features.telemetry_snapshot_db import TelemetrySnapshotDB

PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERY_TS = 1796265000

NORMAL_QUERY = {
    "request_id": "REQ_REVIEW_BASE",
    "vehicle_id": "VIN_REVIEW_1",
    "corridor_id": "G2",
    "current_km_post": 22.0,
    "direction": "UPBOUND",
    "query_ts": QUERY_TS,
    "soc_pct": 28.0,
    "target_soc_pct": 80.0,
    "battery_kwh": 95.0,
    "vehicle_voltage_v": 800.0,
    "preferred_power_kw": 240.0,
    "max_detour_km": 4.0,
    "ambient_temp_c": 17.5,
}


def _make_frame(station_id: str, event_ts: int, *, queued: int = 1, available: int = 4) -> CanonicalTelemetryFrame:
    return CanonicalTelemetryFrame(
        station_id=station_id,
        corridor_id="G2",
        event_ts=event_ts,
        source_schema_version="v3",
        target_schema_version="v3",
        available_connectors=available,
        total_connectors=12,
        queued_vehicles=queued,
        rated_power_kw=240.0,
        live_power_kw=180.0,
        ambient_temp_c=18.0,
        voltage_v=800.0,
        fault_codes=(),
        sentinel_missing_fields=(),
        migration_notes=(),
        config_hash="cfg_review_test",
        frame_digest=f"digest_{station_id}_{event_ts}",
    )


def _make_candidate(
    rank: int,
    station_id: str,
    logit: float,
    *,
    fallback_used: bool = False,
    prior_level: str = "NONE",
) -> RankedStationCandidate:
    return RankedStationCandidate(
        rank=rank,
        station_id=station_id,
        station_name=f"站{station_id}",
        corridor_id="G2",
        distance_along_highway_km=10.0,
        detour_km=0.5,
        remaining_range_margin_km=80.0,
        expected_wait_minutes=5.0,
        effective_power_kw=200.0,
        charge_duration_minutes=15.0,
        total_stop_minutes=20.0,
        raw_utility_logit=logit,
        uncalibrated_confidence=0.8,
        calibrated_confidence=0.7,
        ood_rejected=False,
        ood_assessment=OODAssessment(False, 1.0, -2.0, ()),
        release_allowed=True,
        fallback_used=fallback_used,
        degrade_reason="TELEMETRY_MISSING" if fallback_used else "LIVE_OK",
        prior_level=prior_level,
        source_schema_version="v3",
        config_hash="cfg",
        frame_digest=f"dg_{station_id}",
        late_frame_count=0,
    )


def _make_original_receipt(items: list[tuple[int, str]]) -> ServeAuditReceipt:
    audit_items = tuple(
        ServeRankAuditItem(
            rank=rank,
            station_id=station_id,
            station_name=f"站{station_id}",
            calibrated_confidence=0.7,
            expected_wait_minutes=5.0,
            effective_power_kw=200.0,
            release_allowed=True,
            ood_rejected=False,
            ood_reasons=(),
            fallback_used=False,
            degrade_reason="LIVE_OK",
            prior_level="NONE",
            source_schema_version="v3",
            config_hash="cfg",
            frame_digest=f"dg_{station_id}",
            late_frame_count=0,
        )
        for rank, station_id in items
    )
    return ServeAuditReceipt(
        receipt_id="rcpt_test_original",
        request_id="REQ_TEST",
        vehicle_id="VIN_TEST",
        corridor_id="G2",
        served_ts=QUERY_TS,
        active_schema_version="v3",
        config_hash="cfg",
        policy_version="rank_policy_2026_12_v1",
        feature_snapshot_digest="digest",
        total_evaluated=len(audit_items),
        released_count=len(audit_items),
        ood_rejected_count=0,
        fallback_station_count=0,
        late_telemetry_station_count=0,
        degrade_reason_counts={"LIVE_OK": len(audit_items)},
        trip_sentinel_fields=(),
        items=audit_items,
        trip_payload=dict(NORMAL_QUERY),
    )


class TestTelemetryRetraction(unittest.TestCase):
    """错报遥测撤回：统一过滤、幂等与证据版本守卫。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db = TelemetrySnapshotDB(Path(self.tmpdir.name) / "telemetry.sqlite3", allowed_lateness_seconds=900)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_retracted_frame_excluded_from_live_window_and_historical_queries(self) -> None:
        base = QUERY_TS
        self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base - 600, queued=9))
        keep = self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base - 300, queued=2))
        drop = self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base - 120, queued=0))

        receipt = self.db.retract_snapshots(
            snapshot_ids=[drop.snapshot_id],
            reason="queued_vehicles 错报",
            retracted_by="ops",
        )
        self.assertEqual(receipt.retracted_snapshot_ids, (drop.snapshot_id,))
        self.assertEqual(receipt.evidence_version, 1)

        latest = self.db.get_latest_snapshot_at("G2_MEICUN_UP", base)
        self.assertIsNotNone(latest)
        assert latest is not None
        self.assertEqual(latest.snapshot_id, keep.snapshot_id)

        window = self.db.query_window_snapshots("G2_MEICUN_UP", start_ts=base - 900, end_ts=base)
        self.assertEqual([snap.snapshot_id for snap in window], [window[0].snapshot_id, keep.snapshot_id])
        self.assertNotIn(drop.snapshot_id, [snap.snapshot_id for snap in window])

        history = self.db.query_historical_snapshots_before(as_of_ts=base, station_id="G2_MEICUN_UP")
        self.assertNotIn(drop.snapshot_id, [snap.snapshot_id for snap in history])
        self.assertEqual(len(history), 2)

        counts = self.db.count_snapshots()
        self.assertEqual(counts["RETRACTED"], 1)
        self.assertEqual(counts["total"], 3)

    def test_retraction_idempotent_and_version_bumps_only_on_new_retraction(self) -> None:
        first = self.db.ingest_frame(_make_frame("G2_MEICUN_UP", QUERY_TS - 100))
        second = self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", QUERY_TS - 90))

        receipt1 = self.db.retract_snapshots(snapshot_ids=[first.snapshot_id, 999999], reason="错报")
        self.assertEqual(receipt1.retracted_snapshot_ids, (first.snapshot_id,))
        self.assertEqual(receipt1.not_found_snapshot_ids, (999999,))
        self.assertEqual(receipt1.evidence_version, 1)

        receipt2 = self.db.retract_snapshots(snapshot_ids=[first.snapshot_id], reason="重复撤回")
        self.assertEqual(receipt2.retracted_snapshot_ids, ())
        self.assertEqual(receipt2.already_retracted_snapshot_ids, (first.snapshot_id,))
        self.assertEqual(receipt2.evidence_version, 1)
        self.assertEqual(self.db.current_evidence_version(), 1)

        receipt3 = self.db.retract_snapshots(
            frame_digests=[f"digest_G2_YANGCHENG_UP_{QUERY_TS - 90}", "digest_missing"],
            reason="按帧摘要撤回",
        )
        self.assertEqual(receipt3.retracted_snapshot_ids, (second.snapshot_id,))
        self.assertEqual(receipt3.unmatched_frame_digests, ("digest_missing",))
        self.assertEqual(receipt3.evidence_version, 2)

        records = self.db.list_retractions()
        self.assertEqual(len(records), 2)
        self.assertEqual({record.snapshot_id for record in records}, {first.snapshot_id, second.snapshot_id})

    def test_commit_guard_rejects_writes_when_evidence_version_advanced(self) -> None:
        frame = self.db.ingest_frame(_make_frame("G2_MEICUN_UP", QUERY_TS - 100))
        version_before = self.db.current_evidence_version()

        calls: list[str] = []
        self.assertTrue(self.db.commit_if_evidence_unchanged(version_before, lambda: calls.append("first")))
        self.assertEqual(calls, ["first"])

        self.db.retract_snapshots(snapshot_ids=[frame.snapshot_id], reason="并发撤回")
        self.assertFalse(self.db.commit_if_evidence_unchanged(version_before, lambda: calls.append("stale")))
        self.assertEqual(calls, ["first"])

        fresh_version = self.db.current_evidence_version()
        self.assertTrue(self.db.commit_if_evidence_unchanged(fresh_version, lambda: calls.append("second")))
        self.assertEqual(calls, ["first", "second"])


class TestReviewAdjudication(unittest.TestCase):
    """名次确认裁定：邻站先验相邻对标记存疑，证据齐全名次不整组搁置。"""

    def test_neighbor_only_close_pair_uncertain_while_evidenced_ranks_confirmed(self) -> None:
        original = _make_original_receipt([(1, "S1"), (2, "S2"), (3, "S3"), (4, "S4"), (5, "S6")])
        ranking = RankingResult(
            request_id="REQ_TEST",
            corridor_id="G2",
            policy_version="rank_policy_2026_12_v1",
            calibration_temperature=1.85,
            total_evaluated=5,
            released_count=5,
            ood_rejected_count=0,
            fallback_station_count=1,
            late_telemetry_station_count=0,
            candidates=(
                _make_candidate(1, "S1", 3.0),
                _make_candidate(2, "S2", 2.6),
                _make_candidate(3, "S3", 2.0, fallback_used=True, prior_level="CORRIDOR_HOUR_PRIOR"),
                _make_candidate(4, "S4", 1.8),
                _make_candidate(5, "S5", 0.5),
            ),
        )
        changes, confirmed, uncertain, summary = adjudicate_review(
            original, ranking, ReviewAdjudicationPolicy()
        )
        self.assertEqual(confirmed, (1, 2, 5))
        self.assertEqual(uncertain, (3, 4))
        by_station = {change.station_id: change for change in changes}
        self.assertEqual(by_station["S3"].evidence_grade, EvidenceGrade.NEIGHBOR_ONLY)
        self.assertEqual(by_station["S3"].rank_confirmation, RankConfirmation.UNCERTAIN_ORDER)
        self.assertEqual(by_station["S3"].contestable_with_ranks, (4,))
        self.assertEqual(by_station["S4"].rank_confirmation, RankConfirmation.UNCERTAIN_ORDER)
        self.assertEqual(by_station["S4"].contestable_with_ranks, (3,))
        self.assertEqual(by_station["S1"].rank_confirmation, RankConfirmation.CONFIRMED)
        self.assertEqual(by_station["S5"].change_type, RankChangeType.NEW_ENTRY)
        self.assertEqual(by_station["S6"].change_type, RankChangeType.DROPPED_OUT)
        self.assertEqual(by_station["S6"].rank_confirmation, RankConfirmation.NOT_APPLICABLE)
        self.assertEqual(by_station["S2"].change_type, RankChangeType.RANK_KEPT)
        self.assertEqual(summary["confirmed_count"], 3)
        self.assertEqual(summary["uncertain_count"], 2)
        self.assertEqual(summary["neighbor_only_count"], 1)
        self.assertEqual(summary["dropped_out_count"], 1)

    def test_wide_gap_and_zero_margin_pairs_stay_confirmed(self) -> None:
        original = _make_original_receipt([(1, "S1"), (2, "S2"), (3, "S3"), (4, "S4")])
        ranking = RankingResult(
            request_id="REQ_TEST",
            corridor_id="G2",
            policy_version="rank_policy_2026_12_v1",
            calibration_temperature=1.85,
            total_evaluated=4,
            released_count=4,
            ood_rejected_count=0,
            fallback_station_count=1,
            late_telemetry_station_count=0,
            candidates=(
                _make_candidate(1, "S1", 3.0, fallback_used=True, prior_level="CORRIDOR_HOUR_PRIOR"),
                _make_candidate(2, "S2", 2.0),
                _make_candidate(3, "S3", 2.0),
                _make_candidate(4, "S4", 1.0),
            ),
        )
        changes, confirmed, uncertain, _summary = adjudicate_review(
            original, ranking, ReviewAdjudicationPolicy()
        )
        self.assertEqual(confirmed, (1, 2, 3, 4))
        self.assertEqual(uncertain, ())
        for change in changes:
            self.assertEqual(change.rank_confirmation, RankConfirmation.CONFIRMED)


class TestDisputeReviewIntegration(unittest.TestCase):
    """端到端争议复核：撤回错报 -> 复核重算 -> 新回执说明排序变化。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmpdir.name) / "runtime_data"
        self.pipeline = ChargerRecommendationPipeline.from_dirs(
            config_dir=PROJECT_ROOT / "configs",
            data_dir=self.data_dir,
            sample_data_dir=PROJECT_ROOT / "sample_data",
        )
        bootstrap_sample_workspace(self.pipeline, include_dirty=False)
        outcome = self.pipeline.recommend(dict(NORMAL_QUERY), top_k=5)
        self.assertTrue(outcome.accepted)
        assert outcome.audit_receipt is not None
        self.original_receipt = outcome.audit_receipt

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _station_snapshot_ids(self, station_id: str) -> list[int]:
        snapshots = self.pipeline.snapshot_db.query_window_snapshots(
            station_id,
            start_ts=0,
            end_ts=2**31,
            include_expired=True,
        )
        return [snap.snapshot_id for snap in snapshots]

    def _retract_station(self, station_id: str, reason: str = "错报撤回") -> tuple[int, ...]:
        snapshot_ids = self._station_snapshot_ids(station_id)
        self.assertTrue(snapshot_ids)
        receipt = self.pipeline.retract_telemetry(
            snapshot_ids=snapshot_ids,
            reason=reason,
            retracted_by="ops_review",
        )
        self.assertEqual(receipt.retracted_snapshot_ids, tuple(sorted(snapshot_ids)))
        return receipt.retracted_snapshot_ids

    def test_review_receipt_explains_rank_changes_and_excludes_withdrawn_evidence(self) -> None:
        withdrawn = self._retract_station("G2_HUAQIAO_UP")
        outcome = self.pipeline.review_receipt(
            dispute_id="DISP_G2_001",
            original_receipt_id=self.original_receipt.receipt_id,
            reason="花桥站上报空闲枪数错报",
        )
        self.assertTrue(outcome.accepted)
        self.assertFalse(outcome.idempotent_replay)
        review = outcome.receipt
        self.assertIsNotNone(review)
        assert review is not None
        self.assertEqual(review.status, ReviewStatus.COMPLETED)
        self.assertTrue(review.effective)
        self.assertEqual(review.attempt_count, 1)
        self.assertNotEqual(review.review_id, self.original_receipt.receipt_id)
        self.assertEqual(review.original_receipt_id, self.original_receipt.receipt_id)
        self.assertEqual(review.withdrawn_snapshot_ids, withdrawn)
        self.assertEqual(review.summary["withdrawn_snapshot_count"], len(withdrawn))
        self.assertEqual(
            sorted(review.confirmed_ranks + review.uncertain_ranks),
            list(range(1, len(self.original_receipt.items) + 1)),
        )

        by_station = {change.station_id: change for change in review.rank_changes}
        self.assertEqual(len(by_station), len(self.original_receipt.items))
        huaqiao = by_station["G2_HUAQIAO_UP"]
        self.assertEqual(huaqiao.original_rank, 1)
        self.assertEqual(huaqiao.evidence_grade, EvidenceGrade.NEIGHBOR_ONLY)
        self.assertEqual(huaqiao.reviewed_degrade_reason, "TELEMETRY_MISSING")
        self.assertEqual(huaqiao.reviewed_prior_level, "CORRIDOR_HOUR_PRIOR")

        untouched = self.pipeline.audit_store.get_receipt(self.original_receipt.receipt_id)
        self.assertIsNotNone(untouched)
        assert untouched is not None
        self.assertEqual(len(untouched.items), len(self.original_receipt.items))
        self.assertEqual(
            [item.degrade_reason for item in untouched.items],
            [item.degrade_reason for item in self.original_receipt.items],
        )

        hydrated = self.pipeline.get_dispute_review(dispute_id="DISP_G2_001")
        self.assertIsNotNone(hydrated)
        assert hydrated is not None
        self.assertEqual(hydrated.review_id, review.review_id)
        self.assertEqual(len(hydrated.rank_changes), len(review.rank_changes))
        listed = self.pipeline.list_dispute_reviews(original_receipt_id=self.original_receipt.receipt_id)
        self.assertEqual([item.review_id for item in listed], [review.review_id])

    def test_withdrawn_frames_do_not_leak_through_queue_prior(self) -> None:
        withdrawn = set(self._retract_station("G2_HUAQIAO_UP"))
        db = self.pipeline.snapshot_db

        remaining = db.query_historical_snapshots_before(as_of_ts=QUERY_TS, corridor_id="G2")
        self.assertTrue(remaining)
        self.assertTrue(all(snap.snapshot_id not in withdrawn for snap in remaining))
        self.assertTrue(all(snap.station_id != "G2_HUAQIAO_UP" for snap in remaining))
        self.assertEqual(
            db.query_historical_snapshots_before(as_of_ts=QUERY_TS, station_id="G2_HUAQIAO_UP"),
            [],
        )

        target_hour = extract_hour_bucket(QUERY_TS)
        same_hour = [
            snap for snap in remaining
            if abs(extract_hour_bucket(snap.event_ts) - target_hour) <= 1
        ]
        queue_vals = [float(snap.queued_vehicles) for snap in same_hour if snap.queued_vehicles is not None]
        self.assertTrue(queue_vals)
        ordered = sorted(queue_vals)
        idx = min(len(ordered) - 1, int(0.75 * (len(ordered) - 1)))
        expected_queue = round(0.5 * (sum(queue_vals) / len(queue_vals)) + 0.5 * ordered[idx], 4)

        profile = next(
            item for item in db.list_stations(corridor_id="G2") if item.station_id == "G2_HUAQIAO_UP"
        )
        resolved = self.pipeline.prior_backup.resolve_station_features(profile, as_of_ts=QUERY_TS)
        self.assertEqual(resolved.prior_level, PriorLevel.CORRIDOR_HOUR_PRIOR)
        self.assertEqual(resolved.degrade_reason.value, "TELEMETRY_MISSING")
        self.assertEqual(resolved.queued_vehicles, expected_queue)

        outcome = self.pipeline.review_receipt(
            dispute_id="DISP_G2_002",
            original_receipt_id=self.original_receipt.receipt_id,
        )
        self.assertTrue(outcome.accepted)
        review = outcome.receipt
        assert review is not None
        by_station = {change.station_id: change for change in review.rank_changes}
        self.assertEqual(by_station["G2_HUAQIAO_UP"].reviewed_prior_level, "CORRIDOR_HOUR_PRIOR")

    def test_neighbor_only_station_marks_pair_uncertain_but_keeps_evidenced_ranks_confirmed(self) -> None:
        config_dir = Path(self.tmpdir.name) / "configs_wide_margin"
        config_dir.mkdir()
        for name in ("schema_registry.json", "ranking_policy.json"):
            shutil.copy(PROJECT_ROOT / "configs" / name, config_dir / name)
        policy_path = config_dir / "ranking_policy.json"
        policy = json.loads(policy_path.read_text(encoding="utf-8"))
        policy["review_adjudication"] = {
            "neighbor_prior_logit_margin": 100.0,
            "conservative_prior_logit_margin": 100.0,
        }
        policy_path.write_text(json.dumps(policy, ensure_ascii=False, indent=2), encoding="utf-8")

        pipeline = ChargerRecommendationPipeline.from_dirs(
            config_dir=config_dir,
            data_dir=Path(self.tmpdir.name) / "gt_data",
            sample_data_dir=PROJECT_ROOT / "sample_data",
        )
        stations = [
            {"station_id": "GT_A_UP", "station_name": "GT甲站", "corridor_id": "GT",
             "km_post": 50.0, "direction": "UPBOUND", "detour_km": 0.5,
             "total_connectors": 12, "rated_power_kw": 240.0, "voltage_v": 800.0},
            {"station_id": "GT_B_UP", "station_name": "GT乙站", "corridor_id": "GT",
             "km_post": 60.0, "direction": "UPBOUND", "detour_km": 0.5,
             "total_connectors": 12, "rated_power_kw": 240.0, "voltage_v": 800.0},
            {"station_id": "GT_C_UP", "station_name": "GT丙站", "corridor_id": "GT",
             "km_post": 70.0, "direction": "UPBOUND", "detour_km": 0.6,
             "total_connectors": 12, "rated_power_kw": 240.0, "voltage_v": 800.0},
            {"station_id": "GT_D_UP", "station_name": "GT丁站", "corridor_id": "GT",
             "km_post": 150.0, "direction": "UPBOUND", "detour_km": 2.0,
             "total_connectors": 8, "rated_power_kw": 120.0, "voltage_v": 500.0},
        ]
        pipeline.register_stations(stations)
        frames = [
            {"schema_version": "v3", "station_id": "GT_A_UP", "corridor_id": "GT",
             "event_ts": QUERY_TS - 120, "available_connectors": 6, "total_connectors": 12,
             "queued_vehicles": 0, "rated_power_kw": 240.0, "live_power_kw": 200.0,
             "ambient_temp_c": 18.0, "voltage_v": 800.0, "fault_codes": []},
            {"schema_version": "v3", "station_id": "GT_B_UP", "corridor_id": "GT",
             "event_ts": QUERY_TS - 120, "available_connectors": 5, "total_connectors": 12,
             "queued_vehicles": 1, "rated_power_kw": 240.0, "live_power_kw": 190.0,
             "ambient_temp_c": 18.0, "voltage_v": 800.0, "fault_codes": []},
            {"schema_version": "v3", "station_id": "GT_C_UP", "corridor_id": "GT",
             "event_ts": QUERY_TS - 120, "available_connectors": 4, "total_connectors": 12,
             "queued_vehicles": 1, "rated_power_kw": 240.0, "live_power_kw": 185.0,
             "ambient_temp_c": 18.0, "voltage_v": 800.0, "fault_codes": []},
            {"schema_version": "v3", "station_id": "GT_D_UP", "corridor_id": "GT",
             "event_ts": QUERY_TS - 120, "available_connectors": 3, "total_connectors": 8,
             "queued_vehicles": 0, "rated_power_kw": 120.0, "live_power_kw": 110.0,
             "ambient_temp_c": 18.0, "voltage_v": 500.0, "fault_codes": []},
        ]
        pipeline.ingest_telemetry_batch(frames, upstream_digest="gt_seed")
        outcome = pipeline.recommend(
            {
                "request_id": "REQ_GT_REVIEW",
                "vehicle_id": "VIN_GT_1",
                "corridor_id": "GT",
                "current_km_post": 30.0,
                "direction": "UPBOUND",
                "query_ts": QUERY_TS,
                "soc_pct": 40.0,
                "battery_kwh": 90.0,
            },
            top_k=4,
        )
        self.assertTrue(outcome.accepted)
        assert outcome.audit_receipt is not None
        original = outcome.audit_receipt

        b_snapshots = pipeline.snapshot_db.query_window_snapshots(
            "GT_B_UP", start_ts=0, end_ts=2**31, include_expired=True
        )
        self.assertEqual(len(b_snapshots), 1)
        pipeline.retract_telemetry(
            snapshot_ids=[b_snapshots[0].snapshot_id],
            reason="乙站排队数错报",
        )

        review_outcome = pipeline.review_receipt(
            dispute_id="DISP_GT_001",
            original_receipt_id=original.receipt_id,
        )
        self.assertTrue(review_outcome.accepted)
        review = review_outcome.receipt
        assert review is not None
        by_station = {change.station_id: change for change in review.rank_changes}
        b_change = by_station["GT_B_UP"]
        self.assertEqual(b_change.evidence_grade, EvidenceGrade.NEIGHBOR_ONLY)
        self.assertEqual(b_change.rank_confirmation, RankConfirmation.UNCERTAIN_ORDER)
        assert b_change.reviewed_rank is not None
        b_rank = b_change.reviewed_rank

        self.assertIn(b_rank, review.uncertain_ranks)
        for rank in review.uncertain_ranks:
            self.assertIn(rank, (b_rank - 1, b_rank, b_rank + 1))
        self.assertEqual(
            sorted(review.confirmed_ranks + review.uncertain_ranks),
            [1, 2, 3, 4],
        )
        self.assertTrue(review.confirmed_ranks, "证据齐全的名次不应被整组搁置")
        grade_by_rank = {
            change.reviewed_rank: change.evidence_grade
            for change in review.rank_changes
            if change.reviewed_rank is not None
        }
        for rank in review.confirmed_ranks:
            self.assertEqual(grade_by_rank[rank], EvidenceGrade.DIRECT_LIVE)

    def test_concurrent_retraction_during_review_makes_result_not_effective(self) -> None:
        self._retract_station("G2_HUAQIAO_UP")
        yangcheng_ids = self._station_snapshot_ids("G2_YANGCHENG_UP")

        def concurrent_retraction() -> None:
            self.pipeline.retract_telemetry(
                snapshot_ids=[yangcheng_ids[-1]],
                reason="复核期间并发撤回",
            )

        outcome = self.pipeline.review_receipt(
            dispute_id="DISP_G2_003",
            original_receipt_id=self.original_receipt.receipt_id,
            pre_commit_hook=concurrent_retraction,
        )
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.error, ReviewStatus.STALE_EVIDENCE.value)
        stale = outcome.receipt
        self.assertIsNotNone(stale)
        assert stale is not None
        self.assertEqual(stale.status, ReviewStatus.STALE_EVIDENCE)
        self.assertFalse(stale.effective)
        self.assertGreater(stale.evidence_version_at_commit, stale.evidence_version_before)
        self.assertEqual(self.pipeline.review_store.count_reviews(effective_only=True), 0)
        self.assertEqual(self.pipeline.review_store.count_reviews(), 1)

        retry = self.pipeline.review_receipt(
            dispute_id="DISP_G2_003",
            original_receipt_id=self.original_receipt.receipt_id,
        )
        self.assertTrue(retry.accepted)
        self.assertFalse(retry.idempotent_replay)
        assert retry.receipt is not None
        self.assertEqual(retry.receipt.attempt_count, 2)
        self.assertTrue(retry.receipt.effective)
        self.assertEqual(retry.receipt.withdrawn_snapshot_ids, stale.withdrawn_snapshot_ids + (yangcheng_ids[-1],))
        self.assertEqual(self.pipeline.review_store.count_reviews(effective_only=True), 1)
        self.assertEqual(self.pipeline.review_store.count_reviews(), 1)

    def test_same_dispute_retry_replays_without_new_effective_result(self) -> None:
        self._retract_station("G2_HUAQIAO_UP")
        first = self.pipeline.review_receipt(
            dispute_id="DISP_G2_004",
            original_receipt_id=self.original_receipt.receipt_id,
        )
        self.assertTrue(first.accepted)
        assert first.receipt is not None

        replay = self.pipeline.review_receipt(
            dispute_id="DISP_G2_004",
            original_receipt_id=self.original_receipt.receipt_id,
        )
        self.assertTrue(replay.accepted)
        self.assertTrue(replay.idempotent_replay)
        assert replay.receipt is not None
        self.assertEqual(replay.receipt.review_id, first.receipt.review_id)
        self.assertEqual(replay.receipt.attempt_count, 1)
        self.assertEqual(self.pipeline.review_store.count_reviews(), 1)
        self.assertEqual(self.pipeline.review_store.count_reviews(effective_only=True), 1)

        other = self.pipeline.review_receipt(
            dispute_id="DISP_G2_004_OTHER",
            original_receipt_id=self.original_receipt.receipt_id,
        )
        self.assertTrue(other.accepted)
        self.assertEqual(self.pipeline.review_store.count_reviews(effective_only=True), 2)

    def test_review_of_missing_receipt_returns_not_found(self) -> None:
        outcome = self.pipeline.review_receipt(
            dispute_id="DISP_G2_404",
            original_receipt_id="rcpt_does_not_exist",
        )
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.error, ReviewStatus.ORIGINAL_NOT_FOUND.value)
        self.assertIsNone(outcome.receipt)
        self.assertEqual(self.pipeline.review_store.count_reviews(), 0)


class TestDisputeReviewHTTP(unittest.TestCase):
    """HTTP 层：撤回、复核发起、幂等回放与复核回执查询。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.pipeline = ChargerRecommendationPipeline.from_dirs(
            config_dir=PROJECT_ROOT / "configs",
            data_dir=Path(self.tmpdir.name) / "http_data",
            sample_data_dir=PROJECT_ROOT / "sample_data",
        )
        bootstrap_sample_workspace(self.pipeline, include_dirty=False)
        self.server = create_http_server(self.pipeline, host="127.0.0.1", port=0)
        self.port = self.server.server_address[1]
        self.worker = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.worker.start()
        self.base_url = f"http://127.0.0.1:{self.port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.worker.join(timeout=3)
        self.tmpdir.cleanup()

    def _post(self, path: str, payload: dict) -> tuple[int, dict]:
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def _get(self, path: str) -> tuple[int, dict]:
        try:
            with urllib.request.urlopen(f"{self.base_url}{path}", timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_http_retract_review_replay_and_query_flow(self) -> None:
        status, ingest_doc = self._post(
            "/api/v1/telemetry/ingest",
            {
                "frames": [
                    {
                        "schema_version": "v3",
                        "station_id": "G2_HUAQIAO_UP",
                        "corridor_id": "G2",
                        "event_ts": QUERY_TS - 30,
                        "available_connectors": 8,
                        "total_connectors": 16,
                        "queued_vehicles": 0,
                        "rated_power_kw": 360.0,
                        "live_power_kw": 270.0,
                        "ambient_temp_c": 17.5,
                        "voltage_v": 800.0,
                        "fault_codes": [],
                    }
                ],
                "upstream_digest": "http_review_test",
            },
        )
        self.assertEqual(status, 200)
        snapshot_id = ingest_doc["receipts"][0]["snapshot_id"]

        status, rec_doc = self._post(
            "/api/v1/recommend",
            {
                "request_id": "HTTP_REVIEW_REQ",
                "vehicle_id": "VIN_HTTP_REVIEW",
                "corridor_id": "G2",
                "current_km_post": 24.0,
                "direction": "UPBOUND",
                "query_ts": QUERY_TS,
                "soc_pct": 30.0,
                "battery_kwh": 90.0,
                "top_k": 5,
            },
        )
        self.assertEqual(status, 200)
        self.assertTrue(rec_doc["accepted"])
        receipt_id = rec_doc["audit_receipt"]["receipt_id"]

        status, retract_doc = self._post(
            "/api/v1/telemetry/retract",
            {"snapshot_ids": [snapshot_id], "reason": "空闲枪数错报", "retracted_by": "http_ops"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(retract_doc["applied_count"], 1)
        self.assertGreaterEqual(retract_doc["evidence_version"], 1)

        status, review_doc = self._post(
            "/api/v1/audit/review",
            {"dispute_id": "HTTP_DISP_1", "receipt_id": receipt_id, "reason": "车主争议"},
        )
        self.assertEqual(status, 200)
        self.assertTrue(review_doc["accepted"])
        self.assertFalse(review_doc["idempotent_replay"])
        review = review_doc["review"]
        self.assertEqual(review["status"], "COMPLETED")
        self.assertTrue(review["effective"])
        self.assertIn(snapshot_id, review["withdrawn_snapshot_ids"])
        self.assertTrue(review["rank_changes"])

        status, replay_doc = self._post(
            "/api/v1/audit/review",
            {"dispute_id": "HTTP_DISP_1", "receipt_id": receipt_id, "reason": "车主争议"},
        )
        self.assertEqual(status, 200)
        self.assertTrue(replay_doc["idempotent_replay"])
        self.assertEqual(replay_doc["review"]["review_id"], review["review_id"])

        status, get_doc = self._get("/api/v1/audit/reviews?dispute_id=HTTP_DISP_1")
        self.assertEqual(status, 200)
        self.assertEqual(get_doc["review_id"], review["review_id"])

        status, list_doc = self._get(f"/api/v1/audit/reviews?receipt_id={receipt_id}")
        self.assertEqual(status, 200)
        self.assertEqual(list_doc["count"], 1)

        status, missing_doc = self._post(
            "/api/v1/audit/review",
            {"dispute_id": "HTTP_DISP_404", "receipt_id": "rcpt_missing"},
        )
        self.assertEqual(status, 404)
        self.assertEqual(missing_doc["error"], "ORIGINAL_NOT_FOUND")

        status, _ = self._post("/api/v1/audit/review", {"dispute_id": "X"})
        self.assertEqual(status, 400)
        status, _ = self._post("/api/v1/telemetry/retract", {"reason": "无目标"})
        self.assertEqual(status, 400)
        status, not_found = self._get("/api/v1/audit/reviews?dispute_id=NOPE")
        self.assertEqual(status, 404)


if __name__ == "__main__":
    unittest.main()
