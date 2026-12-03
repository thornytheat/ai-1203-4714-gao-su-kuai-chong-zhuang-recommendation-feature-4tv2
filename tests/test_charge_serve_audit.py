"""M7 charge_serve_audit 单元测试（SQLite WAL 审计回执、降级健康汇总与原子 JSON 导出）。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from ev_charger_features.charge_serve_audit import ChargeServeAuditStore, write_json_atomic
from ev_charger_features.station_order_engine import (
    OODAssessment,
    RankedStationCandidate,
    RankingResult,
)
from ev_charger_features.trip_context_codec import TripContextCodec


def _sample_ranking(request_id: str, corridor_id: str = "G2") -> RankingResult:
    cand_ok = RankedStationCandidate(
        rank=1,
        station_id="G2_HUAQIAO_UP",
        station_name="G2花桥服务区液冷超充站",
        corridor_id=corridor_id,
        distance_along_highway_km=20.5,
        detour_km=0.4,
        remaining_range_margin_km=92.0,
        expected_wait_minutes=3.2,
        effective_power_kw=245.0,
        charge_duration_minutes=14.5,
        total_stop_minutes=17.7,
        raw_utility_logit=2.8,
        uncalibrated_confidence=0.942,
        calibrated_confidence=0.819,
        ood_rejected=False,
        ood_assessment=OODAssessment(False, 1.12, -2.4, ()),
        release_allowed=True,
        fallback_used=False,
        degrade_reason="LIVE_OK",
        prior_level="NONE",
        source_schema_version="v3",
        config_hash="cfg_hash_audit",
        frame_digest="dig_huaqiao",
        late_frame_count=0,
    )
    cand_fb = RankedStationCandidate(
        rank=2,
        station_id="G2_YANGCHENG_UP",
        station_name="G2阳澄湖服务区快充站",
        corridor_id=corridor_id,
        distance_along_highway_km=54.0,
        detour_km=0.6,
        remaining_range_margin_km=58.0,
        expected_wait_minutes=12.4,
        effective_power_kw=175.0,
        charge_duration_minutes=20.1,
        total_stop_minutes=32.5,
        raw_utility_logit=1.1,
        uncalibrated_confidence=0.75,
        calibrated_confidence=0.644,
        ood_rejected=False,
        ood_assessment=OODAssessment(False, 1.85, -1.9, ()),
        release_allowed=True,
        fallback_used=True,
        degrade_reason="TELEMETRY_STALE",
        prior_level="STATION_HOUR_PRIOR",
        source_schema_version="v2",
        config_hash="cfg_hash_audit",
        frame_digest="dig_yangcheng",
        late_frame_count=1,
    )
    return RankingResult(
        request_id=request_id,
        corridor_id=corridor_id,
        policy_version="rank_policy_2026_12_v1",
        calibration_temperature=1.85,
        total_evaluated=2,
        released_count=2,
        ood_rejected_count=0,
        fallback_station_count=1,
        late_telemetry_station_count=1,
        candidates=(cand_ok, cand_fb),
    )


class TestChargeServeAudit(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.store = ChargeServeAuditStore(Path(self.tmpdir.name) / "audit.sqlite3")
        self.trip = TripContextCodec().decode(
            {
                "request_id": "REQ_AUDIT_001",
                "vehicle_id": "VIN_AUDIT_1",
                "corridor_id": "G2",
                "current_km_post": 22.0,
                "direction": "UPBOUND",
                "query_ts": 1796265000,
                "soc_pct": "N/A",
                "battery_kwh": 90.0,
            }
        ).context
        assert self.trip is not None

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_sqlite_wal_mode_enabled_for_audit_store(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")

    def test_record_and_replay_receipt_preserves_lineage_and_degrade_reasons(self) -> None:
        ranking = _sample_ranking("REQ_AUDIT_001")
        saved = self.store.record_serve(
            self.trip,
            ranking,
            active_schema_version="v3",
            config_hash="cfg_hash_audit",
            served_ts=1796265000,
        )
        replayed = self.store.get_receipt(saved.receipt_id)
        self.assertIsNotNone(replayed)
        assert replayed is not None
        self.assertEqual(replayed.feature_snapshot_digest, saved.feature_snapshot_digest)
        self.assertEqual(replayed.degrade_reason_counts, {"LIVE_OK": 1, "TELEMETRY_STALE": 1})
        self.assertEqual(replayed.trip_sentinel_fields, self.trip.sentinel_fields)
        self.assertEqual(len(replayed.items), 2)
        self.assertEqual(replayed.items[1].degrade_reason, "TELEMETRY_STALE")

    def test_get_missing_receipt_returns_none(self) -> None:
        self.assertIsNone(self.store.get_receipt("rcpt_nonexistent"))

    def test_list_receipts_filters_by_corridor(self) -> None:
        self.store.record_serve(
            self.trip,
            _sample_ranking("REQ_G2", corridor_id="G2"),
            active_schema_version="v3",
            config_hash="cfg_a",
            served_ts=1796265001,
        )
        trip_g15 = TripContextCodec().decode(
            {
                "request_id": "REQ_G15",
                "vehicle_id": "VIN_G15",
                "corridor_id": "G15",
                "current_km_post": 230.0,
                "query_ts": 1796265005,
                "soc_pct": 30.0,
            }
        ).context
        assert trip_g15 is not None
        self.store.record_serve(
            trip_g15,
            _sample_ranking("REQ_G15", corridor_id="G15"),
            active_schema_version="v3",
            config_hash="cfg_b",
            served_ts=1796265005,
        )
        g2_only = self.store.list_receipts(corridor_id="G2")
        self.assertEqual(len(g2_only), 1)
        self.assertEqual(g2_only[0].corridor_id, "G2")

    def test_summarize_health_computes_fallback_and_config_hashes(self) -> None:
        self.store.record_serve(
            self.trip,
            _sample_ranking("REQ_H1"),
            active_schema_version="v3",
            config_hash="cfg_hash_1",
            served_ts=1796265000,
        )
        health = self.store.summarize_health()
        self.assertEqual(health.total_receipts, 1)
        self.assertEqual(health.total_candidates_served, 2)
        self.assertEqual(health.total_fallback_candidates, 1)
        self.assertAlmostEqual(health.fallback_ratio, 0.5, places=4)
        self.assertEqual(health.distinct_config_hashes, ("cfg_hash_1",))

    def test_atomic_export_writes_valid_json_with_matching_sha256(self) -> None:
        self.store.record_serve(
            self.trip,
            _sample_ranking("REQ_EXP"),
            active_schema_version="v3",
            config_hash="cfg_hash_exp",
            served_ts=1796265000,
        )
        out_file = Path(self.tmpdir.name) / "exports" / "receipts_snapshot.json"
        manifest = self.store.export_receipts_atomic_json(out_file)
        self.assertTrue(out_file.is_file())
        raw_bytes = out_file.read_bytes()
        self.assertEqual(hashlib.sha256(raw_bytes).hexdigest(), manifest.sha256)
        self.assertEqual(len(raw_bytes), manifest.byte_size)
        loaded = json.loads(raw_bytes.decode("utf-8"))
        self.assertEqual(len(loaded["receipts"]), 1)
        tmp_leftovers = list(out_file.parent.glob("*.tmp"))
        self.assertEqual(tmp_leftovers, [])

    def test_write_json_atomic_replaces_existing_file_cleanly(self) -> None:
        target = Path(self.tmpdir.name) / "state.json"
        write_json_atomic(target, {"rev": 1})
        digest_2, size_2 = write_json_atomic(target, {"rev": 2, "status": "ok"})
        content = json.loads(target.read_text(encoding="utf-8"))
        self.assertEqual(content["rev"], 2)
        self.assertEqual(len(target.read_bytes()), size_2)
        self.assertEqual(hashlib.sha256(target.read_bytes()).hexdigest(), digest_2)


if __name__ == "__main__":
    unittest.main()
