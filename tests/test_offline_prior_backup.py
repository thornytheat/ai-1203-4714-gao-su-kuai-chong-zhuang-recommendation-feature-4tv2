"""M4 offline_prior_backup 单元测试（覆盖 TRAP-42 历史时间窗先验兜底防未来数据穿越）。"""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from ev_charger_features.offline_prior_backup import (
    DegradeReasonCode,
    OfflinePriorBackupService,
    PriorLevel,
    extract_hour_bucket,
)
from ev_charger_features.schema_version_bridge import CanonicalTelemetryFrame
from ev_charger_features.telemetry_snapshot_db import StationProfile, TelemetrySnapshotDB


def _frame(
    station_id: str,
    event_ts: int,
    *,
    available: int | None = 4,
    queued: int | None = 1,
    live_kw: float | None = 180.0,
    temp_c: float | None = 18.0,
    corridor_id: str = "G2",
) -> CanonicalTelemetryFrame:
    return CanonicalTelemetryFrame(
        station_id=station_id,
        corridor_id=corridor_id,
        event_ts=event_ts,
        source_schema_version="v3",
        target_schema_version="v3",
        available_connectors=available,
        total_connectors=12,
        queued_vehicles=queued,
        rated_power_kw=240.0,
        live_power_kw=live_kw,
        ambient_temp_c=temp_c,
        voltage_v=800.0,
        fault_codes=(),
        sentinel_missing_fields=(),
        migration_notes=(),
        config_hash="cfg_hash_m4",
        frame_digest=f"dig_{station_id}_{event_ts}",
    )


class TestOfflinePriorBackup(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db = TelemetrySnapshotDB(Path(self.tmpdir.name) / "m4.sqlite3", allowed_lateness_seconds=900)
        self.service = OfflinePriorBackupService(self.db, stale_ttl_seconds=600)
        self.profile = StationProfile(
            station_id="G2_YANGCHENG_UP",
            station_name="G2阳澄湖服务区快充站",
            corridor_id="G2",
            km_post=76.0,
            direction="UPBOUND",
            detour_km=0.6,
            total_connectors=12,
            rated_power_kw=240.0,
            voltage_v=800.0,
        )
        self.db.upsert_station(self.profile)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_trap42_no_future_leakage_in_historical_prior_fallback(self) -> None:
        """TRAP-42: 修改或新增 as_of_ts 之后的未来遥测记录，绝不能改变该时刻计算出的先验特征值。"""
        as_of_ts = 1796265000
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 86400, available=5, queued=1, live_kw=190.0))
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 86100, available=3, queued=3, live_kw=170.0))

        prior_before = self.service.compute_historical_prior(self.profile, as_of_ts=as_of_ts)
        resolved_before = self.service.resolve_station_features(self.profile, as_of_ts=as_of_ts)

        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts, available=12, queued=0, live_kw=240.0))
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts + 300, available=0, queued=25, live_kw=40.0))
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts + 86400, available=0, queued=30, live_kw=30.0))

        prior_after = self.service.compute_historical_prior(self.profile, as_of_ts=as_of_ts)
        self.assertEqual(prior_before.to_dict(), prior_after.to_dict())
        self.assertEqual(prior_after.prior_level, PriorLevel.STATION_HOUR_PRIOR)
        self.assertEqual(prior_after.sample_count, 2)
        self.assertLess(prior_after.max_observed_event_ts or 0, as_of_ts)

        self.assertTrue(resolved_before.fallback_used)
        self.assertEqual(resolved_before.degrade_reason, DegradeReasonCode.TELEMETRY_STALE)

    def test_stale_telemetry_falls_back_to_station_hour_prior(self) -> None:
        as_of_ts = 1796265000
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 86400, available=4, queued=2, live_kw=180.0))
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 1500, available=9, queued=0, live_kw=230.0))
        resolved = self.service.resolve_station_features(self.profile, as_of_ts=as_of_ts)
        self.assertTrue(resolved.fallback_used)
        self.assertEqual(resolved.degrade_reason, DegradeReasonCode.TELEMETRY_STALE)
        self.assertEqual(resolved.prior_level, PriorLevel.STATION_HOUR_PRIOR)
        self.assertEqual(resolved.telemetry_age_seconds, 1500)

    def test_missing_station_telemetry_falls_back_to_corridor_hour_prior(self) -> None:
        as_of_ts = 1796265000
        self.db.ingest_frame(_frame("G2_HUAQIAO_UP", as_of_ts - 86400, available=6, queued=1, live_kw=210.0))
        resolved = self.service.resolve_station_features(self.profile, as_of_ts=as_of_ts)
        self.assertTrue(resolved.fallback_used)
        self.assertEqual(resolved.degrade_reason, DegradeReasonCode.TELEMETRY_MISSING)
        self.assertEqual(resolved.prior_level, PriorLevel.CORRIDOR_HOUR_PRIOR)
        self.assertGreater(resolved.prior_sample_count, 0)

    def test_zero_history_falls_back_to_global_conservative_prior(self) -> None:
        as_of_ts = 1796265000
        resolved = self.service.resolve_station_features(self.profile, as_of_ts=as_of_ts, is_holiday_peak=True)
        self.assertTrue(resolved.fallback_used)
        self.assertEqual(resolved.prior_level, PriorLevel.GLOBAL_CONSERVATIVE_PRIOR)
        self.assertGreaterEqual(resolved.queued_vehicles, 3.0)
        self.assertEqual(len(resolved.sequence_points), 1)

    def test_partial_sentinel_live_frame_triggers_partial_fallback(self) -> None:
        as_of_ts = 1796265000
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 86400, available=4, queued=2, live_kw=176.0))
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 60, available=None, queued=None, live_kw=195.0))
        resolved = self.service.resolve_station_features(self.profile, as_of_ts=as_of_ts)
        self.assertTrue(resolved.fallback_used)
        self.assertEqual(resolved.degrade_reason, DegradeReasonCode.TELEMETRY_PARTIAL_SENTINEL)
        self.assertAlmostEqual(resolved.live_power_kw, 195.0, places=3)
        self.assertAlmostEqual(resolved.available_connectors, 4.0, places=3)

    def test_fresh_live_telemetry_with_late_frame_is_tagged(self) -> None:
        as_of_ts = 1796265000
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 60, available=5, queued=1, live_kw=200.0))
        self.db.ingest_frame(_frame("G2_YANGCHENG_UP", as_of_ts - 660, available=3, queued=2, live_kw=185.0))
        resolved = self.service.resolve_station_features(self.profile, as_of_ts=as_of_ts)
        self.assertFalse(resolved.fallback_used)
        self.assertEqual(resolved.degrade_reason, DegradeReasonCode.LIVE_WITH_LATE_FRAME)
        self.assertEqual(resolved.late_frame_count, 1)
        self.assertEqual(len(resolved.sequence_points), 2)

    def test_hour_bucket_uses_utc_plus_eight_consistently(self) -> None:
        self.assertEqual(extract_hour_bucket(1796265000), extract_hour_bucket(1796178600))
        self.assertIn(extract_hour_bucket(1796265000), range(24))


if __name__ == "__main__":
    unittest.main()
