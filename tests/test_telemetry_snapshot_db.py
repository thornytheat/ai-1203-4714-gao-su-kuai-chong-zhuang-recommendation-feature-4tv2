"""M2 telemetry_snapshot_db 单元测试（覆盖 TRAP-13 乱序迟到遥测水位线迟到窗显式标注）。"""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from ev_charger_features.schema_version_bridge import CanonicalTelemetryFrame
from ev_charger_features.telemetry_snapshot_db import (
    ArrivalStatus,
    StationProfile,
    TelemetrySnapshotDB,
)


def _make_frame(
    station_id: str,
    event_ts: int,
    *,
    available: int = 4,
    queued: int = 1,
    live_kw: float = 180.0,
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
        ambient_temp_c=18.0,
        voltage_v=800.0,
        fault_codes=(),
        sentinel_missing_fields=(),
        migration_notes=(),
        config_hash="cfg_test_hash",
        frame_digest=f"digest_{station_id}_{event_ts}",
    )


class TestTelemetrySnapshotDB(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "telemetry.sqlite3"
        self.db = TelemetrySnapshotDB(self.db_path, allowed_lateness_seconds=900)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_trap13_late_out_of_order_ten_minutes_accepted_and_tagged(self) -> None:
        """TRAP-13: 水位线推进后迟到 10 分钟（600s <= 900s）的乱序遥测帧必须被接纳并显式标注。"""
        t_head = 1796265000
        first = self.db.ingest_frame(_make_frame("G2_HUAQIAO_UP", t_head, available=6, queued=0))
        self.assertEqual(first.arrival_status, ArrivalStatus.ON_TIME)
        self.assertEqual(first.lateness_seconds, 0)

        late_10m_ts = t_head - 600
        late_receipt = self.db.ingest_frame(_make_frame("G2_HUAQIAO_UP", late_10m_ts, available=3, queued=2))
        self.assertEqual(late_receipt.arrival_status, ArrivalStatus.LATE_ACCEPTED)
        self.assertEqual(late_receipt.lateness_seconds, 600)
        self.assertTrue(late_receipt.included_in_window)
        self.assertEqual(late_receipt.watermark_ts, t_head)

        window_rows = self.db.query_window_snapshots(
            "G2_HUAQIAO_UP",
            start_ts=t_head - 900,
            end_ts=t_head,
        )
        self.assertEqual(len(window_rows), 2)
        self.assertEqual(window_rows[0].event_ts, late_10m_ts)
        self.assertEqual(window_rows[0].arrival_status, ArrivalStatus.LATE_ACCEPTED)
        self.assertTrue(window_rows[0].is_late)
        self.assertEqual(window_rows[1].event_ts, t_head)
        self.assertEqual(window_rows[1].arrival_status, ArrivalStatus.ON_TIME)

    def test_beyond_allowed_lateness_window_marked_expired_and_isolated(self) -> None:
        t_head = 1796265000
        self.db.ingest_frame(_make_frame("G2_HUAQIAO_UP", t_head))
        expired_receipt = self.db.ingest_frame(_make_frame("G2_HUAQIAO_UP", t_head - 1200))
        self.assertEqual(expired_receipt.arrival_status, ArrivalStatus.LATE_EXPIRED)
        self.assertEqual(expired_receipt.lateness_seconds, 1200)
        self.assertFalse(expired_receipt.included_in_window)

        accepted_only = self.db.query_window_snapshots("G2_HUAQIAO_UP", start_ts=t_head - 1500, end_ts=t_head)
        self.assertEqual(len(accepted_only), 1)
        all_rows = self.db.query_window_snapshots(
            "G2_HUAQIAO_UP",
            start_ts=t_head - 1500,
            end_ts=t_head,
            include_expired=True,
        )
        self.assertEqual(len(all_rows), 2)

    def test_sqlite_wal_journal_mode_enabled(self) -> None:
        self.assertEqual(self.db.journal_mode(), "wal")

    def test_station_catalog_upsert_and_direction_filtering(self) -> None:
        stations = [
            StationProfile("S1", "站点一", "G2", 50.0, "UPBOUND", 0.5, 10, 240.0, 800.0),
            StationProfile("S2", "站点二", "G2", 80.0, "DOWNBOUND", 0.6, 8, 180.0, 750.0),
            StationProfile("S3", "站点三", "G2", 110.0, "BOTH", 0.8, 12, 360.0, 800.0),
        ]
        inserted = self.db.upsert_stations(stations)
        self.assertEqual(inserted, 3)
        up_list = self.db.list_stations(corridor_id="G2", direction="UPBOUND")
        self.assertEqual([item.station_id for item in up_list], ["S1", "S3"])

    def test_watermark_state_counters_track_all_arrival_classes(self) -> None:
        base_ts = 1796265000
        self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base_ts))
        self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base_ts + 120))
        self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base_ts - 300))
        self.db.ingest_frame(_make_frame("G2_MEICUN_UP", base_ts - 2000))
        state = self.db.get_watermark_state("G2_MEICUN_UP")
        self.assertIsNotNone(state)
        assert state is not None
        self.assertEqual(state.watermark_ts, base_ts + 120)
        self.assertEqual(state.on_time_count, 2)
        self.assertEqual(state.late_accepted_count, 1)
        self.assertEqual(state.late_expired_count, 1)

    def test_latest_snapshot_respects_as_of_cutoff(self) -> None:
        self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", 1796264000, available=5))
        self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", 1796264600, available=2))
        self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", 1796265500, available=9))
        snap = self.db.get_latest_snapshot_at("G2_YANGCHENG_UP", as_of_ts=1796265000)
        self.assertIsNotNone(snap)
        assert snap is not None
        self.assertEqual(snap.event_ts, 1796264600)
        self.assertEqual(snap.available_connectors, 2)

    def test_query_historical_snapshots_before_excludes_equal_and_future(self) -> None:
        cutoff = 1796265000
        self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", cutoff - 100))
        self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", cutoff))
        self.db.ingest_frame(_make_frame("G2_YANGCHENG_UP", cutoff + 100))
        history = self.db.query_historical_snapshots_before(as_of_ts=cutoff, station_id="G2_YANGCHENG_UP")
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0].event_ts, cutoff - 100)


if __name__ == "__main__":
    unittest.main()
