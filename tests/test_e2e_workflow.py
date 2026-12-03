"""端到端工作流测试：覆盖 M1..M7 串联、CLI 正常/脏数据演示与纯标准库 HTTP API 实测。"""

from __future__ import annotations

import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

from ev_charger_features.bootstrap import bootstrap_sample_workspace
from ev_charger_features.cli import main as cli_main
from ev_charger_features.http_api import create_http_server
from ev_charger_features.pipeline import ChargerRecommendationPipeline

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestEndToEndWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmpdir.name) / "runtime_data"
        self.pipeline = ChargerRecommendationPipeline.from_dirs(
            config_dir=PROJECT_ROOT / "configs",
            data_dir=self.data_dir,
            sample_data_dir=PROJECT_ROOT / "sample_data",
        )

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_e2e_normal_pipeline_multi_version_and_missing_station_fallback(self) -> None:
        boot = bootstrap_sample_workspace(self.pipeline, include_dirty=False)
        self.assertEqual(boot["registered_stations"], 6)
        self.assertGreaterEqual(boot["normal_ingested"], 6)

        outcome = self.pipeline.recommend(
            {
                "request_id": "E2E_NORM_1",
                "vehicle_id": "VIN_E2E_1",
                "corridor_id": "G2",
                "current_km_post": 22.0,
                "direction": "UPBOUND",
                "query_ts": 1796265000,
                "soc_pct": 28.0,
                "target_soc_pct": 80.0,
                "battery_kwh": 95.0,
                "vehicle_voltage_v": 800.0,
                "preferred_power_kw": 240.0,
                "max_detour_km": 4.0,
                "ambient_temp_c": 17.5,
            }
        )
        self.assertTrue(outcome.accepted)
        assert outcome.ranking is not None and outcome.audit_receipt is not None
        self.assertGreaterEqual(outcome.ranking.released_count, 3)
        by_id = {cand.station_id: cand for cand in outcome.ranking.candidates}
        self.assertEqual(by_id["G2_XIZHANG_UP"].degrade_reason, "TELEMETRY_MISSING")
        self.assertTrue(by_id["G2_XIZHANG_UP"].fallback_used)
        self.assertEqual(by_id["G2_MEICUN_UP"].source_schema_version, "v1")
        self.assertEqual(by_id["G2_YANGCHENG_UP"].source_schema_version, "v2")

    def test_e2e_dirty_stream_handles_late_frames_sentinels_and_ood_rejection(self) -> None:
        boot = bootstrap_sample_workspace(self.pipeline, include_dirty=True)
        self.assertEqual(boot["dirty_rejected"], 1)
        self.assertGreaterEqual(boot["dirty_late_accepted"], 1)
        self.assertGreaterEqual(boot["dirty_late_expired"], 1)

        outcome = self.pipeline.recommend(
            {
                "request_id": "E2E_DIRTY_1",
                "vehicle_id": "VIN_E2E_2",
                "corridor_id": "G2",
                "current_km_post": 25.0,
                "direction": "UPBOUND",
                "query_ts": 1796265000,
                "soc_pct": "N/A",
                "battery_kwh": "-",
                "ambient_temp_c": "未知",
                "is_holiday_peak": True,
            }
        )
        self.assertTrue(outcome.accepted)
        assert outcome.ranking is not None
        by_id = {cand.station_id: cand for cand in outcome.ranking.candidates}
        self.assertTrue(by_id["G2_LUZHI_OOD_UP"].ood_rejected)
        self.assertFalse(by_id["G2_LUZHI_OOD_UP"].release_allowed)
        self.assertEqual(by_id["G2_YANGCHENG_UP"].degrade_reason, "TELEMETRY_PARTIAL_SENTINEL")
        self.assertEqual(by_id["G2_HUAQIAO_UP"].degrade_reason, "LIVE_WITH_LATE_FRAME")

    def test_cli_demo_normal_and_dirty_modes_with_atomic_export(self) -> None:
        export_path = self.data_dir / "cli_dirty_export.json"
        stdout_buf = io.StringIO()
        with patch("sys.stdout", stdout_buf):
            exit_code = cli_main(
                [
                    "--config-dir",
                    str(PROJECT_ROOT / "configs"),
                    "--data-dir",
                    str(self.data_dir),
                    "--sample-dir",
                    str(PROJECT_ROOT / "sample_data"),
                    "demo",
                    "--mode",
                    "dirty",
                    "--export-json",
                    str(export_path),
                ]
            )
        self.assertEqual(exit_code, 0)
        payload = json.loads(stdout_buf.getvalue())
        self.assertEqual(payload["mode"], "dirty")
        self.assertEqual(payload["accepted_queries"], 2)
        self.assertEqual(payload["quarantined_queries"], 1)
        self.assertTrue(export_path.is_file())

    def test_http_api_healthz_routes_recommend_and_audit_export(self) -> None:
        bootstrap_sample_workspace(self.pipeline, include_dirty=True)
        server = create_http_server(self.pipeline, host="127.0.0.1", port=0)
        port = server.server_address[1]
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        base_url = f"http://127.0.0.1:{port}"

        try:
            with urllib.request.urlopen(f"{base_url}/healthz", timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["telemetry_journal_mode"], "wal")

            with urllib.request.urlopen(f"{base_url}/routes", timeout=5) as resp:
                routes_doc = json.loads(resp.read().decode("utf-8"))
                paths = {item["path"] for item in routes_doc["routes"]}
                self.assertIn("/api/v1/recommend", paths)
                self.assertIn("/api/v1/audit/export", paths)

            req_body = json.dumps(
                {
                    "request_id": "HTTP_REQ_01",
                    "vehicle_id": "VIN_HTTP_1",
                    "corridor_id": "G2",
                    "current_km_post": 24.0,
                    "direction": "UPBOUND",
                    "query_ts": 1796265000,
                    "soc_pct": 30.0,
                    "battery_kwh": 90.0,
                    "top_k": 5,
                }
            ).encode("utf-8")
            rec_req = urllib.request.Request(
                f"{base_url}/api/v1/recommend",
                data=req_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(rec_req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                rec_doc = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(rec_doc["accepted"])
                receipt_id = rec_doc["audit_receipt"]["receipt_id"]

            with urllib.request.urlopen(
                f"{base_url}/api/v1/audit/receipts?receipt_id={receipt_id}",
                timeout=5,
            ) as resp:
                receipt_doc = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(receipt_doc["request_id"], "HTTP_REQ_01")

            exp_req = urllib.request.Request(
                f"{base_url}/api/v1/audit/export",
                data=json.dumps({"filename": "http_export.json"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(exp_req, timeout=5) as resp:
                exp_doc = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(exp_doc["receipt_count"], 1)
                self.assertTrue(Path(exp_doc["output_path"]).is_file())
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=3)

    def test_http_api_returns_422_on_quarantined_trip_payload(self) -> None:
        server = create_http_server(self.pipeline, host="127.0.0.1", port=0)
        port = server.server_address[1]
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            bad_req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/recommend",
                data=json.dumps({"request_id": "BAD_1", "vehicle_id": "-", "corridor_id": "G2"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(bad_req, timeout=5)
            self.assertEqual(ctx.exception.code, 422)
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=3)

    def test_stale_query_timestamp_triggers_full_corridor_fallback(self) -> None:
        bootstrap_sample_workspace(self.pipeline, include_dirty=False)
        stale_outcome = self.pipeline.recommend(
            {
                "request_id": "E2E_STALE_ALL",
                "vehicle_id": "VIN_STALE",
                "corridor_id": "G2",
                "current_km_post": 20.0,
                "direction": "UPBOUND",
                "query_ts": 1796266500,
                "soc_pct": 35.0,
                "battery_kwh": 85.0,
            }
        )
        self.assertTrue(stale_outcome.accepted)
        assert stale_outcome.ranking is not None
        self.assertEqual(stale_outcome.ranking.fallback_station_count, len(stale_outcome.ranking.candidates))
        for cand in stale_outcome.ranking.candidates:
            self.assertTrue(cand.fallback_used)


if __name__ == "__main__":
    unittest.main()
