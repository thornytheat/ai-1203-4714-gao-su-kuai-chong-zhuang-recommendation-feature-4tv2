"""M3 schema_version_bridge 单元测试（覆盖 TRAP-17 schema 演进桥接与 TRAP-54 DAG 环检测及缓存失效）。"""

from __future__ import annotations

import json
from pathlib import Path
import unittest

from ev_charger_features.schema_version_bridge import (
    FeatureGraphCycleError,
    SchemaMigrationRule,
    SchemaRegistrySpec,
    SchemaVersionBridge,
    validate_feature_graph_dag,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestSchemaVersionBridge(unittest.TestCase):
    def setUp(self) -> None:
        with (PROJECT_ROOT / "configs" / "schema_registry.json").open("r", encoding="utf-8") as handle:
            self.raw_cfg = json.load(handle)
        self.bridge = SchemaVersionBridge.from_config_dict(self.raw_cfg)

    def test_trap17_schema_evolution_column_rename_and_type_widening(self) -> None:
        """TRAP-17: v1/v2 旧列名改名与类型放宽（字符串功率、毫秒时间戳、布尔告警）无 KeyError 正常映射。"""
        v1_payload = {
            "schema_version": "v1",
            "pile_id": "g2_meicun_up",
            "highway_id": "g2",
            "ts": 1796264760,
            "free_guns": 4.0,
            "total_guns": "14",
            "wait_cars": "1",
            "kw_max": "180kW",
            "avg_kw": "148.5kW",
            "temp_c": "16.5℃",
            "fault_flag": True,
        }
        out_v1 = self.bridge.bridge(v1_payload)
        frame_v1 = out_v1.frame
        self.assertEqual(frame_v1.station_id, "G2_MEICUN_UP")
        self.assertEqual(frame_v1.corridor_id, "G2")
        self.assertEqual(frame_v1.available_connectors, 4)
        self.assertEqual(frame_v1.total_connectors, 14)
        self.assertEqual(frame_v1.queued_vehicles, 1)
        self.assertAlmostEqual(frame_v1.live_power_kw or 0.0, 148.5, places=3)
        self.assertEqual(frame_v1.fault_codes, ("E_LEGACY_FAULT",))
        self.assertIn("rename:pile_id->station_id", frame_v1.migration_notes)

        v2_payload = {
            "schema_version": "v2",
            "site_code": "G2_YANGCHENG_UP",
            "corridor_code": "G2",
            "event_time": 1796264820000,
            "idle_plugs": "3",
            "plug_capacity": "12",
            "queue_len": "2",
            "nominal_power_kw": "240",
            "output_kw": "188.5",
            "ambient_temp": "17.2",
            "fault_tags": "E01, E05",
        }
        out_v2 = self.bridge.bridge(v2_payload)
        self.assertEqual(out_v2.frame.event_ts, 1796264820)
        self.assertEqual(out_v2.frame.fault_codes, ("E01", "E05"))
        self.assertIn("converted_ms_to_sec:event_ts", out_v2.frame.migration_notes)

    def test_trap54_dag_cycle_detection_and_config_change_cache_invalidation(self) -> None:
        """TRAP-54: 计算图环依赖必须报错阻断，修改上游缩放系数后缓存必须自动失效并重算。"""
        cyclic_edges = [
            ("raw_telemetry", "schema_bridge"),
            ("schema_bridge", "prior_fallback"),
            ("prior_fallback", "schema_bridge"),
        ]
        with self.assertRaises(FeatureGraphCycleError) as ctx:
            validate_feature_graph_dag(cyclic_edges)
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 2)

        sample_v1 = {
            "schema_version": "v1",
            "pile_id": "G2_HUAQIAO_UP",
            "highway_id": "G2",
            "ts": 1796264800,
            "free_guns": 5,
            "total_guns": 16,
            "wait_cars": 1,
            "kw_max": 360,
            "avg_kw": 200.0,
            "temp_c": 18.0,
            "fault_flag": False,
        }
        first_out = self.bridge.bridge(sample_v1, upstream_digest="batch_a")
        self.assertFalse(first_out.cache_hit)
        self.assertAlmostEqual(first_out.frame.live_power_kw or 0.0, 200.0, places=3)

        second_out = self.bridge.bridge(sample_v1, upstream_digest="batch_a")
        self.assertTrue(second_out.cache_hit)

        updated_cfg = json.loads(json.dumps(self.raw_cfg))
        updated_cfg["schema_versions"]["v1"]["power_scale_factor"] = 0.85
        updated_rules = {}
        for ver_name, ver_body in updated_cfg["schema_versions"].items():
            aliases = {key: tuple(vals) for key, vals in ver_body["field_aliases"].items()}
            updated_rules[ver_name] = SchemaMigrationRule(
                version=ver_name,
                description=ver_body["description"],
                field_aliases=aliases,
                power_scale_factor=float(ver_body["power_scale_factor"]),
                default_voltage_v=float(ver_body["default_voltage_v"]),
            )
        new_spec = SchemaRegistrySpec(
            code_version=updated_cfg["code_version"],
            active_schema_version=updated_cfg["active_schema_version"],
            null_sentinels=frozenset(item.lower() for item in updated_cfg["null_sentinels"]),
            rules=updated_rules,
            feature_graph_edges=tuple((edge[0], edge[1]) for edge in updated_cfg["feature_graph_edges"]),
        )
        old_hash = self.bridge.config_hash
        new_hash = self.bridge.update_spec(new_spec)
        self.assertNotEqual(old_hash, new_hash)

        third_out = self.bridge.bridge(sample_v1, upstream_digest="batch_a")
        self.assertFalse(third_out.cache_hit)
        self.assertEqual(third_out.invalidation_reason, "upstream_config_or_version_changed")
        self.assertAlmostEqual(third_out.frame.live_power_kw or 0.0, 170.0, places=3)
        self.assertEqual(self.bridge.cache_stats().invalidations, 1)

    def test_upstream_digest_change_forces_cache_miss(self) -> None:
        payload = {
            "schema_version": "v3",
            "station_id": "G2_HUAQIAO_UP",
            "corridor_id": "G2",
            "event_ts": 1796264900,
            "available_connectors": 6,
            "total_connectors": 16,
            "queued_vehicles": 0,
            "rated_power_kw": 360.0,
            "live_power_kw": 260.0,
            "ambient_temp_c": 18.0,
            "voltage_v": 800.0,
            "fault_codes": [],
        }
        first = self.bridge.bridge(payload, upstream_digest="rev_1")
        second = self.bridge.bridge(payload, upstream_digest="rev_2")
        self.assertFalse(first.cache_hit)
        self.assertFalse(second.cache_hit)
        self.assertEqual(second.invalidation_reason, "upstream_config_or_version_changed")

    def test_auto_detect_schema_version_without_explicit_header(self) -> None:
        implicit_v1 = {
            "pile_id": "G2_XIZHANG_UP",
            "highway_id": "G2",
            "ts": 1796264800,
            "free_guns": 2,
            "total_guns": 8,
            "wait_cars": 0,
            "kw_max": 120,
            "avg_kw": 95,
        }
        out = self.bridge.bridge(implicit_v1)
        self.assertEqual(out.frame.source_schema_version, "v1")
        self.assertEqual(out.frame.voltage_v, 500.0)

    def test_sentinel_values_in_telemetry_stay_none_not_zero(self) -> None:
        payload = {
            "schema_version": "v2",
            "site_code": "G2_YANGCHENG_UP",
            "corridor_code": "G2",
            "event_time": "2026-12-03T02:28:00Z",
            "idle_plugs": "未知",
            "plug_capacity": "12",
            "queue_len": "N/A",
            "nominal_power_kw": "240",
            "output_kw": "-",
            "ambient_temp": "NULL",
            "fault_tags": "OK",
        }
        frame = self.bridge.bridge(payload).frame
        self.assertIsNone(frame.available_connectors)
        self.assertIsNone(frame.queued_vehicles)
        self.assertIsNone(frame.live_power_kw)
        self.assertIsNone(frame.ambient_temp_c)
        self.assertFalse(frame.has_core_live_metrics())
        self.assertIn("available_connectors", frame.sentinel_missing_fields)

    def test_available_connectors_clamped_to_total_connectors(self) -> None:
        payload = {
            "schema_version": "v3",
            "station_id": "G2_HUAQIAO_UP",
            "corridor_id": "G2",
            "event_ts": 1796264800,
            "available_connectors": 22,
            "total_connectors": 16,
            "queued_vehicles": 0,
            "rated_power_kw": 360.0,
            "live_power_kw": 250.0,
            "ambient_temp_c": 18.0,
            "voltage_v": 800.0,
            "fault_codes": [],
        }
        frame = self.bridge.bridge(payload).frame
        self.assertEqual(frame.available_connectors, 16)
        self.assertIn("clamped_available:22->16", frame.migration_notes)

    def test_missing_station_id_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            self.bridge.bridge({"schema_version": "v2", "site_code": "-", "event_time": 1796264800})


if __name__ == "__main__":
    unittest.main()
