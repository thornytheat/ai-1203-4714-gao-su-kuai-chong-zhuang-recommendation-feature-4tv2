"""M1 trip_context_codec 单元测试（覆盖 TRAP-07 空值哨兵三态区分与脏数据隔离）。"""

from __future__ import annotations

import unittest

from ev_charger_features.trip_context_codec import (
    FieldState,
    TripContextCodec,
    aggregate_valid_metric,
    classify_sentinel_float,
    classify_sentinel_int,
    is_null_sentinel,
)


class TestTripContextCodec(unittest.TestCase):
    def setUp(self) -> None:
        self.codec = TripContextCodec()

    def test_trap07_sentinel_tristate_and_aggregate_exclusion(self) -> None:
        """TRAP-07: 空值哨兵 '-', 'N/A', 'NULL', '未知', '' 必须归入 MISSING，绝不被转为 0 参与合计。"""
        sentinels = ["-", "N/A", "NULL", "未知", "", "  --  ", None]
        for raw_token in sentinels:
            self.assertTrue(is_null_sentinel(raw_token), msg=f"expected sentinel for {raw_token!r}")
            parsed = classify_sentinel_float("soc_pct", raw_token, min_value=0.0, max_value=100.0)
            self.assertEqual(parsed.state, FieldState.MISSING)
            self.assertIsNone(parsed.value)

        zero_field = classify_sentinel_float("soc_pct", 0.0, min_value=0.0, max_value=100.0)
        self.assertEqual(zero_field.state, FieldState.VALID)
        self.assertEqual(zero_field.value, 0.0)

        batch_payloads = [
            {
                "request_id": "R1",
                "vehicle_id": "V1",
                "corridor_id": "G2",
                "current_km_post": 30.0,
                "query_ts": 1796265000,
                "soc_pct": 20.0,
                "battery_kwh": 80.0,
            },
            {
                "request_id": "R2",
                "vehicle_id": "V2",
                "corridor_id": "G2",
                "current_km_post": 40.0,
                "query_ts": 1796265000,
                "soc_pct": 40.0,
                "battery_kwh": 100.0,
            },
            {
                "request_id": "R3",
                "vehicle_id": "V3",
                "corridor_id": "G2",
                "current_km_post": 50.0,
                "query_ts": 1796265000,
                "soc_pct": "-",
                "battery_kwh": "N/A",
            },
            {
                "request_id": "R4",
                "vehicle_id": "V4",
                "corridor_id": "G2",
                "current_km_post": 60.0,
                "query_ts": 1796265000,
                "soc_pct": "未知",
                "battery_kwh": "NULL",
            },
        ]
        summary = self.codec.decode_batch(batch_payloads)
        self.assertEqual(summary.accepted_count, 4)
        self.assertEqual(summary.valid_soc_count, 2)
        self.assertAlmostEqual(summary.mean_valid_soc_pct or 0.0, 30.0, places=6)
        self.assertEqual(summary.valid_battery_count, 2)
        self.assertAlmostEqual(summary.sum_valid_battery_kwh, 180.0, places=6)
        self.assertEqual(summary.sentinel_field_hits.get("soc_pct"), 2)
        self.assertEqual(summary.sentinel_field_hits.get("battery_kwh"), 2)

    def test_valid_trip_context_energy_and_range_derivation(self) -> None:
        result = self.codec.decode(
            {
                "request_id": "REQ_100",
                "vehicle_id": "VIN_001",
                "corridor_id": "g2",
                "current_km_post": 45.5,
                "direction": "upbound",
                "query_ts": "2026-12-03T02:30:00Z",
                "soc_pct": "25%",
                "target_soc_pct": 85.0,
                "battery_kwh": 100.0,
                "vehicle_voltage_v": 800.0,
                "preferred_power_kw": 240.0,
                "max_detour_km": 4.5,
                "ambient_temp_c": 18.0,
                "is_holiday_peak": "true",
            }
        )
        self.assertTrue(result.accepted)
        self.assertIsNotNone(result.context)
        ctx = result.context
        assert ctx is not None
        self.assertEqual(ctx.corridor_id, "G2")
        self.assertEqual(ctx.direction, "UPBOUND")
        self.assertTrue(ctx.is_holiday_peak)
        self.assertAlmostEqual(ctx.energy_needed_kwh(), 60.0, places=3)
        self.assertGreater(ctx.estimated_remaining_range_km(), 120.0)

    def test_cold_temperature_reduces_remaining_range_estimate(self) -> None:
        warm = self.codec.decode(
            {
                "request_id": "REQ_WARM",
                "vehicle_id": "VIN_W",
                "corridor_id": "G2",
                "current_km_post": 10.0,
                "query_ts": 1796265000,
                "soc_pct": 40.0,
                "battery_kwh": 80.0,
                "ambient_temp_c": 22.0,
            }
        ).context
        cold = self.codec.decode(
            {
                "request_id": "REQ_COLD",
                "vehicle_id": "VIN_C",
                "corridor_id": "G2",
                "current_km_post": 10.0,
                "query_ts": 1796265000,
                "soc_pct": 40.0,
                "battery_kwh": 80.0,
                "ambient_temp_c": -8.0,
            }
        ).context
        assert warm is not None and cold is not None
        self.assertLess(cold.estimated_remaining_range_km(), warm.estimated_remaining_range_km())

    def test_dirty_record_quarantined_on_invalid_primary_keys(self) -> None:
        result = self.codec.decode(
            {
                "request_id": "REQ_BAD",
                "vehicle_id": "未知",
                "corridor_id": "",
                "current_km_post": -12.0,
                "direction": "LEFT",
                "query_ts": "bad-date",
                "soc_pct": 120.0,
            }
        )
        self.assertFalse(result.accepted)
        self.assertIsNone(result.context)
        self.assertIsNotNone(result.quarantined)
        assert result.quarantined is not None
        joined = "|".join(result.quarantined.reasons)
        self.assertIn("vehicle_id", joined)
        self.assertIn("current_km_post", joined)
        self.assertIn("soc_pct", joined)

    def test_classify_sentinel_int_rejects_fractional_and_boolean(self) -> None:
        frac = classify_sentinel_int("queued", 2.7, min_value=0, max_value=50)
        self.assertEqual(frac.state, FieldState.INVALID)
        boolean_val = classify_sentinel_int("queued", True, min_value=0, max_value=50)
        self.assertEqual(boolean_val.state, FieldState.INVALID)
        valid_int = classify_sentinel_int("queued", "6", min_value=0, max_value=50)
        self.assertEqual(valid_int.state, FieldState.VALID)
        self.assertEqual(valid_int.value, 6)

    def test_aggregate_valid_metric_handles_all_missing_safely(self) -> None:
        fields = [
            classify_sentinel_float("soc_pct", "N/A"),
            classify_sentinel_float("soc_pct", "NULL"),
            classify_sentinel_float("soc_pct", "bad_text"),
        ]
        agg = aggregate_valid_metric(fields)
        self.assertEqual(agg["valid_count"], 0)
        self.assertEqual(agg["missing_count"], 2)
        self.assertEqual(agg["invalid_count"], 1)
        self.assertEqual(agg["sum"], 0.0)
        self.assertIsNone(agg["mean"])

    def test_millisecond_timestamp_coercion_and_serialization(self) -> None:
        result = self.codec.decode(
            {
                "request_id": "REQ_MS",
                "vehicle_id": "VIN_MS",
                "corridor_id": "G15",
                "current_km_post": 100.0,
                "query_ts": 1796265000000,
                "soc_pct": 0.0,
                "battery_kwh": 75.0,
            }
        )
        self.assertTrue(result.accepted)
        assert result.context is not None
        self.assertEqual(result.context.query_ts, 1796265000)
        self.assertEqual(result.context.soc_pct.state, FieldState.VALID)
        self.assertEqual(result.context.effective_soc_pct(), 0.0)
        serialized = result.context.to_dict()
        self.assertEqual(serialized["request_id"], "REQ_MS")


if __name__ == "__main__":
    unittest.main()
