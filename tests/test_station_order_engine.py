"""M6 station_order_engine 单元测试（覆盖 TRAP-44 温度缩放置信度校准降低 ECE 与 OOD 拒识）。"""

from __future__ import annotations

import unittest

from ev_charger_features.offline_prior_backup import (
    DegradeReasonCode,
    PriorLevel,
    ResolvedStationFeatures,
    TelemetrySequencePoint,
)
from ev_charger_features.queue_wait_predictor import QueueWaitPredictor
from ev_charger_features.station_order_engine import (
    RankingPolicyConfig,
    StationOrderEngine,
    apply_temperature_sigmoid,
    compute_expected_calibration_error,
    fit_temperature_scaling,
)
from ev_charger_features.trip_context_codec import TripContextCodec


def _station_feat(
    station_id: str,
    km_post: float,
    *,
    detour_km: float = 0.5,
    available: float = 5.0,
    queued: float = 0.0,
    rated_kw: float = 240.0,
    live_kw: float = 210.0,
    temp_c: float = 18.0,
    fallback_used: bool = False,
    late_count: int = 0,
) -> ResolvedStationFeatures:
    return ResolvedStationFeatures(
        station_id=station_id,
        station_name=f"服务区_{station_id}",
        corridor_id="G2",
        km_post=km_post,
        direction="UPBOUND",
        detour_km=detour_km,
        total_connectors=12,
        rated_power_kw=rated_kw,
        voltage_v=800.0,
        available_connectors=available,
        queued_vehicles=queued,
        live_power_kw=live_kw,
        ambient_temp_c=temp_c,
        fault_codes=(),
        fallback_used=fallback_used,
        degrade_reason=DegradeReasonCode.TELEMETRY_STALE if fallback_used else DegradeReasonCode.LIVE_OK,
        prior_level=PriorLevel.STATION_HOUR_PRIOR if fallback_used else PriorLevel.NONE,
        prior_sample_count=4 if fallback_used else 0,
        prior_cutoff_ts=1796265000,
        latest_event_ts=1796264900,
        telemetry_age_seconds=100,
        source_schema_version="v3",
        config_hash="cfg_m6",
        frame_digest=f"dig_{station_id}",
        late_frame_count=late_count,
        sequence_points=(
            TelemetrySequencePoint(
                event_ts=1796264900,
                available_ratio=min(1.0, available / 12.0),
                queued_vehicles=queued,
                live_power_kw=live_kw,
                fault_ratio=0.0,
            ),
        ),
    )


class TestStationOrderEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = StationOrderEngine(RankingPolicyConfig(calibration_temperature=1.85))
        self.predictor = QueueWaitPredictor()
        self.trip = TripContextCodec().decode(
            {
                "request_id": "REQ_M6",
                "vehicle_id": "VIN_M6",
                "corridor_id": "G2",
                "current_km_post": 20.0,
                "direction": "UPBOUND",
                "query_ts": 1796265000,
                "soc_pct": 30.0,
                "target_soc_pct": 80.0,
                "battery_kwh": 90.0,
                "vehicle_voltage_v": 800.0,
                "preferred_power_kw": 240.0,
                "max_detour_km": 4.0,
                "ambient_temp_c": 18.0,
            }
        ).context
        assert self.trip is not None

    def test_trap44_temperature_calibration_reduces_ece_and_rejects_ood(self) -> None:
        """TRAP-44: 温度缩放必须显著降低 ECE，且合成 OOD 站点必须触发显式拒识并禁止高置信放行。"""
        overconfident_logits = [
            4.8, 4.5, 4.2, 3.9, 3.6, 3.3, 3.0, 2.7, 2.4, 2.1,
            1.8, 1.5, 1.2, 0.9, 0.6, -0.6, -0.9, -1.2, -1.5, -1.8,
            -2.1, -2.4, -2.7, -3.0, -3.3, -3.6, -3.9, -4.2, -4.5, -4.8,
        ]
        validation_labels = [
            1, 1, 0, 1, 1, 0, 1, 1, 0, 1,
            1, 0, 1, 0, 1, 0, 1, 0, 0, 1,
            0, 0, 1, 0, 0, 1, 0, 0, 0, 0,
        ]
        report = fit_temperature_scaling(overconfident_logits, validation_labels, num_bins=6)
        self.assertGreater(report.temperature, 1.2)
        self.assertLess(report.calibrated_ece, report.raw_ece)
        self.assertLess(report.calibrated_nll, report.raw_nll)

        in_domain = _station_feat("G2_NORMAL_UP", km_post=55.0, available=6.0, queued=0.0, live_kw=220.0)
        ood_station = _station_feat(
            "G2_OOD_DRIFT",
            km_post=58.0,
            available=6.0,
            queued=42.0,
            rated_kw=980.0,
            live_kw=980.0,
            temp_c=84.0,
        )
        preds = self.predictor.predict_batch(self.trip, [in_domain, ood_station])
        result = self.engine.rank_stations(self.trip, [in_domain, ood_station], preds, top_k=5)

        by_id = {cand.station_id: cand for cand in result.candidates}
        self.assertFalse(by_id["G2_NORMAL_UP"].ood_rejected)
        self.assertTrue(by_id["G2_NORMAL_UP"].release_allowed)
        self.assertTrue(by_id["G2_OOD_DRIFT"].ood_rejected)
        self.assertFalse(by_id["G2_OOD_DRIFT"].release_allowed)
        self.assertLessEqual(by_id["G2_OOD_DRIFT"].calibrated_confidence, 0.15)
        self.assertEqual(result.candidates[0].station_id, "G2_NORMAL_UP")
        self.assertEqual(result.ood_rejected_count, 1)

    def test_fallback_degraded_station_ranks_below_healthy_equivalent(self) -> None:
        live_st = _station_feat("G2_LIVE", km_post=55.0, available=5.0, queued=1.0, fallback_used=False)
        stale_st = _station_feat("G2_STALE", km_post=55.0, available=5.0, queued=1.0, fallback_used=True)
        preds = self.predictor.predict_batch(self.trip, [stale_st, live_st])
        result = self.engine.rank_stations(self.trip, [stale_st, live_st], preds)
        self.assertEqual(result.candidates[0].station_id, "G2_LIVE")
        self.assertGreater(
            result.candidates[0].calibrated_confidence,
            result.candidates[1].calibrated_confidence,
        )

    def test_unreachable_station_beyond_battery_range_is_not_released(self) -> None:
        far_station = _station_feat("G2_TOO_FAR", km_post=380.0, available=8.0, queued=0.0)
        preds = self.predictor.predict_batch(self.trip, [far_station])
        result = self.engine.rank_stations(self.trip, [far_station], preds)
        self.assertLess(result.candidates[0].remaining_range_margin_km, 0.0)
        self.assertFalse(result.candidates[0].release_allowed)

    def test_station_behind_vehicle_direction_triggers_ood(self) -> None:
        behind = _station_feat("G2_BEHIND", km_post=2.0, available=6.0, queued=0.0)
        preds = self.predictor.predict_batch(self.trip, [behind])
        result = self.engine.rank_stations(self.trip, [behind], preds)
        self.assertTrue(result.candidates[0].ood_rejected)
        self.assertIn("station_behind_vehicle_direction", result.candidates[0].ood_assessment.reasons)

    def test_temperature_scaling_softens_extreme_confidence(self) -> None:
        uncal = apply_temperature_sigmoid(4.0, 1.0)
        cal = apply_temperature_sigmoid(4.0, 2.0)
        self.assertGreater(uncal, 0.98)
        self.assertLess(cal, uncal)
        self.assertGreater(cal, 0.5)

    def test_ece_zero_for_perfectly_calibrated_predictions(self) -> None:
        probs = [0.5, 0.5, 0.5, 0.5]
        labels = [1, 0, 1, 0]
        self.assertAlmostEqual(compute_expected_calibration_error(probs, labels, num_bins=5), 0.0, places=6)

    def test_top_k_truncates_candidate_list_and_assigns_sequential_ranks(self) -> None:
        stations = [_station_feat(f"G2_S{idx}", km_post=40.0 + idx * 12.0) for idx in range(5)]
        preds = self.predictor.predict_batch(self.trip, stations)
        result = self.engine.rank_stations(self.trip, stations, preds, top_k=3)
        self.assertEqual(result.total_evaluated, 5)
        self.assertEqual(len(result.candidates), 3)
        self.assertEqual([cand.rank for cand in result.candidates], [1, 2, 3])


if __name__ == "__main__":
    unittest.main()
