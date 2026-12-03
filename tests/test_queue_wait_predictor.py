"""M5 queue_wait_predictor 单元测试（覆盖 TRAP-31 极值 LogSumExp/Softmax 与 TRAP-53 批推理一致性）。"""

from __future__ import annotations

from decimal import Decimal, getcontext
import math
import unittest

from ev_charger_features.offline_prior_backup import (
    DegradeReasonCode,
    PriorLevel,
    ResolvedStationFeatures,
    TelemetrySequencePoint,
)
from ev_charger_features.queue_wait_predictor import (
    QueueWaitPredictor,
    build_padded_sequence_batch,
    stable_logsumexp,
    stable_softmax,
)
from ev_charger_features.trip_context_codec import TripContextCodec


def _make_station(
    station_id: str,
    seq_len: int,
    *,
    available: float = 4.0,
    queued: float = 1.0,
    live_kw: float = 200.0,
    temp_c: float = 18.0,
    voltage_v: float = 800.0,
    fallback_used: bool = False,
) -> ResolvedStationFeatures:
    points = tuple(
        TelemetrySequencePoint(
            event_ts=1796264000 + step * 60,
            available_ratio=max(0.05, min(0.95, (available + 0.2 * (step % 3)) / 12.0)),
            queued_vehicles=max(0.0, queued + 0.5 * step),
            live_power_kw=max(40.0, live_kw - 4.0 * step),
            fault_ratio=0.05 * (step % 2),
            is_late_frame=(step == 0 and seq_len > 3),
        )
        for step in range(seq_len)
    )
    return ResolvedStationFeatures(
        station_id=station_id,
        station_name=f"测试服务区_{station_id}",
        corridor_id="G2",
        km_post=60.0 + seq_len * 5.0,
        direction="UPBOUND",
        detour_km=0.5,
        total_connectors=12,
        rated_power_kw=240.0,
        voltage_v=voltage_v,
        available_connectors=available,
        queued_vehicles=queued,
        live_power_kw=live_kw,
        ambient_temp_c=temp_c,
        fault_codes=(),
        fallback_used=fallback_used,
        degrade_reason=DegradeReasonCode.TELEMETRY_STALE if fallback_used else DegradeReasonCode.LIVE_OK,
        prior_level=PriorLevel.STATION_HOUR_PRIOR if fallback_used else PriorLevel.NONE,
        prior_sample_count=3 if fallback_used else 0,
        prior_cutoff_ts=1796265000,
        latest_event_ts=1796264900,
        telemetry_age_seconds=100,
        source_schema_version="v3",
        config_hash="cfg_m5",
        frame_digest=f"dig_{station_id}",
        late_frame_count=0,
        sequence_points=points,
    )


class TestQueueWaitPredictor(unittest.TestCase):
    def setUp(self) -> None:
        self.predictor = QueueWaitPredictor()
        self.trip = TripContextCodec().decode(
            {
                "request_id": "REQ_M5",
                "vehicle_id": "VIN_M5",
                "corridor_id": "G2",
                "current_km_post": 20.0,
                "direction": "UPBOUND",
                "query_ts": 1796265000,
                "soc_pct": 25.0,
                "target_soc_pct": 80.0,
                "battery_kwh": 90.0,
                "vehicle_voltage_v": 800.0,
                "preferred_power_kw": 240.0,
                "max_detour_km": 5.0,
                "ambient_temp_c": 18.0,
            }
        ).context
        assert self.trip is not None

    def test_trap31_extreme_logits_stable_softmax_and_logsumexp(self) -> None:
        """TRAP-31: 含 ±500 与 ±800 极端 logits 不得溢出为 Inf/NaN，且与高精度 Decimal 参考误差 <1e-6。"""
        getcontext().prec = 60
        extreme_pos = [500.0, 501.2, 499.5, -500.0, 500.7]
        lse_pos = stable_logsumexp(extreme_pos)
        probs_pos = stable_softmax(extreme_pos)

        max_d = max(Decimal(str(val)) for val in extreme_pos)
        exp_terms = [(Decimal(str(val)) - max_d).exp() for val in extreme_pos]
        ref_lse = float(max_d + sum(exp_terms).ln())
        ref_sum = sum(exp_terms)
        ref_probs = [float(term / ref_sum) for term in exp_terms]

        self.assertTrue(math.isfinite(lse_pos))
        self.assertLess(abs(lse_pos - ref_lse), 1e-6)
        self.assertAlmostEqual(sum(probs_pos), 1.0, places=9)
        for actual, expected in zip(probs_pos, ref_probs):
            self.assertTrue(math.isfinite(actual))
            self.assertLess(abs(actual - expected), 1e-6)

        extreme_neg = [-800.0, -799.2, -801.5, -800.3]
        lse_neg = stable_logsumexp(extreme_neg)
        probs_neg = stable_softmax(extreme_neg)
        self.assertTrue(math.isfinite(lse_neg))
        self.assertAlmostEqual(sum(probs_neg), 1.0, places=9)
        for prob in probs_neg:
            self.assertTrue(math.isfinite(prob))
            self.assertGreaterEqual(prob, 0.0)

    def test_trap53_batch_invariance_dynamic_padding_matches_single(self) -> None:
        """TRAP-53: batch=1 逐条推理与 batch=8 混长短动态 Padding 拼批推理结果误差必须 <1e-6。"""
        seq_lengths = [1, 8, 2, 7, 3, 6, 4, 5]
        stations = [
            _make_station(
                f"ST_{idx}",
                length,
                available=float((idx % 5) + 1),
                queued=float(idx % 4),
                live_kw=120.0 + idx * 15.0,
            )
            for idx, length in enumerate(seq_lengths)
        ]
        batch_preds = self.predictor.predict_batch(self.trip, stations)
        single_preds = [self.predictor.predict_single(self.trip, station) for station in stations]

        self.assertEqual(len(batch_preds), 8)
        for batch_item, single_item in zip(batch_preds, single_preds):
            self.assertEqual(batch_item.station_id, single_item.station_id)
            self.assertLess(abs(batch_item.expected_wait_minutes - single_item.expected_wait_minutes), 1e-6)
            self.assertLess(abs(batch_item.effective_power_kw - single_item.effective_power_kw), 1e-6)
            self.assertLess(abs(batch_item.charge_duration_minutes - single_item.charge_duration_minutes), 1e-6)
            self.assertLess(abs(batch_item.wait_logsumexp - single_item.wait_logsumexp), 1e-6)
            for b_prob, s_prob in zip(batch_item.wait_bucket_probs, single_item.wait_bucket_probs):
                self.assertLess(abs(b_prob - s_prob), 1e-6)

    def test_build_padded_sequence_batch_mask_zeros_padded_slots(self) -> None:
        st_short = _make_station("SHORT", 2)
        st_long = _make_station("LONG", 6)
        padded = build_padded_sequence_batch([st_short.sequence_points, st_long.sequence_points])
        self.assertEqual(padded.max_seq_len, 6)
        self.assertEqual(padded.lengths, (2, 6))
        self.assertEqual(padded.valid_masks[0], (1.0, 1.0, 0.0, 0.0, 0.0, 0.0))
        self.assertEqual(padded.valid_masks[1], (1.0, 1.0, 1.0, 1.0, 1.0, 1.0))

    def test_congested_station_predicts_longer_wait_than_idle_station(self) -> None:
        idle = _make_station("IDLE", 3, available=8.0, queued=0.0, live_kw=220.0)
        busy = _make_station("BUSY", 3, available=0.0, queued=10.0, live_kw=120.0)
        pred_idle, pred_busy = self.predictor.predict_batch(self.trip, [idle, busy])
        self.assertLess(pred_idle.expected_wait_minutes, pred_busy.expected_wait_minutes)
        self.assertLess(pred_idle.total_stop_minutes, pred_busy.total_stop_minutes)

    def test_cold_weather_and_400v_vehicle_derate_effective_power(self) -> None:
        warm_800 = _make_station("W800", 2, live_kw=240.0, temp_c=22.0, voltage_v=800.0)
        cold_400 = _make_station("C400", 2, live_kw=240.0, temp_c=-12.0, voltage_v=400.0)
        pred_warm, pred_cold = self.predictor.predict_batch(self.trip, [warm_800, cold_400])
        self.assertGreater(pred_warm.effective_power_kw, pred_cold.effective_power_kw)
        self.assertLess(pred_warm.charge_duration_minutes, pred_cold.charge_duration_minutes)

    def test_masked_softmax_assigns_exact_zero_to_masked_positions(self) -> None:
        probs = stable_softmax([10.0, 12.0, 999.0], mask=[1.0, 1.0, 0.0])
        self.assertEqual(probs[2], 0.0)
        self.assertAlmostEqual(probs[0] + probs[1], 1.0, places=9)

    def test_empty_batch_returns_empty_list(self) -> None:
        self.assertEqual(self.predictor.predict_batch(self.trip, []), [])


if __name__ == "__main__":
    unittest.main()
