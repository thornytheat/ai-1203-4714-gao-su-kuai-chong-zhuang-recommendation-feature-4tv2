"""M6: 快充站精排打分、温度缩放置信度校准（ECE）与 OOD 拒识门面。"""

from .contracts import (
    CalibrationReport,
    OODAssessment,
    OODThresholdConfig,
    RankedStationCandidate,
    RankingPolicyConfig,
    RankingResult,
)
from .service import (
    StationOrderEngine,
    apply_temperature_sigmoid,
    compute_expected_calibration_error,
    fit_temperature_scaling,
)

__all__ = [
    "CalibrationReport",
    "OODAssessment",
    "OODThresholdConfig",
    "RankedStationCandidate",
    "RankingPolicyConfig",
    "RankingResult",
    "StationOrderEngine",
    "apply_temperature_sigmoid",
    "compute_expected_calibration_error",
    "fit_temperature_scaling",
]
