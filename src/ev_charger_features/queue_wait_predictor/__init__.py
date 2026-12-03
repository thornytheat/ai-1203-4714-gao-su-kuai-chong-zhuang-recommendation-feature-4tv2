"""M5: 高速快充排队等待时长与有效功率预估门面（含数值稳定 Softmax 与批推理一致性）。"""

from .contracts import (
    PaddedSequenceBatch,
    QueueWaitPrediction,
    SequenceAggregatedState,
    WaitPredictorPolicy,
)
from .service import (
    QueueWaitPredictor,
    build_padded_sequence_batch,
    stable_logsumexp,
    stable_softmax,
)

__all__ = [
    "PaddedSequenceBatch",
    "QueueWaitPrediction",
    "QueueWaitPredictor",
    "SequenceAggregatedState",
    "WaitPredictorPolicy",
    "build_padded_sequence_batch",
    "stable_logsumexp",
    "stable_softmax",
]
