# 深度架构与陷阱登记文档

- **所属领域**：AI/ML - 搜索与推荐
- **业务主题**：高速快充桩推荐特征（线上特征版本兼容与断流兜底）
- **运行形态**：纯 Python 3.11 标准库后端（CLI + ThreadingHTTPServer + SQLite WAL）

## 功能模块

| 编号 | 模块子包 | 职责边界 | 核心文件 | 独立测试 |
|---|---|---|---|---|
| M1 | `trip_context_codec` | 高速车主补能上下文解析、空值哨兵三态区分与脏数据隔离 | `src/ev_charger_features/trip_context_codec/contracts.py`, `src/ev_charger_features/trip_context_codec/service.py` | `tests/test_trip_context_codec.py` |
| M2 | `telemetry_snapshot_db` | 充电桩群实时遥测快照与特征版本 SQLite WAL 持久化、水位线迟到窗标注 | `src/ev_charger_features/telemetry_snapshot_db/contracts.py`, `src/ev_charger_features/telemetry_snapshot_db/service.py` | `tests/test_telemetry_snapshot_db.py` |
| M3 | `schema_version_bridge` | 多版本遥测 Schema 列改名与类型放宽桥接、DAG 环检测与配置变更缓存失效 | `src/ev_charger_features/schema_version_bridge/contracts.py`, `src/ev_charger_features/schema_version_bridge/service.py` | `tests/test_schema_version_bridge.py` |
| M4 | `offline_prior_backup` | 桩群遥测断流/过期/部分哨兵缺失时的历史时段先验安全回退与防未来穿越 | `src/ev_charger_features/offline_prior_backup/contracts.py`, `src/ev_charger_features/offline_prior_backup/service.py` | `tests/test_offline_prior_backup.py` |
| M5 | `queue_wait_predictor` | 排队等待时长与有效快充功率预估、数值稳定 Softmax/LogSumExp 与动态 Padding 批不变推理 | `src/ev_charger_features/queue_wait_predictor/contracts.py`, `src/ev_charger_features/queue_wait_predictor/service.py` | `tests/test_queue_wait_predictor.py` |
| M6 | `station_order_engine` | 快充站精排、温度缩放置信度校准（降低 ECE）与能量+距离双门禁 OOD 拒识 | `src/ev_charger_features/station_order_engine/contracts.py`, `src/ev_charger_features/station_order_engine/service.py` | `tests/test_station_order_engine.py` |
| M7 | `charge_serve_audit` | 绑定特征快照版本与降级原因码的 SQLite WAL 服务回执持久化与原子 JSON 导出 | `src/ev_charger_features/charge_serve_audit/contracts.py`, `src/ev_charger_features/charge_serve_audit/service.py` | `tests/test_charge_serve_audit.py` |
| M8 | `dispute_review` | 错报遥测幂等撤回、争议复核重算排序、名次确认裁定与并发/重试安全复核回执 | `src/ev_charger_features/dispute_review/contracts.py`, `src/ev_charger_features/dispute_review/service.py` | `tests/test_dispute_review.py` |

## 模块依赖 DAG

- `trip_context_codec` 与 `schema_version_bridge` 为入度 0 基础模块。
- `telemetry_snapshot_db` 仅依赖 `schema_version_bridge` 公开契约。
- `offline_prior_backup` 仅依赖 `telemetry_snapshot_db` 公开门面。
- `queue_wait_predictor` 依赖 `trip_context_codec` 与 `offline_prior_backup` 公开门面。
- `station_order_engine` 依赖 `trip_context_codec`、`offline_prior_backup` 与 `queue_wait_predictor` 公开门面。
- `charge_serve_audit` 依赖 `trip_context_codec` 与 `station_order_engine` 公开门面。
- `dispute_review` 依赖 `charge_serve_audit`、`telemetry_snapshot_db` 与 `station_order_engine` 公开门面。
- 顶层 `pipeline.py` 负责全链路编排，不存在任何循环依赖或跨子包私有穿透。

## 深度陷阱登记（TRAP）

| TRAP | 触发场景 | 原始失效现象 | 工程防护实现 | 处理位置 | 验证测试 |
|---|---|---|---|---|---|
| TRAP-07 | 车主请求中混入 `-`、`N/A`、`NULL`、`未知`、空串等空值哨兵 | 被静默转为 `0.0` 拉低平均 SOC 或污染电池容量合计 | 集中维护哨兵集合并输出 `VALID / MISSING / INVALID` 三态字段，聚合统计严格跳过非 `VALID` 行 | `src/ev_charger_features/trip_context_codec/service.py:22` | `tests/test_trip_context_codec.py::TestTripContextCodec::test_trap07_sentinel_tristate_and_aggregate_exclusion` |
| TRAP-13 | 桩群网络抖动导致 10 分钟前的遥测帧在水位线推进后乱序到达 | 水位线前移后直接丢弃迟到帧，导致窗口序列缺口 | 维护单站事件时间水位线与 900 秒迟到窗，窗内乱序帧正常入库并显式标注 `LATE_ACCEPTED` 与迟到秒数 | `src/ev_charger_features/telemetry_snapshot_db/service.py:174` | `tests/test_telemetry_snapshot_db.py::TestTelemetrySnapshotDB::test_trap13_late_out_of_order_ten_minutes_accepted_and_tagged` |
| TRAP-17 | 网关从 v1/v2 升级至 v3，发生列改名（`pile_id`/`site_code`）与类型放宽（字符串带单位、毫秒时间戳、布尔告警） | 解析抛 `KeyError` 或类型转换崩溃导致 500 | 声明式版本别名表 + 宽容类型归一转换器，统一输出规范遥测帧并记录 `migration_notes` | `src/ev_charger_features/schema_version_bridge/service.py:368` | `tests/test_schema_version_bridge.py::TestSchemaVersionBridge::test_trap17_schema_evolution_column_rename_and_type_widening` |
| TRAP-54 | 特征计算图配置引入环依赖，或上游缩放参数/版本修改后旧缓存被静默复用 | 拓扑死循环或返回过时特征导致线上线下错位 | Kahn + DFS 环检测阻断环图；缓存键绑定 `code_version + schema_version + config_hash + upstream_digest + payload_digest`，上游变更立即失效重算 | `src/ev_charger_features/schema_version_bridge/service.py:32` | `tests/test_schema_version_bridge.py::TestSchemaVersionBridge::test_trap54_dag_cycle_detection_and_config_change_cache_invalidation` |
| TRAP-42 | 遥测断流回退统计历史时段先验时混入参考时刻之后的未来数据 | 未来数据穿越进先验特征，回测与线上严重失真 | 所有历史先验查询与聚合强制执行 `event_ts < as_of_ts` 严格截止过滤，修改未来记录不改变历史先验 | `src/ev_charger_features/offline_prior_backup/service.py:60` | `tests/test_offline_prior_backup.py::TestOfflinePriorBackup::test_trap42_no_future_leakage_in_historical_prior_fallback` |
| TRAP-31 | 极端排队或故障特征产生 `±500` 以上 Logits | 直接 `math.exp(x)` 发生上溢 `OverflowError`/`Inf` 或下溢 `0/0` | `stable_logsumexp` 与 `stable_softmax` 先减去有效局部最大值再做指数与对数归一化，与 `Decimal` 高精度参考误差 `<1e-6` | `src/ev_charger_features/queue_wait_predictor/service.py:24` | `tests/test_queue_wait_predictor.py::TestQueueWaitPredictor::test_trap31_extreme_logits_stable_softmax_and_logsumexp` |
| TRAP-53 | 变长遥测序列动态补零拼批推理与 `batch=1` 逐条推理数值漂移 | Padding 槽位污染注意力池化或批统计导致同一站点排序分数随同行样本改变 | 动态补齐同时生成精确 `valid_mask`，在池化与斜率计算全程屏蔽补零槽且不引入跨样本批统计，单条与 8 混长拼批误差 `<1e-6` | `src/ev_charger_features/queue_wait_predictor/service.py:294` | `tests/test_queue_wait_predictor.py::TestQueueWaitPredictor::test_trap53_batch_invariance_dynamic_padding_matches_single` |
| TRAP-44 | 直接把未校准 Logits 当置信度放行，并对传感器漂移 OOD 桩群给高分 | 过度自信导致 ECE 偏高，极端 980kW/84℃ 故障桩被高置信推荐 | 验证集 NLL 最小化标定温度缩放降低 ECE；结合物理边界、对角马氏距离与能量分触发 `ood_rejected=True` 并压低置信度拒绝放行 | `src/ev_charger_features/station_order_engine/service.py:76` | `tests/test_station_order_engine.py::TestStationOrderEngine::test_trap44_temperature_calibration_reduces_ece_and_rejects_ood` |
| TRAP-61 | 运营侧撤回错报遥测后，复核仍从实时特征、窗口序列或历史排队先验中读到旧错报 | 错报证据直接或经先验间接左右复核排序，争议无法收敛 | 快照本体不可变 + 追加式 `telemetry_retractions` 表，`get_latest_snapshot_at` / `query_window_snapshots` / `query_historical_snapshots_before` 三路统一过滤；撤回按快照幂等且仅新撤回推进 `evidence_version` | `src/ev_charger_features/telemetry_snapshot_db/service.py:25` | `tests/test_dispute_review.py::TestTelemetryRetraction::test_retracted_frame_excluded_from_live_window_and_historical_queries` |
| TRAP-62 | 复核重算耗时期间发生并发撤回，基于旧证据算出的结果被提交生效 | 复核回执反映的证据集与提交时不一致，出现"半新半旧"排序 | 复核先读 `evidence_version` 再重算，提交时在 `BEGIN IMMEDIATE` 写事务内复核版本号（乐观 CAS）；版本已推进则放弃生效，落盘 `STALE_EVIDENCE` 非生效留痕并允许同争议号重试 | `src/ev_charger_features/telemetry_snapshot_db/service.py:551`, `src/ev_charger_features/dispute_review/service.py:486` | `tests/test_dispute_review.py::TestDisputeReviewIntegration::test_concurrent_retraction_during_review_makes_result_not_effective` |
| TRAP-63 | 同一复核请求被客户端重试或网络重发 | 同一争议产生多份生效复核回执，名次裁定互相矛盾 | `dispute_id` 唯一约束 + 已生效即幂等回放（不新增有效结果）；仅当首次结果为 `STALE_EVIDENCE` 未生效时才重算并原位替换 | `src/ev_charger_features/dispute_review/service.py:435` | `tests/test_dispute_review.py::TestDisputeReviewIntegration::test_same_dispute_retry_replays_without_new_effective_result` |
| TRAP-64 | 撤回后站点只剩邻站历史，照样估时可能把两站先后排反；整组搁置又压住证据齐全的候选 | 要么弱证据名次被静默采信，要么全组名次都不可确认 | 按证据等级赋 logit 不确定边际（邻站/保守先验 > 0，直连/本站历史 = 0），相邻名次间距不超出边际之和则双双标记 `UNCERTAIN_ORDER`，其余名次保持 `CONFIRMED`，由服务逐名次裁定而非整组搁置 | `src/ev_charger_features/dispute_review/service.py:53` | `tests/test_dispute_review.py::TestDisputeReviewIntegration::test_neighbor_only_station_marks_pair_uncertain_but_keeps_evidenced_ranks_confirmed` |
