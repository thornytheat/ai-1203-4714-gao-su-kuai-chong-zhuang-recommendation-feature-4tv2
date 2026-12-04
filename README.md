> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 高速快充桩推荐特征服务 (`ev_charger_features`)

面向城际补能网络运营策略员的纯 Python 3.11 标准库后端服务，聚焦高速车主补能上下文解析、多版本充电桩遥测特征兼容、断流先验回退、排队时长与有效功率预估、温度校准精排以及 SQLite WAL 审计回执持久化。

## 核心能力

- **三态哨兵解析与脏请求隔离 (`trip_context_codec`)**：区分数值 `0`、空值哨兵（`-`、`N/A`、`NULL`、`未知`、空串）与格式越界，确保有效聚合统计不混入哨兵行。
- **多版本 Schema 演进桥接与缓存失效 (`schema_version_bridge`)**：兼容 v1/v2/v3 桩群协议的列改名、单位字符串、毫秒/ISO 时间戳与布尔/列表告警，内置 DAG 环检测与基于配置哈希的缓存自动淘汰。
- **水位线迟到窗 WAL 持久化 (`telemetry_snapshot_db`)**：基于 SQLite WAL 记录多版本快照，乱序迟到 10 分钟（迟到窗 15 分钟内）的遥测仍计入窗口并显式标记 `LATE_ACCEPTED`。
- **历史时间窗先验兜底 (`offline_prior_backup`)**：当桩群遥测断流、超过 TTL 过期或关键指标缺失时，按「同站同时段 -> 同走廊同时段 -> 同站全时段 -> 全局保守值」回退，并严格只读取 `event_ts < as_of_ts` 的历史观测以杜绝未来数据穿越。
- **数值稳定与批不变预测 (`queue_wait_predictor`)**：使用减最大值重缩放的 `stable_logsumexp` / `stable_softmax` 抵抗 `±500` 极端 logits 溢出，并通过显式有效掩码保证 `batch=1` 与 `batch=8` 动态补齐拼批推理一致（误差 `< 1e-6`）。
- **温度缩放校准与 OOD 拒识 (`station_order_engine`)**：通过验证集 NLL 拟合温度缩放因子降低 ECE，叠加物理边界、马氏距离与能量分数拦截分布外异常桩群，避免高置信误放行。
- **血缘审计与原子快照导出 (`charge_serve_audit`)**：将每次推荐回执与降级原因码落盘至 SQLite WAL，并采用临时文件 + `fsync` + `os.replace` 原子导出 JSON 快照。
- **错报撤回与争议复核 (`dispute_review`)**：错报遥测可按快照/帧摘要幂等撤回，撤回后在实时特征、窗口序列与历史排队先验中统一剔除；从既有推荐回执发起复核后重算排序并另出复核回执，逐站说明名次变化；只剩邻站历史的候选按 logit 不确定边际逐邻对裁定可确认名次（不整组搁置）；证据版本号乐观守卫确保复核期间并发撤回的旧证据结果不生效，同一争议号重试幂等回放不新增有效结果。

## 目录结构

```text
configs/                  # Schema 映射注册表与精排校准策略 JSON
docs/                     # 深度设计登记（DEPTH.md）与接口契约（SPEC.md）
sample_data/              # 城际快充站台账、正常/脏数据遥测流与查询样例
src/ev_charger_features/  # 8 个物理独立业务子包与顶层编排/CLI/HTTP 服务
tests/                    # 8 个模块独立单测与端到端工作流测试
```

## 快速运行（零第三方依赖）

运行全部单元测试：

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

命令行演示（正常多版本流与脏数据/断流/OOD 场景）：

```bash
PYTHONPATH=src python3 -m ev_charger_features --data-dir ./data demo --mode normal
PYTHONPATH=src python3 -m ev_charger_features --data-dir ./data demo --mode dirty --export-json ./data/dirty_audit.json
```

启动纯标准库 HTTP 服务（容器内端口 `8000`，Compose 映射宿主机 `18333`）：

```bash
PYTHONPATH=src python3 -m ev_charger_features serve --host 0.0.0.0 --port 8000 --bootstrap-sample
```

主要 HTTP 端点：

- `GET /healthz`：存活探针、SQLite WAL 状态与特征版本摘要
- `GET /routes`：路由注册清单
- `GET /api/v1/stations`：按高速走廊查询快充站台账
- `POST /api/v1/telemetry/ingest`：批量写入多版本遥测帧
- `POST /api/v1/telemetry/retract`：按快照 ID 或帧摘要幂等撤回错报遥测并推进证据版本号
- `POST /api/v1/recommend`：执行补能站排序推荐并落盘审计回执
- `GET /api/v1/audit/receipts` / `GET /api/v1/audit/health`：回放历史回执与降级健康汇总
- `POST /api/v1/audit/export`：原子导出回执 JSON 快照
- `POST /api/v1/audit/review`：从既有推荐回执发起争议复核，另出排序变化复核回执
- `GET /api/v1/audit/reviews`：按争议号、复核号或原回执号查询复核回执
