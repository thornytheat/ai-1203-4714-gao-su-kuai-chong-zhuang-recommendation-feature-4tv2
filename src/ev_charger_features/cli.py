"""高速快充桩推荐特征工程纯标准库 CLI 入口。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Sequence

from .bootstrap import bootstrap_sample_workspace, read_json_document, read_jsonl_records
from .http_api import create_http_server
from .pipeline import ChargerRecommendationPipeline


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ev-charger-features",
        description="城际高速快充桩推荐特征版本兼容与断流兜底命令行工具",
    )
    parser.add_argument("--config-dir", default=None, help="策略配置目录（默认 configs/）")
    parser.add_argument("--data-dir", default=None, help="SQLite WAL 与快照输出目录（默认 data/）")
    parser.add_argument("--sample-dir", default=None, help="样例数据目录（默认 sample_data/）")

    subparsers = parser.add_subparsers(dest="command", required=True)

    boot_cmd = subparsers.add_parser("bootstrap", help="灌入样例台账与遥测数据到 SQLite WAL 库")
    boot_cmd.add_argument("--include-dirty", action="store_true", help="同时灌入脏数据与乱序迟到遥测样本")

    ingest_cmd = subparsers.add_parser("ingest", help="从 JSONL 文件批量桥接并写入遥测快照")
    ingest_cmd.add_argument("--input", required=True, help="JSONL 遥测文件路径")
    ingest_cmd.add_argument("--upstream-digest", default="cli_ingest", help="上游批次摘要标记")

    rec_cmd = subparsers.add_parser("recommend", help="对单条或批量补能请求执行推荐排序")
    rec_cmd.add_argument("--query-file", required=True, help="补能请求 JSON 文件路径")
    rec_cmd.add_argument("--top-k", type=int, default=5, help="每个请求返回前 K 个快充站")

    demo_cmd = subparsers.add_parser("demo", help="一键执行正常或脏数据全链路演示并输出审计快照")
    demo_cmd.add_argument(
        "--mode",
        choices=("normal", "dirty"),
        default="normal",
        help="演示模式：normal（正常多版本流）或 dirty（含哨兵/迟到/断流/OOD 脏数据）",
    )
    demo_cmd.add_argument("--export-json", default=None, help="可选：原子导出审计回执 JSON 文件路径")

    export_cmd = subparsers.add_parser("audit-export", help="将 SQLite WAL 审计回执原子导出为 JSON")
    export_cmd.add_argument("--output", required=True, help="导出 JSON 文件路径")
    export_cmd.add_argument("--corridor-id", default=None, help="可选：按高速走廊过滤")
    export_cmd.add_argument("--limit", type=int, default=200, help="导出最大回执条数")

    retract_cmd = subparsers.add_parser("retract", help="撤回错报遥测快照并推进证据版本号")
    retract_cmd.add_argument("--snapshot-ids", default="", help="逗号分隔的快照 ID 列表")
    retract_cmd.add_argument("--frame-digests", default="", help="逗号分隔的帧摘要列表")
    retract_cmd.add_argument("--reason", default="", help="撤回原因")
    retract_cmd.add_argument("--retracted-by", default="cli", help="撤回操作人")

    review_cmd = subparsers.add_parser("review", help="从既有推荐回执发起争议复核并出具排序变化回执")
    review_cmd.add_argument("--dispute-id", required=True, help="争议号（幂等键，重试不新增有效结果）")
    review_cmd.add_argument("--receipt-id", required=True, help="待复核的原始推荐回执号")
    review_cmd.add_argument("--reason", default="", help="争议原因说明")

    serve_cmd = subparsers.add_parser("serve", help="启动纯标准库多线程 HTTP API 服务")
    serve_cmd.add_argument("--host", default="0.0.0.0", help="绑定监听地址")
    serve_cmd.add_argument("--port", type=int, default=8000, help="监听端口")
    serve_cmd.add_argument("--bootstrap-sample", action="store_true", help="启动前自动灌入样例台账与遥测")

    return parser


def _emit_json(payload: object) -> None:
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def _run_demo(
    pipeline: ChargerRecommendationPipeline,
    *,
    mode: str,
    export_json: str | None,
) -> dict[str, object]:
    include_dirty = mode == "dirty"
    boot_report = bootstrap_sample_workspace(pipeline, include_dirty=include_dirty)
    query_doc = read_json_document(pipeline.settings.sample_data_dir / "trip_queries_batch.json")
    selected_queries = query_doc.get("dirty_queries" if include_dirty else "normal_queries", [])

    outcomes: list[dict[str, object]] = []
    for query_item in selected_queries:
        outcome = pipeline.recommend(query_item, top_k=5, persist_audit=True)
        outcomes.append(outcome.to_dict())

    export_manifest = None
    if export_json:
        export_manifest = pipeline.export_audit_snapshot(export_json).to_dict()

    return {
        "mode": mode,
        "bootstrap": boot_report,
        "query_count": len(selected_queries),
        "accepted_queries": sum(1 for entry in outcomes if entry.get("accepted")),
        "quarantined_queries": sum(1 for entry in outcomes if not entry.get("accepted")),
        "audit_health": pipeline.audit_health().to_dict(),
        "export_manifest": export_manifest,
        "outcomes": outcomes,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_argument_parser()
    args = parser.parse_args(argv)
    pipeline = ChargerRecommendationPipeline.from_dirs(
        config_dir=args.config_dir,
        data_dir=args.data_dir,
        sample_data_dir=args.sample_dir,
    )

    if args.command == "bootstrap":
        report = bootstrap_sample_workspace(pipeline, include_dirty=bool(args.include_dirty))
        _emit_json(report)
        return 0

    if args.command == "ingest":
        records = read_jsonl_records(args.input)
        report = pipeline.ingest_telemetry_batch(records, upstream_digest=args.upstream_digest)
        _emit_json(report)
        return 0

    if args.command == "recommend":
        query_doc = read_json_document(args.query_file)
        if isinstance(query_doc, dict) and "request_id" in query_doc:
            outcome = pipeline.recommend(query_doc, top_k=args.top_k, persist_audit=True)
            _emit_json(outcome.to_dict())
            return 0 if outcome.accepted else 2
        queries = query_doc if isinstance(query_doc, list) else query_doc.get("normal_queries", [])
        results = [pipeline.recommend(item, top_k=args.top_k, persist_audit=True).to_dict() for item in queries]
        _emit_json({"count": len(results), "results": results})
        return 0

    if args.command == "demo":
        summary = _run_demo(pipeline, mode=args.mode, export_json=args.export_json)
        _emit_json(summary)
        return 0

    if args.command == "audit-export":
        manifest = pipeline.export_audit_snapshot(
            Path(args.output),
            corridor_id=args.corridor_id,
            limit=args.limit,
        )
        _emit_json(manifest.to_dict())
        return 0

    if args.command == "retract":
        snapshot_ids = [int(item) for item in args.snapshot_ids.split(",") if item.strip()]
        frame_digests = [item.strip() for item in args.frame_digests.split(",") if item.strip()]
        if not snapshot_ids and not frame_digests:
            parser.error("retract requires --snapshot-ids or --frame-digests")
        receipt = pipeline.retract_telemetry(
            snapshot_ids=snapshot_ids,
            frame_digests=frame_digests,
            reason=args.reason,
            retracted_by=args.retracted_by,
        )
        _emit_json(receipt.to_dict())
        return 0

    if args.command == "review":
        outcome = pipeline.review_receipt(
            dispute_id=args.dispute_id,
            original_receipt_id=args.receipt_id,
            reason=args.reason,
        )
        _emit_json(outcome.to_dict())
        return 0 if outcome.accepted else 2

    if args.command == "serve":
        if args.bootstrap_sample:
            bootstrap_sample_workspace(pipeline, include_dirty=True)
        server = create_http_server(pipeline, host=args.host, port=args.port)
        sys.stderr.write(
            f"ev_charger_features listening on http://{args.host}:{args.port} "
            f"(schema={pipeline.schema_bridge.active_schema_version})\n"
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0

    parser.error(f"Unsupported command: {args.command}")
    return 1
