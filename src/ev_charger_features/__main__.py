"""支持以 `python3 -m ev_charger_features` 方式运行命令行工具与 HTTP 服务。"""

from __future__ import annotations

import os
import sys
from typing import Sequence

from .cli import main as cli_main


def format_runtime_banner() -> str:
    """生成当前 Python 运行环境摘要供错误日志定位使用。"""
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    data_dir = os.environ.get("EV_CHARGER_DATA_DIR", "./data")
    cfg_dir = os.environ.get("EV_CHARGER_CONFIG_DIR", "./configs")
    return f"python={py_ver} config_dir={cfg_dir} data_dir={data_dir}"


def run_module_entrypoint(argv: Sequence[str] | None = None) -> int:
    """安全调度 CLI 主函数并将未捕获的参数或文件错误转化为清晰退出码。"""
    args_to_pass = list(argv) if argv is not None else list(sys.argv[1:])
    if not args_to_pass:
        args_to_pass = ["--help"]
    try:
        return int(cli_main(args_to_pass))
    except FileNotFoundError as exc:
        sys.stderr.write(f"[ev_charger_features] file not found ({format_runtime_banner()}): {exc}\n")
        return 2
    except ValueError as exc:
        sys.stderr.write(f"[ev_charger_features] validation error ({format_runtime_banner()}): {exc}\n")
        return 3
    except KeyboardInterrupt:
        sys.stderr.write("[ev_charger_features] interrupted by user\n")
        return 130


if __name__ == "__main__":
    raise SystemExit(run_module_entrypoint())
