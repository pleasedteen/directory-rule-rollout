#!/usr/bin/env bash
# 独立部署模式一条命令验证：断连 / 批次等待 / 回退，80 秒硬上限（依赖安装时间另计）。
# 用法: ./run-standalone-demo.sh
set -euo pipefail
cd "$(dirname "$0")"

START=$(date +%s)
# 80 秒硬上限；--preserve-status 让演示自身的退出码透传
timeout --preserve-status 80 node --import tsx src/demo-standalone.ts
RC=$?
END=$(date +%s)
echo
echo "墙钟耗时: $((END - START)) 秒（上限 80 秒，npm install 时间另计）"
exit "$RC"
