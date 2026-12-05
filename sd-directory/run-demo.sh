#!/usr/bin/env bash
# 一条命令跑完整验证：80 秒内完成（依赖安装时间另计）。
# 用法: ./run-demo.sh
set -euo pipefail
cd "$(dirname "$0")"

START=$(date +%s)
# 80 秒硬上限；--preserve-status 让演示自身的退出码透传
timeout --preserve-status 80 node --import tsx src/demo.ts
RC=$?
END=$(date +%s)
echo
echo "墙钟耗时: $((END - START)) 秒（上限 80 秒，npm install 时间另计）"
exit "$RC"
