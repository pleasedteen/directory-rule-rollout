#!/usr/bin/env bash
# 一条离线命令：80 秒硬上限内跑完四个场景并输出结果。
# 用法: ./run-offline.sh        （依赖已由 `npm install` 装好；全程不访问网络）
set -euo pipefail
cd "$(dirname "$0")"

START=$(date +%s)
# --preserve-status 让离线脚本自身的退出码透传；timeout 80 为硬上限
timeout --preserve-status 80 node --import tsx src/offline-demo.ts
RC=$?
END=$(date +%s)
echo
echo "离线命令墙钟耗时: $((END - START)) 秒（上限 80 秒）"
exit "$RC"
