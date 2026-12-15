#!/usr/bin/env bash
# Chỉ dùng với bản Ubuntu WSL riêng có Docker Engine cài trong distro.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
if ! docker info >/dev/null 2>&1; then
  if [ "$(id -u)" != 0 ] || ! command -v dockerd >/dev/null; then
    echo "Hãy khởi động Docker trước khi chạy."
    exit 1
  fi
  mkdir -p .work
  nohup dockerd --storage-driver=overlay2 >.work/engine.log 2>&1 </dev/null &
  for _ in $(seq 1 45); do
    docker info >/dev/null 2>&1 && break
    sleep 1
  done
  docker info >/dev/null
fi
case "${1:-up}" in
  up|stop|test|status|verify|demo) make "${1:-up}" ;;
  *) exit 2 ;;
esac
