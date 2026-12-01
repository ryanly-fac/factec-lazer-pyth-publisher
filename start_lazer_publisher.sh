#!/bin/bash
# pm2 엔트리포인트: pm2 start start_lazer_publisher.sh --name <이름> -- <shard> [env]
#   $1 = config 태그 (config/config.factec.$1.toml)
#   $2 = --env 값 (both|prod|test, 기본 both)
# exec 로 python 을 bash 자리에 덮어써야 pm2 의 SIGINT/SIGTERM 이 publisher 에 직접 전달된다.
set -euo pipefail
cd /home/pub/git/factec-lazer-pyth-publisher
exec .venv/bin/python -m lazer_publisher "config/config.factec.${1}.toml" --env "${2:-both}" --log-level INFO
