#!/bin/sh
# cron 엔트리포인트가 저장해둔 컨테이너 환경변수(.env 유래)를 로드한 뒤 crawl 실행.
set -a
[ -f /app/docker/cron.env ] && . /app/docker/cron.env
set +a
cd /app
exec netbuy crawl --drive
