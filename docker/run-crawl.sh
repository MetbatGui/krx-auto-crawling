#!/bin/sh
# cron 엔트리포인트가 저장해둔 컨테이너 환경변수(.env 유래)를 로드한 뒤 crawl 실행.
set -a
[ -f /app/docker/cron.env ] && . /app/docker/cron.env
set +a
cd /app
# root는 cron 데몬 기동/fd 리다이렉션에만 필요하고 실제 크롤링·Drive 업로드 payload에는
# 불필요하다(docker_guide.md §3) - su로 nonroot로 낮춰서 실행한다. 리다이렉션은 crontab이
# 이미 열어놓은 fd(>> /proc/1/fd/1)를 su의 자식 프로세스가 그대로 상속하므로(권한 체크는
# open() 시점에만 일어남) nonroot로 낮춰도 로그는 정상적으로 계속 써진다.
exec su -s /bin/sh -c 'cd /app && /app/.venv/bin/netbuy crawl --drive' nonroot
