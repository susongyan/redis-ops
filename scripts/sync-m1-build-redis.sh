#!/usr/bin/env bash
# CI only. Install no system packages or services. Each job owns a private build.
set -euo pipefail
cd "$(mktemp -d "${RUNNER_TEMP:?}/sync-m1-redis.XXXXXXXX")"
curl --fail --silent --show-error --retry 3 -o redis-7.4.2.tar.gz https://download.redis.io/releases/redis-7.4.2.tar.gz
echo '4ddebbf09061cbb589011786febdb34f29767dd7f89dbe712d2b68e808af6a1f  redis-7.4.2.tar.gz' | sha256sum -c -
tar -xzf redis-7.4.2.tar.gz
make -C redis-7.4.2/src -j2 MALLOC=libc redis-server redis-cli
echo "$PWD/redis-7.4.2/src" >> "${GITHUB_PATH:?}"
