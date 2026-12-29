#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
unzip -q "${1:?path to packaged Worker}" 'BOOT-INF/lib/*' 'BOOT-INF/classes/*' -d "$tmp"
cp=".:BOOT-INF/classes:BOOT-INF/lib/*"
javac -cp "$tmp/BOOT-INF/classes:$tmp/BOOT-INF/lib/*" -d "$tmp" scripts/fixtures/M1SpoolCapacity.java
for mode in NONE AES_GCM; do
    docker run --rm --network none --read-only --tmpfs /bounded:size=1m --tmpfs /tmp:size=8m \
        -v "$JAVA_HOME:/jdk:ro" -v "$tmp:/lab:ro" -w /lab --entrypoint /jdk/bin/java \
        mysql:8.4 -Xmx128m -cp "$cp" io.github.susongyan.redisops.worker.runtime.M1SpoolCapacity "$mode"
done
