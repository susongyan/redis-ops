#!/usr/bin/env bash
# Warm the repository dependencies during the network-enabled setup phase.
# This script never starts a database or loads deployment configuration.
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-cloud}
case "$mode" in
  cloud|ttl|worker) ;;
  *) echo "usage: $0 [cloud|ttl|worker]" >&2; exit 2 ;;
esac
for command in java javac mvn python3; do
  command -v "$command" >/dev/null || { echo "Missing $command" >&2; exit 1; }
done
mvn -B -ntp -version
(cd redis-ops-sync-contract && mvn -B -ntp install)
if [[ "$mode" != worker ]]; then
  # Resolve the JUnit provider too. The lab launches a separate offline Maven invocation.
  (cd redis-ops-platform && mvn -B -ntp -pl bootstrap -am -Dtest=GovernanceSkipApiTest \
    -Dsurefire.failIfNoSpecifiedTests=false test)
fi
if [[ "$mode" != ttl ]]; then
  (cd redis-ops-sync-worker && mvn -B -ntp -pl sync-service -am -Dtest=LeaseGuardTest \
    -Dsurefire.failIfNoSpecifiedTests=false test)
fi
if [[ "$mode" == cloud ]]; then
  (cd redis-ops-frontend && npm ci --ignore-scripts --no-audit --no-fund)
fi
