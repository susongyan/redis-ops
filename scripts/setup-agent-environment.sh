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
# Select JDK 21 for this process only. Never change the host's Java alternatives.
for home in "${JAVA_HOME_21_X64:-}" "${JAVA_HOME:-}" /usr/lib/jvm/java-21-openjdk-* /opt/java/openjdk; do
  if [[ -n "$home" && -x "$home/bin/javac" ]] && "$home/bin/javac" -version | grep -Eq '^javac 21([.]|$)'; then
    export JAVA_HOME="$home"
    export PATH="$JAVA_HOME/bin:$PATH"
    break
  fi
done
for command in java javac mvn python3; do
  command -v "$command" >/dev/null || { echo "Missing $command" >&2; exit 1; }
done
version=$(mvn -B -ntp -version)
printf '%s\n' "$version"
if ! grep -Eq '^Java version: 21([.,]|$)' <<< "$version" || ! javac -version | grep -Eq '^javac 21([.]|$)'; then
  echo "Redis Ops requires JDK 21. Set JAVA_HOME to a JDK 21 installation." >&2
  exit 1
fi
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
