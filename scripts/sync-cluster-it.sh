#!/usr/bin/env bash
set -euo pipefail

if (( $# > 1 )) || [[ $# == 1 && "$1" != --spool-baseline && "$1" != --source-baseline && "$1" != --split-baseline ]]; then
  echo "Usage: $0 [--spool-baseline|--source-baseline|--split-baseline]" >&2
  exit 2
fi
selector=ClusterSyncTaskRunnerIntegrationTest
if [[ "${1:-}" == --spool-baseline ]]; then
  selector+='#largeValueSpoolBaseline'
  export SYNC_SPOOL_BASELINE=true
  export SYNC_IT_CLUSTER_SOURCE_PORTS=7101,7102,7103 SYNC_IT_CLUSTER_TARGET_PORTS=7201,7202,7203
elif [[ "${1:-}" == --split-baseline ]]; then
  selector+='#splitTargetAndSpool'
  export SYNC_PROBE_FIXED=true SYNC_IT_CLUSTER_SOURCE_PORTS=7101,7102,7103 SYNC_IT_CLUSTER_TARGET_PORTS=7201,7202,7203
elif [[ "${1:-}" == --source-baseline ]]; then
  selector+='#largeValueSourceBaseline'
  export SYNC_SPOOL_BASELINE=true SYNC_SOURCE_ONLY_PROBE=true SYNC_PROBE_FIXED=true
  export SYNC_IT_CLUSTER_SOURCE_PORTS=7101,7102,7103
fi

source_container="redis-ops-sync-cluster-source-$$"
target_container="redis-ops-sync-cluster-target-$$"
standalone_container="redis-ops-sync-cluster-standalone-$$"
redis_image="${REDIS_SYNC_CLUSTER_IMAGE:-redis:7.4-alpine}"

assignment_dir=""
cleanup() {
  if [[ -n "${assignment_dir}" ]]; then
    rm -f -- "${assignment_dir}/anchors.json"
    rmdir -- "${assignment_dir}"
  fi
  docker rm -f "${source_container}" "${target_container}" "${standalone_container}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
if [[ "${1:-}" == --spool-baseline && "${SYNC_CLUSTER_OUTAGE_PROBE:-}" == true ]]; then
  assignment_dir="$(mktemp -d)"
  export SYNC_IT_ASSIGNMENT_DIR="${assignment_dir}"
fi

start_cluster_container() {
  local name="$1"
  local first_port="$2"
  local second_port="$3"
  local third_port="$4"
  docker run -d --name "${name}" \
    -p "127.0.0.1:${first_port}:${first_port}" \
    -p "127.0.0.1:${second_port}:${second_port}" \
    -p "127.0.0.1:${third_port}:${third_port}" \
    "${redis_image}" sh -c "
      redis-server --port ${first_port} --cluster-enabled yes \
        --dbfilename dump-${first_port}.rdb \
        --cluster-config-file /tmp/nodes-${first_port}.conf --cluster-node-timeout 5000 \
        --appendonly no --save '' --protected-mode no --daemonize yes
      redis-server --port ${second_port} --cluster-enabled yes \
        --dbfilename dump-${second_port}.rdb \
        --cluster-config-file /tmp/nodes-${second_port}.conf --cluster-node-timeout 5000 \
        --appendonly no --save '' --protected-mode no --daemonize yes
      redis-server --port ${third_port} --cluster-enabled yes \
        --dbfilename dump-${third_port}.rdb \
        --cluster-config-file /tmp/nodes-${third_port}.conf --cluster-node-timeout 5000 \
        --appendonly no --save '' --protected-mode no --daemonize yes
      tail -f /dev/null
    " >/dev/null
}

start_cluster_container "${source_container}" 7101 7102 7103
start_cluster_container "${target_container}" 7201 7202 7203
docker run -d --name "${standalone_container}" \
  -p 127.0.0.1:7301:7301 -p 127.0.0.1:7302:7302 \
  "${redis_image}" sh -c "
    redis-server --port 7301 --dbfilename dump-7301.rdb --appendonly no --save '' --protected-mode no --daemonize yes
    redis-server --port 7302 --dbfilename dump-7302.rdb --appendonly no --save '' --protected-mode no --daemonize yes
    tail -f /dev/null
  " >/dev/null

wait_for_redis() {
  local container="$1"
  local port="$2"
  local attempts=0
  until docker exec "${container}" redis-cli -p "${port}" ping >/dev/null 2>&1; do
    attempts=$((attempts + 1))
    if [[ "${attempts}" -ge 100 ]]; then
      echo "Redis ${container}:${port} did not become ready" >&2
      return 1
    fi
    sleep 0.2
  done
}

for port in 7101 7102 7103; do
  wait_for_redis "${source_container}" "${port}"
done
for port in 7201 7202 7203; do
  wait_for_redis "${target_container}" "${port}"
done
for port in 7301 7302; do
  wait_for_redis "${standalone_container}" "${port}"
done

docker exec "${source_container}" redis-cli --cluster create \
  127.0.0.1:7101 127.0.0.1:7102 127.0.0.1:7103 \
  --cluster-replicas 0 --cluster-yes >/dev/null
if [[ "${1:-}" == --spool-baseline || "${1:-}" == --split-baseline ]]; then
  # Split the second and third source ranges over two destinations each, before adding data.
  for port in 7201 7202 7203; do
    docker exec "${target_container}" redis-cli -e -p "${port}" cluster set-config-epoch "$((port - 7200))"
  done
  docker exec "${target_container}" redis-cli -e -p 7201 cluster addslotsrange 0 8191
  docker exec "${target_container}" redis-cli -e -p 7202 cluster addslotsrange 8192 13652
  docker exec "${target_container}" redis-cli -e -p 7203 cluster addslotsrange 13653 16383
  for port in 7202 7203; do
    docker exec "${target_container}" redis-cli -e -p 7201 cluster meet 127.0.0.1 "${port}"
  done
else
  docker exec "${target_container}" redis-cli --cluster create \
    127.0.0.1:7201 127.0.0.1:7202 127.0.0.1:7203 \
    --cluster-replicas 0 --cluster-yes >/dev/null
fi

# A successful cluster create can precede the last master's transition to state ok.
wait_for_cluster() {
  local container="$1" port="$2" info attempts=0
  while (( attempts < 100 )); do
    info=$(docker exec "${container}" redis-cli -p "${port}" cluster info | tr -d '\r')
    if grep -qx 'cluster_state:ok' <<< "${info}" && grep -qx 'cluster_slots_ok:16384' <<< "${info}"; then
      return 0
    fi
    attempts=$((attempts + 1))
    sleep 0.2
  done
  echo "Cluster master on ${port} did not become ready" >&2
  return 1
}

for port in 7101 7102 7103; do
  wait_for_cluster "${source_container}" "${port}"
done
for port in 7201 7202 7203; do
  wait_for_cluster "${target_container}" "${port}"
done

REDIS_SYNC_CLUSTER_IT=true mvn -B -ntp -f "${SYNC_TEST_WORKER_POM:-redis-ops-sync-worker/pom.xml}" -pl sync-service -am \
  -Dtest="${selector}" -Dsurefire.failIfNoSpecifiedTests=false test

if [[ "${1:-}" == --spool-baseline ]]; then
  SYNC_BATCH_TEST_CLUSTER_MASTERS=127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203 \
    mvn -B -ntp -f "${SYNC_TEST_WORKER_POM:-redis-ops-sync-worker/pom.xml}" -pl sync-service -am \
    -Dtest=ClusterBatchRecoveryRedisTest -Dsurefire.failIfNoSpecifiedTests=false test
  if [[ "${SYNC_CLUSTER_OUTAGE_PROBE:-}" == true ]]; then
    # Resume task 901 from the baseline's target cursors on these same disposable clusters.
    REDIS_SYNC_CLUSTER_IT=true mvn -B -ntp -f "${SYNC_TEST_WORKER_POM:-redis-ops-sync-worker/pom.xml}" -pl sync-service -am \
      -Dtest=ClusterSyncTaskRunnerIntegrationTest#spoolsThroughAnAnchorOutageAndResumes \
      -Dsurefire.failIfNoSpecifiedTests=false test
  fi
fi
