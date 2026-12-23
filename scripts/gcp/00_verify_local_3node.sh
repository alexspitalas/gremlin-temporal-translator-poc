#!/usr/bin/env bash
# Zero-cost local verification of the exact distributed multi-node Cassandra 4.1 (RF=2)
# benchmark bundle before deploying to GCP. Never touches unrelated Docker containers.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TINKERPOP_ROOT="$(cd "$REPO_ROOT/../T-tinkerpop" && pwd)"
VERIFY_DIR="/tmp/tpop_dist_verify"
NET_NAME="tpop_cql_verify_net"

cleanup() {
  docker rm -f tpop_cass1 tpop_cass2 tpop_cass3 >/dev/null 2>&1 || true
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
  rm -rf "$VERIFY_DIR" /tmp/tpop_jg_lucene_idx_* /tmp/tpop_jg_skew_idx_* || true
}
trap cleanup EXIT

echo "=== 1. Building clean T-tinkerpop (gremlin-core, tinkergraph-gremlin) & poc bundle ==="
(cd "$TINKERPOP_ROOT" && mvn -o -q -pl gremlin-core,tinkergraph-gremlin clean install -Dmaven.test.skip=true -Dmaven.javadoc.skip=true -Dmaven.compiler.useIncrementalCompilation=false)
(cd "$REPO_ROOT" && mvn -o -q clean compile dependency:copy-dependencies -DoutputDirectory=target/lib -Dmaven.compiler.useIncrementalCompilation=false)

rm -rf "$VERIFY_DIR" && mkdir -p "$VERIFY_DIR"
tar -czf "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" -C "$REPO_ROOT/target" classes lib
tar -xzf "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" -C "$VERIFY_DIR"
ln -s "$REPO_ROOT/datasets" "$VERIFY_DIR/datasets"
echo "Bundle size: $(du -sh "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" | awk '{print $1}')"

echo "=== 2. Starting local 3-node Apache Cassandra 4.1 ring (RF=2 test) ==="
docker rm -f tpop_cass1 tpop_cass2 tpop_cass3 >/dev/null 2>&1 || true
docker network rm "$NET_NAME" >/dev/null 2>&1 || true
docker network create "$NET_NAME" >/dev/null

docker run -d --name tpop_cass1 --network "$NET_NAME" \
  -e CASSANDRA_CLUSTER_NAME="tpop-dist" \
  -e CASSANDRA_DC="datacenter1" \
  -e CASSANDRA_RACK="rack1" \
  -e MAX_HEAP_SIZE="2G" -e HEAP_NEWSIZE="512M" \
  cassandra:4.1 >/dev/null

IP1="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' tpop_cass1)"
echo "Waiting for seed node tpop_cass1 ($IP1)..."
for i in $(seq 1 60); do
  if docker exec tpop_cass1 cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; then break; fi
  sleep 2
done

for idx in 2 3; do
  docker run -d --name "tpop_cass${idx}" --network "$NET_NAME" \
    -e CASSANDRA_CLUSTER_NAME="tpop-dist" \
    -e CASSANDRA_DC="datacenter1" \
    -e CASSANDRA_RACK="rack1" \
    -e CASSANDRA_SEEDS="$IP1" \
    -e MAX_HEAP_SIZE="2G" -e HEAP_NEWSIZE="512M" \
    cassandra:4.1 >/dev/null
  echo "Waiting for tpop_cass${idx} to join ring and open CQL port 9042..."
  for i in $(seq 1 90); do
    UN_CNT="$(docker exec tpop_cass1 nodetool status 2>/dev/null | grep -c '^UN ' || true)"
    if [ "$UN_CNT" -ge "$idx" ] && docker exec "tpop_cass${idx}" cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; then break; fi
    sleep 3
  done
done

IP2="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' tpop_cass2)"
IP3="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' tpop_cass3)"
echo "=== nodetool status (expect 3 x UN) ==="
docker exec tpop_cass1 nodetool status
HOSTS="${IP1},${IP2},${IP3}"

echo "=== 3. Verifying JanusGraphPersistentBenchmark (50K flights, RF=2, LOCAL_QUORUM, batched vs unbatched tBFS) ==="
(cd "$VERIFY_DIR" && java -Xms4g -Xmx4g -cp "classes:lib/*" \
  com.temporal.gremlin.bench.JanusGraphPersistentBenchmark \
  --backend cql --hosts "$HOSTS" --rf 2 --dc datacenter1 \
  --warmup 3 --runs 5 --compare-unbatched-tbfs \
  /tmp/tpop_jg_verify 50000)

echo "=== 4. Verifying JanusGraphLuceneIndexBenchmark (50K edges, RF=2, LOCAL_QUORUM, sampled + skewed burst) ==="
(cd "$VERIFY_DIR" && java -Xms4g -Xmx4g -cp "classes:lib/*" \
  com.temporal.gremlin.bench.JanusGraphLuceneIndexBenchmark \
  --hosts "$HOSTS" --rf 2 --dc datacenter1 \
  --max-est-hits 3000 --warmup 2 --runs 5 50000)

echo "=== LOCAL 3-NODE VERIFICATION PASSED 100% ==="
