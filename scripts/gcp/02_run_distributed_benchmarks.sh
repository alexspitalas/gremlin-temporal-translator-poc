#!/usr/bin/env bash
# Uploads verified bundle + OpenSky datasets to the GCP client VM, runs all distributed
# 3-node Cassandra 4.1 (RF=2, LOCAL_QUORUM) benchmarks, and downloads all logs locally.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
ENV_FILE="$SCRIPT_DIR/.cluster_env"
LOCAL_OUT="${1:-$REPO_ROOT/gcp_results}"

if [ ! -f "$ENV_FILE" ]; then
  echo "ERROR: $ENV_FILE not found. Run 01_provision_cluster.sh first."
  exit 1
fi
# shellcheck source=/dev/null
source "$ENV_FILE"
mkdir -p "$LOCAL_OUT"

echo "=== 1. Packaging clean bundle ==="
(cd "$REPO_ROOT" && mvn -o -q clean compile dependency:copy-dependencies -DoutputDirectory=target/lib -Dmaven.compiler.useIncrementalCompilation=false)
tar -czf "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" -C "$REPO_ROOT/target" classes lib

# Collect the minimum OpenSky monthly CSVs needed for 5M flights (~5 files)
CSV_FILES=()
TOTAL_LINES=0
for f in $(ls "$REPO_ROOT"/datasets/flightlist_*.csv | sort); do
  CSV_FILES+=("$f")
  L="$(wc -l < "$f")"
  TOTAL_LINES=$((TOTAL_LINES + L))
  if [ "$TOTAL_LINES" -ge 5500000 ]; then break; fi
done
echo "Uploading bundle + ${#CSV_FILES[@]} OpenSky CSVs ($TOTAL_LINES total rows) to ${PREFIX}-client..."

gcloud compute scp --zone="$ZONE" --compress \
  "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" \
  "${PREFIX}-client:~/tpop_bench/"

gcloud compute ssh "${PREFIX}-client" --zone="$ZONE" --quiet --command="
  cd ~/tpop_bench && rm -rf classes lib datasets && mkdir -p datasets results
  tar -xzf tpop-dist-bundle.tar.gz
"

gcloud compute scp --zone="$ZONE" --compress \
  "${CSV_FILES[@]}" \
  "${PREFIX}-client:~/tpop_bench/datasets/"

echo "=== 2. Recording cluster topology & network RTT ==="
gcloud compute ssh "${PREFIX}-cass-1" --zone="$ZONE" --quiet --command="sudo docker exec cassandra nodetool status" \
  | tee "$LOCAL_OUT/cluster_nodetool_status.log"
gcloud compute ssh "${PREFIX}-client" --zone="$ZONE" --quiet --command="
  for ip in $IP1 $IP2 $IP3; do echo \"--- ping \$ip ---\"; ping -c 10 -i 0.2 \$ip; done
" | tee "$LOCAL_OUT/cluster_network_rtt.log"

echo "=== 3. Running OpenSky 500K, 1M, and 5M on 3-node Cassandra (RF=2, LOCAL_QUORUM, db-cache=true) ==="
for scale in 500000 1000000 5000000; do
  SKIP_FLAG=""
  [ "$scale" != "500000" ] && SKIP_FLAG="--skip-integrity"
  echo "--- Scale $scale (warm db-cache=true, batched vs unbatched tBFS) ---"
  gcloud compute ssh "${PREFIX}-client" --zone="$ZONE" --quiet --command="
    cd ~/tpop_bench
    java -Xms12g -Xmx12g -XX:+AlwaysPreTouch -cp 'classes:lib/*' \
      com.temporal.gremlin.bench.JanusGraphPersistentBenchmark \
      --backend cql --hosts '$HOSTS' --rf 2 --dc datacenter1 \
      --read-cl LOCAL_QUORUM --write-cl LOCAL_QUORUM \
      --db-cache true --compare-unbatched-tbfs $SKIP_FLAG \
      /tmp/tpop_jg $scale
  " | tee "$LOCAL_OUT/gcp_3node_opensky_${scale}_cached.log"
done

echo "=== 4. Running OpenSky 1M Cold-Cache (db-cache=false, pure multi-node network I/O) ==="
gcloud compute ssh "${PREFIX}-client" --zone="$ZONE" --quiet --command="
  cd ~/tpop_bench
  java -Xms12g -Xmx12g -XX:+AlwaysPreTouch -cp 'classes:lib/*' \
    com.temporal.gremlin.bench.JanusGraphPersistentBenchmark \
    --backend cql --hosts '$HOSTS' --rf 2 --dc datacenter1 \
    --read-cl LOCAL_QUORUM --write-cl LOCAL_QUORUM \
    --db-cache false --compare-unbatched-tbfs --skip-integrity \
    --warmup 5 --runs 11 \
    /tmp/tpop_jg 1000000
" | tee "$LOCAL_OUT/gcp_3node_opensky_1000000_coldcache.log"

echo "=== 5. Running Distributed 3-Node Cassandra (RF=2) + Sampled Lucene 500K (Uniform + Skewed Burst) ==="
gcloud compute ssh "${PREFIX}-client" --zone="$ZONE" --quiet --command="
  cd ~/tpop_bench
  java -Xms12g -Xmx12g -XX:+AlwaysPreTouch -cp 'classes:lib/*' \
    com.temporal.gremlin.bench.JanusGraphLuceneIndexBenchmark \
    --hosts '$HOSTS' --rf 2 --dc datacenter1 \
    --read-cl LOCAL_QUORUM --write-cl LOCAL_QUORUM \
    --max-est-hits 30000 500000
" | tee "$LOCAL_OUT/gcp_3node_lucene_sampled_500k.log"

echo "=== ALL GCP DISTRIBUTED BENCHMARKS COMPLETE! Logs saved in $LOCAL_OUT ==="
echo "IMPORTANT: Run scripts/gcp/03_teardown_cluster.sh NOW to stop billing!"
