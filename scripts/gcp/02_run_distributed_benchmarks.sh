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

SSH_OPTS=(--zone="$ZONE" --quiet --ssh-flag="-o ServerAliveInterval=30" --ssh-flag="-o ServerAliveCountMax=40")

echo "=== 1. Packaging clean bundle & compact exact 5M OpenSky subset ==="
(cd "$REPO_ROOT/../T-tinkerpop" && mvn -o -q -pl gremlin-core,tinkergraph-gremlin clean install -Dmaven.test.skip=true -Dmaven.javadoc.skip=true -Dmaven.compiler.useIncrementalCompilation=false)
(cd "$REPO_ROOT" && mvn -o -q clean compile dependency:copy-dependencies -DoutputDirectory=target/lib -Dmaven.compiler.useIncrementalCompilation=false)
tar -czf "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" -C "$REPO_ROOT/target" classes lib

# Build compact exact 5.2M-flight CSV retaining only the 4 parsed columns (o,d,firstseen,lastseen)
# in their exact column positions 5..8 -> ~45 MB gzipped instead of 2.15 GB raw text!
SUBSET_GZ="$REPO_ROOT/target/flightlist_subset_5m.csv.gz"
python3 - "$REPO_ROOT/datasets" "$SUBSET_GZ" <<'PYEOF'
import glob, gzip, os, sys
ds_dir, out_gz = sys.argv[1], sys.argv[2]
files = sorted(glob.glob(os.path.join(ds_dir, "flightlist_*.csv")))
if not files:
    raise SystemExit("No flightlist_*.csv files found in " + ds_dir)
written = 0
target = 5_200_000
with gzip.open(out_gz, "wt", encoding="utf-8", compresslevel=6) as out:
    out.write("c0,c1,c2,c3,c4,origin,destination,firstseen,lastseen\n")
    for path in files:
        if written >= target:
            break
        with open(path, "r", encoding="utf-8") as f:
            f.readline()
            for line in f:
                p = line.split(",")
                if len(p) < 9:
                    continue
                o, d = p[5].strip(), p[6].strip()
                if not o or not d:
                    continue
                out.write(f",,,,,{o},{d},{p[7].strip()},{p[8].strip()}\n")
                written += 1
                if written >= target:
                    break
print(f"Prepared exact OpenSky subset: {written:,} rows -> {out_gz}")
PYEOF
echo "Upload sizes: bundle=$(du -sh "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" | awk '{print $1}'), dataset=$(du -sh "$SUBSET_GZ" | awk '{print $1}')"

gcloud compute scp --zone="$ZONE" --quiet \
  "$REPO_ROOT/target/tpop-dist-bundle.tar.gz" "$SUBSET_GZ" \
  "${PREFIX}-client:~/tpop_bench/"

gcloud compute ssh "${PREFIX}-client" "${SSH_OPTS[@]}" --command="
  cd ~/tpop_bench && rm -rf classes lib datasets && mkdir -p datasets results
  tar -xzf tpop-dist-bundle.tar.gz
  gunzip -c flightlist_subset_5m.csv.gz > datasets/flightlist_20190101_20190131.csv
  rm -f flightlist_subset_5m.csv.gz
  wc -l datasets/flightlist_20190101_20190131.csv
"

echo "=== 2. Recording cluster topology & network RTT ==="
gcloud compute ssh "${PREFIX}-cass-1" "${SSH_OPTS[@]}" --command="sudo docker exec cassandra nodetool status" \
  | tee "$LOCAL_OUT/cluster_nodetool_status.log"
gcloud compute ssh "${PREFIX}-client" "${SSH_OPTS[@]}" --command="
  for ip in $IP1 $IP2 $IP3; do echo \"--- ping \$ip ---\"; ping -c 10 -i 0.2 \$ip; done
" | tee "$LOCAL_OUT/cluster_network_rtt.log"

echo "=== 3. Running OpenSky 500K, 1M, and 5M on 3-node Cassandra (RF=2, LOCAL_QUORUM, db-cache=true) ==="
for scale in 500000 1000000 5000000; do
  SKIP_FLAG=""
  [ "$scale" != "500000" ] && SKIP_FLAG="--skip-integrity"
  WARM_FLAG="--warmup 2 --runs 5"
  [ "$scale" = "5000000" ] && WARM_FLAG="--warmup 1 --runs 3"
  echo "--- Scale $scale (warm db-cache=true, batched vs unbatched tBFS, $WARM_FLAG) ---"
  gcloud compute ssh "${PREFIX}-client" "${SSH_OPTS[@]}" --command="
    cd ~/tpop_bench
    java -Xms12g -Xmx12g -XX:+AlwaysPreTouch -cp 'classes:lib/*' \
      com.temporal.gremlin.bench.JanusGraphPersistentBenchmark \
      --backend cql --hosts '$HOSTS' --rf 2 --dc datacenter1 \
      --read-cl LOCAL_QUORUM --write-cl LOCAL_QUORUM \
      --db-cache true --compare-unbatched-tbfs $SKIP_FLAG $WARM_FLAG \
      /tmp/tpop_jg $scale
  " | tee "$LOCAL_OUT/gcp_3node_opensky_${scale}_cached.log"
done

echo "=== 4. Running OpenSky 1M Cold-Cache (db-cache=false, pure multi-node network I/O) ==="
gcloud compute ssh "${PREFIX}-client" "${SSH_OPTS[@]}" --command="
  cd ~/tpop_bench
  java -Xms12g -Xmx12g -XX:+AlwaysPreTouch -cp 'classes:lib/*' \
    com.temporal.gremlin.bench.JanusGraphPersistentBenchmark \
    --backend cql --hosts '$HOSTS' --rf 2 --dc datacenter1 \
    --read-cl LOCAL_QUORUM --write-cl LOCAL_QUORUM \
    --db-cache false --compare-unbatched-tbfs --skip-integrity \
    --warmup 2 --runs 5 \
    /tmp/tpop_jg 1000000
" | tee "$LOCAL_OUT/gcp_3node_opensky_1000000_coldcache.log"

echo "=== 5. Running Distributed 3-Node Cassandra (RF=2) + Sampled Lucene 500K (Uniform + Skewed Burst) ==="
gcloud compute ssh "${PREFIX}-client" "${SSH_OPTS[@]}" --command="
  cd ~/tpop_bench
  java -Xms12g -Xmx12g -XX:+AlwaysPreTouch -cp 'classes:lib/*' \
    com.temporal.gremlin.bench.JanusGraphLuceneIndexBenchmark \
    --hosts '$HOSTS' --rf 2 --dc datacenter1 \
    --read-cl LOCAL_QUORUM --write-cl LOCAL_QUORUM \
    --warmup 2 --runs 5 --max-est-hits 30000 500000
" | tee "$LOCAL_OUT/gcp_3node_lucene_sampled_500k.log"

echo "=== ALL GCP DISTRIBUTED BENCHMARKS COMPLETE! Logs saved in $LOCAL_OUT ==="
echo "IMPORTANT: Run scripts/gcp/03_teardown_cluster.sh NOW to stop billing!"
