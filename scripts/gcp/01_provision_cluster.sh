#!/usr/bin/env bash
# Provisions a 4-VM GCP cluster (3 x Cassandra 4.1 nodes + 1 x JanusGraph client)
# within the Free Trial 8-vCPU regional quota (~€0.37/hr total).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ZONE="${ZONE:-europe-west1-b}"
REGION="${ZONE%-*}"
MACHINE_TYPE="${MACHINE_TYPE:-e2-highmem-2}" # 2 vCPU, 16 GB RAM -> 4 VMs = 8 vCPUs total
DISK_SIZE="${DISK_SIZE:-50GB}"
PREFIX="${PREFIX:-tpop-dist}"
FW_RULE="${PREFIX}-internal"
ENV_FILE="$SCRIPT_DIR/.cluster_env"

PROJECT_ID="$(gcloud config get-value project 2>/dev/null || true)"
if [ -z "$PROJECT_ID" ]; then
  echo "ERROR: No active GCP project. Run: gcloud auth login && gcloud config set project YOUR_PROJECT_ID"
  exit 1
fi

echo "=== Checking regional vCPU quota in $REGION (project: $PROJECT_ID) ==="
FREE_CPUS="$(gcloud compute regions describe "$REGION" --format='json(quotas)' \
  | python3 -c 'import json,sys; qs=json.load(sys.stdin)["quotas"]; c=[q for q in qs if q["metric"]=="CPUS"][0]; print(int(c["limit"]-c["usage"]))')"
echo "Free vCPUs in $REGION: $FREE_CPUS"
if [ "$FREE_CPUS" -lt 8 ]; then
  echo "ERROR: Region $REGION only has $FREE_CPUS free vCPUs (need 8 for 4 x $MACHINE_TYPE). Try another ZONE."
  exit 1
fi

echo "=== Creating internal-only firewall rule ($FW_RULE) ==="
if ! gcloud compute firewall-rules describe "$FW_RULE" >/dev/null 2>&1; then
  gcloud compute firewall-rules create "$FW_RULE" \
    --direction=INGRESS --priority=1000 --network=default --action=ALLOW \
    --rules=tcp:7000,tcp:7001,tcp:7199,tcp:9042,icmp \
    --source-tags="$PREFIX" --target-tags="$PREFIX"
fi

VMS=("${PREFIX}-cass-1" "${PREFIX}-cass-2" "${PREFIX}-cass-3" "${PREFIX}-client")
echo "=== Creating 4 x $MACHINE_TYPE VMs in $ZONE ==="
gcloud compute instances create "${VMS[@]}" \
  --zone="$ZONE" \
  --machine-type="$MACHINE_TYPE" \
  --image-family=ubuntu-2204-lts --image-project=ubuntu-os-cloud \
  --boot-disk-size="$DISK_SIZE" --boot-disk-type=pd-balanced \
  --tags="$PREFIX"

IP1="$(gcloud compute instances describe "${PREFIX}-cass-1" --zone="$ZONE" --format='get(networkInterfaces[0].networkIP)')"
IP2="$(gcloud compute instances describe "${PREFIX}-cass-2" --zone="$ZONE" --format='get(networkInterfaces[0].networkIP)')"
IP3="$(gcloud compute instances describe "${PREFIX}-cass-3" --zone="$ZONE" --format='get(networkInterfaces[0].networkIP)')"
CLIENT_IP="$(gcloud compute instances describe "${PREFIX}-client" --zone="$ZONE" --format='get(networkInterfaces[0].networkIP)')"

cat > "$ENV_FILE" <<EOF
ZONE=$ZONE
PREFIX=$PREFIX
FW_RULE=$FW_RULE
IP1=$IP1
IP2=$IP2
IP3=$IP3
CLIENT_IP=$CLIENT_IP
HOSTS=${IP1},${IP2},${IP3}
EOF

echo "Cluster internal IPs: cass-1=$IP1 cass-2=$IP2 cass-3=$IP3 client=$CLIENT_IP"

SSH_OPTS=(--zone="$ZONE" --quiet --ssh-flag="-o ServerAliveInterval=30" --ssh-flag="-o ServerAliveCountMax=20")

echo "=== Waiting for SSH readiness on all 4 VMs ==="
for node in "${VMS[@]}"; do
  for i in $(seq 1 30); do
    if gcloud compute ssh "$node" "${SSH_OPTS[@]}" --command="true" >/dev/null 2>&1; then
      echo "SSH ready: $node"
      break
    fi
    if [ "$i" -eq 30 ]; then
      echo "ERROR: SSH timed out on $node"
      exit 1
    fi
    sleep 5
  done
done

echo "=== Installing Docker on Cassandra nodes and OpenJDK 17 on client (in parallel) ==="
PIDS=()
for node in "${PREFIX}-cass-1" "${PREFIX}-cass-2" "${PREFIX}-cass-3"; do
  gcloud compute ssh "$node" "${SSH_OPTS[@]}" --command="
    sudo cloud-init status --wait >/dev/null 2>&1 || true
    sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker.io >/dev/null
    sudo systemctl enable --now docker
    sudo usermod -aG docker \$USER
    sudo docker pull -q cassandra:4.1
  " &
  PIDS+=($!)
done

gcloud compute ssh "${PREFIX}-client" "${SSH_OPTS[@]}" --command="
  sudo cloud-init status --wait >/dev/null 2>&1 || true
  sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq openjdk-17-jre-headless >/dev/null
  mkdir -p ~/tpop_bench/results
  java -version
" &
PIDS+=($!)

for pid in "${PIDS[@]}"; do
  wait "$pid"
done

echo "=== Bootstrapping 3-node Apache Cassandra 4.1 ring (datacenter1, 8 GB heap/node) ==="
start_cass() {
  local node="$1" ip="$2" seeds="$3"
  gcloud compute ssh "$node" --zone="$ZONE" --quiet --command="
    sudo docker rm -f cassandra >/dev/null 2>&1 || true
    sudo mkdir -p /var/lib/cassandra_tpop
    sudo docker run -d --name cassandra --network host \
      -v /var/lib/cassandra_tpop:/var/lib/cassandra \
      -e CASSANDRA_CLUSTER_NAME='tpop-gcp' \
      -e CASSANDRA_DC='datacenter1' \
      -e CASSANDRA_RACK='rack1' \
      -e CASSANDRA_LISTEN_ADDRESS='$ip' \
      -e CASSANDRA_BROADCAST_ADDRESS='$ip' \
      -e CASSANDRA_BROADCAST_RPC_ADDRESS='$ip' \
      -e CASSANDRA_RPC_ADDRESS='$ip' \
      -e CASSANDRA_SEEDS='$seeds' \
      -e MAX_HEAP_SIZE='8G' \
      -e HEAP_NEWSIZE='2G' \
      cassandra:4.1 >/dev/null
  "
}

start_cass "${PREFIX}-cass-1" "$IP1" "$IP1,$IP2"
echo "Waiting for seed cass-1 ($IP1)..."
for i in $(seq 1 60); do
  if gcloud compute ssh "${PREFIX}-cass-1" --zone="$ZONE" --quiet --command="sudo docker exec cassandra cqlsh $IP1 -e 'DESCRIBE KEYSPACES'" >/dev/null 2>&1; then
    break
  fi
  sleep 3
done

start_cass "${PREFIX}-cass-2" "$IP2" "$IP1,$IP2"
echo "Waiting for cass-2 ($IP2) to join and open CQL 9042..."
for i in $(seq 1 90); do
  CNT="$(gcloud compute ssh "${PREFIX}-cass-1" --zone="$ZONE" --quiet --command="sudo docker exec cassandra nodetool status | grep -c '^UN '" 2>/dev/null || echo 0)"
  if [ "$CNT" -ge 2 ] && gcloud compute ssh "${PREFIX}-cass-2" --zone="$ZONE" --quiet --command="sudo docker exec cassandra cqlsh $IP2 -e 'DESCRIBE KEYSPACES'" >/dev/null 2>&1; then break; fi
  sleep 4
done

start_cass "${PREFIX}-cass-3" "$IP3" "$IP1,$IP2"
echo "Waiting for cass-3 ($IP3) to join and open CQL 9042..."
for i in $(seq 1 90); do
  CNT="$(gcloud compute ssh "${PREFIX}-cass-1" --zone="$ZONE" --quiet --command="sudo docker exec cassandra nodetool status | grep -c '^UN '" 2>/dev/null || echo 0)"
  if [ "$CNT" -ge 3 ] && gcloud compute ssh "${PREFIX}-cass-3" --zone="$ZONE" --quiet --command="sudo docker exec cassandra cqlsh $IP3 -e 'DESCRIBE KEYSPACES'" >/dev/null 2>&1; then break; fi
  sleep 4
done

echo "=== Verifying 3-node cluster status & inter-node RTT ==="
gcloud compute ssh "${PREFIX}-cass-1" --zone="$ZONE" --quiet --command="sudo docker exec cassandra nodetool status"
gcloud compute ssh "${PREFIX}-client" --zone="$ZONE" --quiet --command="ping -c 5 $IP1 && ping -c 5 $IP2 && ping -c 5 $IP3"
echo "=== CLUSTER READY! Run 02_run_distributed_benchmarks.sh next, then 03_teardown_cluster.sh ==="
