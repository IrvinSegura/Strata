#!/usr/bin/env bash
# Regenerates the terminal images in docs/images from real runs: a three-node cluster on
# loopback, a node that joins it, a TLS server with an access token, a backup restored
# as a standalone server, the simulator and the cluster tests.
#
#   scripts/capture_screenshots.sh
#
# Needs a release build's dependencies, openssl, curl and Python with Rich.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo"
cargo build --release --quiet -p strata-server -p strata-cli -p strata-sim
export PATH="$repo/target/release:$PATH"

work="$(mktemp -d)"
transcripts="$work/transcripts"
mkdir -p "$transcripts"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT
cd "$work"

# Appends "$ <shown>" and the output of <command> to transcript $1.
show() {
  local file="$transcripts/$1" shown="$2"
  shift 2
  printf '$ %s\n' "$shown" >> "$file"
  "$@" >> "$file" 2>&1 || true
}
# Records a command that starts a server in the background without running it here.
note() { printf '$ %s\n' "$2" >> "$transcripts/$1"; }
background() {
  "$@" &
  pids+=($!)
}
wait_for() {
  for _ in $(seq 100); do
    strata-cli --addr "$1" --timeout 1 ping >/dev/null 2>&1 && return
    sleep 0.1
  done
  echo "nothing answers on $1" >&2
  exit 1
}

cluster="1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"
for id in 1 2 3; do
  background strata --data-dir "n$id" --node-id "$id" --cluster "$cluster" \
    --backup-dir backups --metrics-listen "127.0.0.1:910$id" 2> "n$id.log"
done
export STRATA_ADDR=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
for id in 1 2 3; do wait_for "127.0.0.1:700$id"; done
strata-cli put warmup 1 >/dev/null
strata-cli delete warmup >/dev/null

leader_port() {
  for id in 1 2 3 4; do
    if strata-cli --addr "127.0.0.1:700$id" --timeout 1 status 2>/dev/null | grep -q 'role  *leader'; then
      echo "700$id"
      return
    fi
  done
}
leader="$(leader_port)"
follower=7001
[[ "$leader" == 7001 ]] && follower=7002

# The cluster.
c=cluster.txt
show $c "export STRATA_ADDR=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003" true
show $c "strata-cli put user:1 Ada" strata-cli put user:1 Ada
show $c "strata-cli put user:2 Grace" strata-cli put user:2 Grace
show $c "strata-cli put user:3 Barbara" strata-cli put user:3 Barbara
show $c "strata-cli put order:1 '{\"user\":1,\"total\":\"1299.00\"}'" \
  strata-cli put order:1 '{"user":1,"total":"1299.00"}'
show $c "strata-cli --addr 127.0.0.1:$follower get user:2   # un seguidor: redirige al líder" \
  strata-cli --addr "127.0.0.1:$follower" get user:2
echo >> "$transcripts/$c"
show $c "strata-cli scan --prefix user:" strata-cli scan --prefix user:
show $c "strata-cli --addr 127.0.0.1:$leader status" strata-cli --addr "127.0.0.1:$leader" status

# Membership: node 4 joins, a follower leaves.
m=membership.txt
note $m "strata --data-dir n4 --node-id 4 --join --advertise 127.0.0.1:7004 &"
background strata --data-dir n4 --node-id 4 --join --advertise 127.0.0.1:7004 2> n4.log
sleep 0.5
show $m "strata-cli member list" strata-cli member list
show $m "strata-cli member add 4 127.0.0.1:7004" strata-cli member add 4 127.0.0.1:7004
sleep 0.5
show $m "strata-cli --addr 127.0.0.1:7004 scan --keys-only   # sus datos, de la réplica" \
  strata-cli --addr 127.0.0.1:7004 scan --keys-only
leaving=3
[[ "$leader" == 7003 ]] && leaving=2
show $m "strata-cli member remove $leaving" strata-cli member remove "$leaving"
show $m "strata-cli member list" strata-cli member list
show $m "grep -h 'Raft log opened\\|connected to peer' n4.log | head -3" \
  bash -c "grep -h 'Raft log opened\|connected to peer' n4.log | head -3 | sed -E 's/\.[0-9]+Z/Z/'"

# Observability.
o=observability.txt
show $o "curl -s 127.0.0.1:910${leader: -1}/health" curl -s "127.0.0.1:910${leader: -1}/health"
show $o "curl -s 127.0.0.1:910${leader: -1}/metrics | grep -E '^strata_(raft|requests_total|block_cache)'" \
  bash -c "curl -s 127.0.0.1:910${leader: -1}/metrics | grep -E '^strata_(raft|requests_total|block_cache)'"

# Hot backup, restored as a standalone server.
b=backup.txt
show $b "strata-cli --addr 127.0.0.1:$leader checkpoint nightly-2026-12-08" \
  strata-cli --addr "127.0.0.1:$leader" checkpoint nightly-2026-12-08
show $b "ls backups/nightly-2026-12-08" ls backups/nightly-2026-12-08
show $b "cp -r backups/nightly-2026-12-08 restored" cp -r backups/nightly-2026-12-08 restored
note $b "strata --data-dir restored --listen 127.0.0.1:7300 &"
background strata --data-dir restored --listen 127.0.0.1:7300 2> restored.log
wait_for 127.0.0.1:7300
show $b "strata-cli --addr 127.0.0.1:7300 scan" strata-cli --addr 127.0.0.1:7300 scan

# TLS and an access token.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 \
  -subj "/CN=Strata demo CA" -keyout ca-key.pem -out ca.pem \
  -addext basicConstraints=critical,CA:TRUE 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=127.0.0.1" \
  -keyout node-key.pem -out node.csr 2>/dev/null
openssl x509 -req -in node.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
  -extfile <(printf 'subjectAltName=IP:127.0.0.1\n') -out node.pem 2>/dev/null
s=security.txt
note $s "STRATA_AUTH_TOKEN=s3cr3t strata --data-dir secure --listen 127.0.0.1:7200 --tls-cert node.pem --tls-key node-key.pem &"
STRATA_AUTH_TOKEN=s3cr3t background strata --data-dir secure --listen 127.0.0.1:7200 \
  --tls-cert node.pem --tls-key node-key.pem 2> secure.log
sleep 0.5
show $s "strata-cli --addr 127.0.0.1:7200 ping   # sin TLS" \
  strata-cli --addr 127.0.0.1:7200 --timeout 2 ping
show $s "strata-cli --addr 127.0.0.1:7200 --tls-ca ca.pem put user:1 Ada   # sin token" \
  strata-cli --addr 127.0.0.1:7200 --tls-ca ca.pem put user:1 Ada
export STRATA_TOKEN=s3cr3t
show $s "export STRATA_TOKEN=s3cr3t" true
show $s "strata-cli --addr 127.0.0.1:7200 --tls-ca ca.pem put user:1 Ada" \
  strata-cli --addr 127.0.0.1:7200 --tls-ca ca.pem put user:1 Ada
show $s "strata-cli --addr 127.0.0.1:7200 --tls-ca ca.pem get user:1" \
  strata-cli --addr 127.0.0.1:7200 --tls-ca ca.pem get user:1
echo >> "$transcripts/$s"
unset STRATA_TOKEN

# The simulator and the cluster tests.
show simulation.txt "strata-sim --seeds 8 --first 2026" strata-sim --seeds 8 --first 2026
(cd "$repo" && cargo test --quiet -p strata-server --test cluster >/dev/null 2>&1) || true
show tests.txt "cargo test -p strata-server --test cluster" \
  bash -c "cd '$repo' && cargo test -p strata-server --test cluster 2>/dev/null | grep -v '^$'"

render() {
  python3 "$repo/scripts/render_terminal.py" "$transcripts/$1.txt" "$repo/docs/images/$1.svg" \
    --title "$2" --width "${3:-110}"
}
render cluster "strata-cli contra un clúster de tres nodos"
render membership "Un nodo se une y otro sale"
render observability "Salud y métricas de Prometheus" 100
render backup "Respaldo en caliente, restaurado como servidor"
render security "TLS y token de acceso" 120
render simulation "Simulación determinista" 150
render tests "Pruebas del clúster sobre TCP real" 100
echo "images written to docs/images"
