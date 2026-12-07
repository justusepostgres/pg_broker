#!/usr/bin/env bash
# Run only on the idle OCI benchmark server. Never changes database settings.
set -euo pipefail
label=${1:?Usage: probe-wal-sync.sh unique-label}
[[ "$label" =~ ^[a-z0-9][a-z0-9-]{0,31}$ ]] || exit 2
image=sha256:6821d31236114005fd88bc092f63721b540538169b8f048e09771ed68e24da19
out="/home/ubuntu/results/wal-sync-$label"
exec 9>/home/ubuntu/omb-pair.lock
flock -n 9
[[ -z $(sudo docker ps -q) ]]
! pgrep -x java >/dev/null
[[ ! -e "$out" ]]
# The completed capacity trial identifies the real benchmark WAL filesystem.
volume=omb-pair-018-capacity90k-1-data
wal_path=$(sudo docker volume inspect --format '{{.Mountpoint}}' "$volume")
[[ "$wal_path" = /var/lib/docker/volumes/"$volume"/_data ]]
sudo test -d "$wal_path/pg_wal"
sudo test ! -L "$wal_path/pg_wal"
mkdir "$out"
[[ $(sudo stat -c %d "$wal_path/pg_wal") = $(stat -c %d "$out") ]]
sudo docker image inspect "$image" --format '{{.Id}}' >"$out/image.txt"
[[ $(cat "$out/image.txt") = "$image" ]]
cp /home/ubuntu/omb-volume-profile.json "$out/volume-profile.json"
uname -a >"$out/host.txt"
date -u +%FT%TZ >"$out/started.txt"
sudo stat -c '%d %m' "$wal_path/pg_wal" >"$out/wal-filesystem.txt"
stat -c '%d %m' "$out" >"$out/probe-filesystem.txt"
printf '%s\n' 'Filesystem microbenchmark only; no database configuration changed and no Kafka-performance acceptance.' >"$out/scope.txt"
probe_uid=$(id -u); probe_gid=$(id -g)
cleanup() {
 local status=$? container_id
 if [[ -s "$out/container-id.txt" ]]; then
  container_id=$(cat "$out/container-id.txt")
  if [[ "$container_id" =~ ^[a-f0-9]{64}$ ]]; then
   sudo docker stop --time 5 "$container_id" >/dev/null 2>&1 || true
  fi
 fi
 return "$status"
}
trap cleanup EXIT
timeout --signal=TERM --kill-after=10s 300s sudo docker run --rm \
 --cidfile "$out/container-id.txt" \
 --name "omb-wal-sync-$label" --network none --cpuset-cpus=0,1 --memory=256m \
 --user "$probe_uid:$probe_gid" --mount "type=bind,src=$out,dst=/probe" \
 "$image" /bin/sh -ec 'pg_test_fsync --version; pg_test_fsync -s 5 -f /probe/test.out' \
 >"$out/probe.log" 2>&1
date -u +%FT%TZ >"$out/complete.txt"
