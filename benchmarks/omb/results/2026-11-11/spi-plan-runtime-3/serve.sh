#!/usr/bin/env bash
set -euo pipefail
exec 9>/home/ubuntu/omb-pair.lock
flock -n 9
[[ -z $(sudo docker ps -q) ]]
! pgrep -x java >/dev/null
out=/home/ubuntu/spiplan018-runtime-3
mkdir "$out"
name=omb-spiplan018-runtime-3
image=sha256:6821d31236114005fd88bc092f63721b540538169b8f048e09771ed68e24da19
library=/home/ubuntu/candidate-spiplan018/pg_broker-cached.so
printf '%s  %s\n' 54980f7a3ceab591e9bfd3eda0c040b6fc26bb6e20096237d341192c8272fa3f "$library" | sha256sum -c -
# A fresh test database is reachable only through the host's loopback interface.
sudo docker run -d --name "$name" --memory=2g --cpus=2 -p 127.0.0.1:55433:5432 \
 -v "$name-data:/data" -v "$library:/opt/pgsql/lib/pg_broker.so:ro" "$image" \
 bash -c 'set -e; if [[ ! -f /data/PG_VERSION ]]; then initdb -D /data -U postgres --auth=trust; printf "\nhost all postgres 172.17.0.1/32 trust\n" >> /data/pg_hba.conf; fi; exec postgres -D /data -h 0.0.0.0'
cleanup() { sudo docker logs "$name" > "$out/postgres.log" 2>&1; sudo docker stop -t 20 "$name" >/dev/null; }
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
ready=0
for attempt in $(seq 1 60); do
 if sudo docker exec "$name" pg_isready -U postgres >/dev/null; then ready=1; break; fi
 sleep 1
done
[[ "$ready" = 1 ]]
sudo docker exec "$name" psql -U postgres -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION pg_broker'
for minor in $(seq 5 17); do
 next=$((minor+1))
 sudo docker cp "/home/ubuntu/pg-broker/crates/extension/sql/pg_broker--0.1.$minor--0.1.$next.sql" "$name:/opt/pgsql/share/extension/"
done
sudo docker exec "$name" psql -U postgres -v ON_ERROR_STOP=1 \
 -c "ALTER EXTENSION pg_broker UPDATE TO '0.1.18'" \
 -c 'ALTER TABLE broker.batches ALTER data SET COMPRESSION lz4'
sudo docker exec "$name" sha256sum /opt/pgsql/lib/pg_broker.so > "$out/library.sha256"
sudo docker exec "$name" psql -U postgres -Atc "SELECT version(),extversion,current_setting('fsync'),current_setting('full_page_writes'),current_setting('synchronous_commit'),current_setting('wal_sync_method') FROM pg_extension WHERE extname='pg_broker'" > "$out/settings.txt"
touch "$out/ready"
for attempt in $(seq 1 600); do
 [[ ! -f "$out/done" ]] || { touch "$out/complete"; exit 0; }
 sleep 1
done
exit 124
