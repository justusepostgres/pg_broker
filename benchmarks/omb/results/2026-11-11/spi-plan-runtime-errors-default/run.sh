#!/usr/bin/env bash
set -euo pipefail
exec 9>/home/ubuntu/omb-pair.lock
flock -n 9
[[ -z $(sudo docker ps -q) ]]
! pgrep -x java >/dev/null
out=/home/ubuntu/spiplan018-runtime-errors-default
mkdir "$out"
cd "$out"
printf '%s  %s\n' 283b0d5fc3f96de1d9504de107944b286111000226d7114d80920c3e4e4b62ae /home/ubuntu/spiplan018-runtime-errors-default-tests.tar.gz | sha256sum -c -
tar -xzf /home/ubuntu/spiplan018-runtime-errors-default-tests.tar.gz
mkdir -p .dev target/debug
cp /home/ubuntu/candidate-queryreset018/pg-broker-gateway target/debug/pg-broker-gateway
printf '%s  %s\n' 9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e target/debug/pg-broker-gateway | sha256sum -c -
test_image=sha256:65a93d69fa75478d554f4ad27c85c1e69fa184956261b4301ebaf6dbb0a3543d
printf '%s\n' "$test_image" > test-image.txt
sudo docker run --rm --network host --user "$(id -u):$(id -g)" --memory=1g -e HOME=/tmp -v "$out:/work" -w /work "$test_image" \
 bash -c 'set -e; python --version; python -m venv venv311; timeout 300 venv311/bin/pip install --only-binary=:all: -r tests/requirements.lock; venv311/bin/pip freeze > installed-dependencies.txt' > dependencies.log 2>&1
pytest_cloud() {
 sudo docker run --rm --network host --user "$(id -u):$(id -g)" --memory=1g \
  -e HOME=/tmp -e DATABASE_URL="$DATABASE_URL" -e PG_BROKER_TEST_SPI_PLAN_CACHE="$PG_BROKER_TEST_SPI_PLAN_CACHE" -e PG_BROKER_REQUIRE_LZ4="$PG_BROKER_REQUIRE_LZ4" \
  -v "$out:/work" -w /work "$test_image" /work/venv311/bin/pytest "$@"
}
name=omb-spiplan018-runtime-errors-default
image=sha256:6821d31236114005fd88bc092f63721b540538169b8f048e09771ed68e24da19
library=/home/ubuntu/candidate-spiplan018/pg_broker-default.so
printf '%s  %s\n' 6cb0bce459ca32035f45105e6d974df2574258696088a51307ec5634c2ddc7d3 "$library" | sha256sum -c -
# A fresh test database is reachable only through the host's loopback interface.
sudo docker run -d --name "$name" --memory=2g --cpus=2 -p 127.0.0.1:55433:5432 \
 -v "$name-data:/data" -v "$library:/opt/pgsql/lib/pg_broker.so:ro" "$image" \
 bash -c 'set -e; if [[ ! -f /data/PG_VERSION ]]; then initdb -D /data -U postgres --auth=trust; printf "\nhost all all 172.17.0.1/32 trust\n" >> /data/pg_hba.conf; fi; exec postgres -D /data -h 0.0.0.0'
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
export DATABASE_URL='host=127.0.0.1 port=55433 user=postgres dbname=postgres'
export PG_BROKER_TEST_SPI_PLAN_CACHE=1 PG_BROKER_REQUIRE_LZ4=1
pytest_cloud -q tests/test_spi_plan_cache.py tests/test_binary_append.py \
 tests/test_wire.py::test_produce_batch_database_failure_rolls_back_every_partition \
 tests/test_wire.py::test_produce_batch_uses_one_transaction_and_canonical_lock_order \
 tests/test_transaction_settings.py > tests.log 2>&1
query='SELECT topic,partition,next_offset FROM broker.partitions ORDER BY topic,partition'
sudo docker exec "$name" psql -U postgres -Atc "$query" > offsets-before.txt
sudo docker restart -t 20 "$name" > restart.txt
ready=0
for attempt in $(seq 1 30); do
 if sudo docker exec "$name" pg_isready -U postgres >/dev/null; then ready=1; break; fi
 sleep 1
done
[[ "$ready" = 1 ]]
sudo docker exec "$name" psql -U postgres -Atc "$query" > offsets-after.txt
[[ -s offsets-before.txt ]]
cmp offsets-before.txt offsets-after.txt
pytest_cloud -q tests/test_spi_plan_cache.py tests/test_binary_append.py > after-restart-tests.log 2>&1
sudo docker exec "$name" sha256sum /opt/pgsql/lib/pg_broker.so > library-after-restart.sha256
cmp library.sha256 library-after-restart.sha256
sudo docker exec "$name" psql -U postgres -Atc "SELECT current_setting('fsync'),current_setting('full_page_writes'),current_setting('synchronous_commit'),current_setting('wal_sync_method')" > durability-after-restart.txt
grep -qx 'on|on|on|fdatasync' durability-after-restart.txt
touch complete
