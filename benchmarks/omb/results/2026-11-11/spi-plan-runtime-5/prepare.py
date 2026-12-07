from pathlib import Path
import tarfile,hashlib,json
root=Path.cwd();out=root/'benchmarks/omb/results/2026-11-11/spi-plan-runtime-5'
files=['tests/conftest.py','tests/test_broker.py','tests/test_spi_plan_cache.py','tests/test_binary_append.py','tests/test_wire.py','tests/test_transaction_settings.py','tests/requirements.lock']
with tarfile.open(root/'.dev/spiplan018-runtime-5-tests.tar.gz','w:gz') as archive:
 for name in files:archive.add(root/name,arcname=name)
(out/'test-hashes.json').write_text(json.dumps({name:hashlib.sha256((root/name).read_bytes()).hexdigest() for name in files},indent=2)+'\n')
digest=hashlib.sha256((root/'.dev/spiplan018-runtime-5-tests.tar.gz').read_bytes()).hexdigest()
script=(out.with_name('spi-plan-runtime-3')/'serve.sh').read_text().replace('spiplan018-runtime-3','spiplan018-runtime-5')
script=script.replace('mkdir "$out"', '''mkdir "$out"
cd "$out"
printf '%s  %s\\n' '''+digest+''' /home/ubuntu/spiplan018-runtime-5-tests.tar.gz | sha256sum -c -
tar -xzf /home/ubuntu/spiplan018-runtime-5-tests.tar.gz
mkdir -p .dev target/debug
cp /home/ubuntu/candidate-queryreset018/pg-broker-gateway target/debug/pg-broker-gateway
printf '%s  %s\\n' 9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e target/debug/pg-broker-gateway | sha256sum -c -
python3 -m venv venv
timeout 300 venv/bin/pip install --only-binary=:all: -r tests/requirements.lock > dependencies.log 2>&1
venv/bin/pip freeze > installed-dependencies.txt''')
start=script.index('touch "$out/ready"')
script=script[:start]+'''export DATABASE_URL='host=127.0.0.1 port=55433 user=postgres dbname=postgres'
export PG_BROKER_TEST_SPI_PLAN_CACHE=1 PG_BROKER_REQUIRE_LZ4=1
venv/bin/pytest -q tests/test_spi_plan_cache.py tests/test_binary_append.py \\
 tests/test_wire.py::test_produce_batch_database_failure_rolls_back_every_partition \\
 tests/test_wire.py::test_produce_batch_uses_one_transaction_and_canonical_lock_order \\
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
venv/bin/pytest -q tests/test_spi_plan_cache.py tests/test_binary_append.py > after-restart-tests.log 2>&1
sudo docker exec "$name" sha256sum /opt/pgsql/lib/pg_broker.so > library-after-restart.sha256
cmp library.sha256 library-after-restart.sha256
sudo docker exec "$name" psql -U postgres -Atc "SELECT current_setting('fsync'),current_setting('full_page_writes'),current_setting('synchronous_commit'),current_setting('wal_sync_method')" > durability-after-restart.txt
grep -qx 'on|on|on|fdatasync' durability-after-restart.txt
touch complete
'''
(out/'run.sh').write_text(script)
(out/'bundle.json').write_text(json.dumps(dict(sha256=digest),indent=2)+'\n')
