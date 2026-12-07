from pathlib import Path
import subprocess,os,shutil,json
root=Path.cwd(); bindir=Path('/opt/homebrew/opt/postgresql@17/bin')
data=root/'.dev/spi-plan-error-recovery-default-native-pg'; log=root/'.dev/spi-plan-error-recovery-default-native-postgres.log'
assert not data.exists()
def run(*args):
 result=subprocess.run([str(bindir/args[0]),*args[1:]],text=True,capture_output=True)
 if result.returncode: print(result.stdout, result.stderr, flush=True)
 result.check_returncode();return result
started=False
try:
 run('initdb','-D',str(data),'-U','postgres','--auth=trust')
 with (data/'postgresql.conf').open('a') as f:f.write("\nwal_init_zero = off\nport = 55432\nlisten_addresses = '127.0.0.1'\n")
 run('pg_ctl','-D',str(data),'-l',str(log),'-o','-p 55432 -h 127.0.0.1 -k /tmp','start');started=True
 run('psql','-h','127.0.0.1','-p','55432','-U','postgres','-v','ON_ERROR_STOP=1','-c',"CREATE EXTENSION pg_broker VERSION '0.1.18'")
 candidate=root/'.dev/spi-plan-default-library.so'
 assert candidate.is_file()
 run('psql','-h','127.0.0.1','-p','55432','-U','postgres','-v','ON_ERROR_STOP=1','-c',"CREATE OR REPLACE FUNCTION public.broker_append_bytes(topic text,partition integer,data bytea) RETURNS jsonb AS '"+str(candidate)+"','broker_append_bytes_wrapper' LANGUAGE c VOLATILE STRICT PARALLEL UNSAFE SECURITY DEFINER SET search_path=pg_catalog,broker")
 settings=run('psql','-h','127.0.0.1','-p','55432','-U','postgres','-Atc',"SELECT current_setting('wal_init_zero'),current_setting('fsync'),current_setting('full_page_writes'),current_setting('synchronous_commit'),extversion FROM pg_extension WHERE extname='pg_broker'").stdout.strip()
 assert settings=='off|on|on|on|0.1.18',settings
 env=dict(os.environ,DATABASE_URL='host=127.0.0.1 port=55432 user=postgres dbname=postgres',PG_CONFIG=str(bindir/'pg_config'),PG_BROKER_REQUIRE_LZ4='1',PG_BROKER_TEST_SPI_PLAN_CACHE='1',PG_BROKER_TEST_PGDATA=str(data),PG_BROKER_TEST_PG_CTL=str(bindir/'pg_ctl'))
 with (root/'.dev/spi-plan-error-recovery-default-native-tests.log').open('w') as f:
  result=subprocess.run([str(root/'.venv/bin/pytest'),'-q','tests/test_spi_plan_cache.py','tests/test_binary_append.py','tests/test_wire.py::test_produce_batch_database_failure_rolls_back_every_partition','tests/test_wire.py::test_produce_batch_uses_one_transaction_and_canonical_lock_order','tests/test_transaction_settings.py'],env=env,stdout=f,stderr=subprocess.STDOUT,timeout=240)
 print((root/'.dev/spi-plan-error-recovery-default-native-tests.log').read_text())
 assert result.returncode==0,result.returncode
 final=run('psql','-h','127.0.0.1','-p','55432','-U','postgres','-Atc',"SELECT current_setting('wal_init_zero'),current_setting('fsync'),current_setting('full_page_writes'),current_setting('synchronous_commit')").stdout.strip()
 assert final=='off|on|on|on',final
 (root/'.dev/spi-plan-error-recovery-default-native-result.json').write_text(json.dumps(dict(exit_code=result.returncode,initial_settings=settings,final_settings=final),indent=2)+'\n')
finally:
 if started:run('pg_ctl','-D',str(data),'-m','fast','-w','stop')
 if data.exists():shutil.rmtree(data)
