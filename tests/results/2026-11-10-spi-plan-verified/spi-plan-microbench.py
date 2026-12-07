from pathlib import Path
import os,json,time,hashlib,uuid
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from kafka.record.default_records import DefaultRecordBatchBuilder
root=Path.cwd();dsn=os.environ['DATABASE_URL'];results=[]
builder=DefaultRecordBatchBuilder(2,0,False,-1,-1,-1,1024*1024)
for index in range(256):
 assert builder.append(index,1700000000000,None,b'x'*1024,[]) is not None
batch=bytes(builder.build());libraries={name:root/f'.dev/spi-plan-{name}-library.so' for name in ['default','cache']}
for round_index,order in enumerate([['default','cache'],['cache','default'],['default','cache']]):
 for name in order:
  with psycopg.connect(dsn,autocommit=True) as conn:
   assert conn.execute("SELECT extversion FROM pg_extension WHERE extname='pg_broker'").fetchone()[0]=='0.1.18'
   assert conn.execute("SELECT current_setting('fsync'),current_setting('full_page_writes'),current_setting('synchronous_commit')").fetchone()==('on','on','on')
   conn.execute(sql.SQL("CREATE OR REPLACE FUNCTION public.broker_append_bytes(topic text,partition integer,data bytea) RETURNS jsonb AS {},'broker_append_bytes_wrapper' LANGUAGE c VOLATILE STRICT PARALLEL UNSAFE SECURITY DEFINER SET search_path=pg_catalog,broker").format(sql.Literal(str(libraries[name]))))
   topic='spi_probe_'+uuid.uuid4().hex
   conn.execute("INSERT INTO broker.topics(name,partitions) VALUES(%s,1)",(topic,))
   conn.execute("INSERT INTO broker.partitions(topic,partition) VALUES(%s,0)",(topic,))
   query="WITH a AS MATERIALIZED (SELECT public.broker_append_bytes(%s,0,%s) AS r FROM generate_series(1,%s)) SELECT count(*),min((r->>'error')::int),max((r->>'error')::int),sum((r->>'offset')::bigint) FROM a"
   for count,measured in [(100,False),(2000,True)]:
    started=time.perf_counter(); observed=conn.execute(query,(topic,batch,count)).fetchone();seconds=time.perf_counter()-started
    start=100*256 if measured else 0
    assert observed==(count,0,0,count*start+256*count*(count-1)//2),observed
    if measured:results.append(dict(round=round_index,variant=name,seconds=seconds,calls=count,records_per_call=256,microseconds_per_call=seconds/count*1e6))
   assert conn.execute('SELECT next_offset FROM broker.partitions WHERE topic=%s',(topic,)).fetchone()[0]==2100*256
report=dict(scope='Local debug-build append-call microbenchmark, one transaction per 2000 calls; not Kafka throughput or request acknowledgment latency. Same Rust build flags, SQL18, 256 1KiB records per batch, three alternating fresh-topic comparisons.',payload_sha256=hashlib.sha256(batch).hexdigest(),libraries={n:hashlib.sha256(p.read_bytes()).hexdigest() for n,p in libraries.items()},results=results)
Path('.dev/spi-plan-microbench-result.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
