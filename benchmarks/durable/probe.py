"""One disposable feasibility run. No production inputs, no release verdict."""
import hashlib
import json
import math
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg2
from coincurve import PrivateKey, PublicKeyXOnly
from psycopg2.extras import execute_values


def connection():
    db = psycopg2.connect(host="127.0.0.1", dbname="durable_synthetic",
                          user="postgres", password="disposable")
    db.autocommit = True
    with db.cursor() as setup:
        setup.execute("SET work_mem='16MB'")
        setup.execute("SET statement_timeout='150s'")
        setup.execute("SET jit=off")
        setup.execute("SET max_parallel_workers_per_gather=0")
    return db


db = connection()
cursor = db.cursor()
cursor.execute("CREATE SCHEMA feasibility")
cursor.execute("SET search_path=feasibility,public")
cursor.execute("CREATE EXTENSION pg_buffercache")


def query(sql, params=None, client=cursor):
    client.execute(sql, params)
    return client.fetchall() if client.description else []


def scalar(sql, params=None):
    return query(sql, params)[0][0]


def report(table):
    print("stock", table, query(f"""SELECT count(*),pg_table_size('{table}'),
        pg_indexes_size('{table}'),pg_total_relation_size('{table}') FROM {table}""")[0])


def mark():
    query("CHECKPOINT")
    return time.perf_counter(), scalar("SELECT pg_current_wal_insert_lsn()")


def cost(label, start):
    elapsed = time.perf_counter() - start[0]
    wal = scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)", (start[1],))
    print("cost", label, round(elapsed, 3), "s", wal, "wal")


def evict():
    query("CHECKPOINT")
    query("SELECT * FROM pg_buffercache_evict_all()")


def times(label, samples):
    ordered = sorted(samples)
    print("ms", label, len(samples), *[round(ordered[math.ceil(q*len(samples))-1], 3)
                                       for q in (.5, .95, .99)])


def key(i):
    return hashlib.sha256(str(i).encode()).hexdigest()


def calendar():
    # 120k and 240k memberships/day with 75% returning keys each day.
    # Absolute identity is deterministic, including across day boundaries.
    for table, field, expression in [
            ("members", "text", "encode(identity,'hex')"),
            ("short_members", "bytea", "identity")]:
        query(f"""CREATE TABLE {table}(day date,kind int,author {field},
                  PRIMARY KEY(day,kind,author))""")
        start = mark()
        query(f"""INSERT INTO {table}
            SELECT date '2026-01-01'+daynum, i%16, {expression}
            FROM generate_series(0,29) daynum CROSS JOIN generate_series(1,240000) i
            CROSS JOIN LATERAL (SELECT sha256(int4send(i+60000*daynum)) AS identity) v""")
        cost(table, start)
        query(f"VACUUM ANALYZE {table}")
        report(table)
        for days in (1, 7, 30):
            sql = f"""SELECT kind,count(distinct author) FROM {table}
                      WHERE day >= date '2026-01-31'-{days} AND day < date '2026-01-31'
                      GROUP BY kind ORDER BY kind"""
            check = [(i, (240000+60000*(days-1))//16) for i in range(16)]
            start = time.perf_counter()
            assert query(sql) == check
            print("calendar", table, days, round(time.perf_counter()-start, 3))
        sql = f"""SELECT kind,count(*) FILTER (WHERE last_day >= date '2026-01-30'),
            count(*) FILTER (WHERE last_day >= date '2026-01-24'),count(*)
            FROM (SELECT kind,author,max(day) last_day FROM {table}
            WHERE day >= date '2026-01-01' AND day < date '2026-01-31'
            GROUP BY kind,author) a GROUP BY kind ORDER BY kind"""
        for run in range(2):
            start = time.perf_counter()
            assert query(sql) == [(i,15000,37500,123750) for i in range(16)]
            print("all-windows", table, run, round(time.perf_counter()-start, 3))
        plan = scalar("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+sql)[0]["Plan"]
        print("all-blocks", table, [plan[k] for k in ("Shared Read Blocks","Temp Read Blocks",
                                                       "Temp Written Blocks")])

    # Same accepted observations, two independently timed effects, day owns expiry.
    for table, definition, source in [
            ("two_effects", "id text, owner text, applied timestamptz, day date, primary key(id,owner)",
             "encode(sha256(int4send(i)),'hex'),owner,now(),d FROM input CROSS JOIN "
             "(VALUES ('kind_activity'),('event_attribute_daily')) t(owner)"),
            ("one_id", "id bytea PRIMARY KEY, day date, kind_at timestamptz, attrs_at timestamptz",
             "sha256(int4send(i)),d,now(),now() FROM input")]:
        query(f"CREATE TABLE {table}({definition})")
        query(f"CREATE INDEX ON {table}(day,id)")
        start = mark()
        query(f"""WITH input AS (SELECT i, date '2026-01-01'+(i%35) d
                 FROM generate_series(1,350000) i) INSERT INTO {table} SELECT {source}""")
        cost(table, start)
        report(table)
        start = mark()
        query(f"DELETE FROM {table} WHERE day=date '2026-01-01'")
        cost(table+" expire", start)
        query(f"VACUUM ANALYZE {table}")
        report(table)


def graph():
    query("CREATE TABLE signed(id text primary key)")
    query("""CREATE TABLE proof(source bytea primary key, id text UNIQUE NOT NULL
          REFERENCES signed(id) ON DELETE CASCADE, CHECK (source=decode(id,'hex')))""")
    query("""INSERT INTO signed SELECT encode(sha256(int4send(a)),'hex')
          FROM generate_series(1,110000) a""")
    query("INSERT INTO proof SELECT decode(id,'hex'),id FROM signed")
    query("""CREATE UNLOGGED TABLE seed AS
          SELECT encode(sha256(int4send(CASE WHEN slot=1 THEN -1 ELSE -(a+slot) END)),'hex') t,
          encode(sha256(int4send(a+200000)),'hex') f, encode(sha256(int4send(a)),'hex') s,
          CASE WHEN a<=50000 THEN 100000 ELSE a END::bigint stamp
          FROM generate_series(1,100000) a
          CROSS JOIN LATERAL generate_series(1,CASE WHEN a<=2000 THEN 128 ELSE 2 END) slot""")
    for table, field, parent in [("wide","text","signed(id)"),("direct","bytea","proof(source)")]:
        query(f"""CREATE TABLE {table}(t {field},f {field},s {field} NOT NULL REFERENCES {parent}
              ON DELETE CASCADE, stamp bigint NOT NULL, v int NOT NULL,
              updated timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(t,f))""")
        for cols in ["t,stamp desc,s desc,f","f,t","s"] + (["f"] if table=="wide" else []):
            query(f"CREATE INDEX ON {table}({cols})")
        inputs = "t,f,s" if table=="wide" else "decode(t,'hex'),decode(f,'hex'),decode(s,'hex')"
        start = mark()
        query(f"INSERT INTO {table}(t,f,s,stamp,v) SELECT {inputs},stamp,1 FROM seed")
        cost(table, start)
        report(table)
    pivot = query("SELECT t,stamp,s,f FROM wide WHERE t=encode(sha256(int4send(-1)),'hex') "
                  "ORDER BY stamp DESC,s DESC,f OFFSET 35000 LIMIT 1")[0]

    def page(table, client=cursor):
        def arg(k):
            return bytes.fromhex(k) if table=="direct" else k
        fields = "f,s" if table=="wide" else "encode(f,'hex'),encode(s,'hex')"
        return query(f"""SELECT {fields},stamp FROM {table} WHERE t=%s
               AND (stamp,s)<= (%s,%s) AND ((stamp,s)<(%s,%s) OR f>%s)
               ORDER BY stamp DESC,s DESC,f LIMIT 51""",
                     (arg(pivot[0]),pivot[1],arg(pivot[2]),pivot[1],arg(pivot[2]),arg(pivot[3])),client)

    def readers(table):
        other = connection()
        client = other.cursor()
        client.execute("SET search_path=feasibility,public")
        values = []
        for _ in range(1500):
            start = time.perf_counter()
            assert len(page(table, client)) == 51
            values.append(1000*(time.perf_counter()-start))
        other.close()
        return values

    for table in ("wide","direct"):
        def arg(n):
            digest = hashlib.sha256(n.to_bytes(4,"big")).digest()
            return digest if table=="direct" else digest.hex()
        query(f"VACUUM ANALYZE {table}")
        start = mark()
        with ThreadPoolExecutor(2) as pool:
            reads = [pool.submit(readers,table) for _ in range(2)]
            durations = []
            for cycle in range(4):
                for a in range(1,401):
                    before = time.perf_counter()
                    query(f"""WITH old AS (DELETE FROM {table} WHERE f=%s RETURNING t,f)
                           INSERT INTO {table}(t,f,s,stamp,v)
                           SELECT t,f,%s,%s,1 FROM old""",
                          (arg(200000+a),arg(100001+cycle*400+a),110000+cycle))
                    assert cursor.rowcount == 128
                    durations.append((time.perf_counter()-before)*1000)
                query(f"VACUUM ANALYZE {table}")
            times(table+" readers",reads[0].result()+reads[1].result())
            times(table+" replace", durations)
        cost(table+" churn",start)
        report(table)
        cold = []
        for _ in range(6):
            evict()
            begin = time.perf_counter()
            assert len(page(table)) == 51
            cold.append((time.perf_counter()-begin)*1000)
        times(table+" evicted",cold)
    report("proof")
    assert page("wide") == page("direct")
    assert scalar("""SELECT count(*) FROM wide w JOIN direct d
        ON decode(w.t,'hex')=d.t AND decode(w.f,'hex')=d.f
        AND decode(w.s,'hex')=d.s AND w.stamp=d.stamp""") == 452000
    query("BEGIN")
    query("DELETE FROM signed WHERE id=encode(sha256(int4send(10000)),'hex')")
    for table in ("wide","direct"):
        assert scalar(f"SELECT count(*) FROM {table}") == 451998
    query("ROLLBACK")
    assert scalar("SELECT count(*) FROM direct") == 452000
    print("graph relation, tied page and cascade rollback parity")

def signed_event(i):
    signing = PrivateKey(hashlib.sha256(str(i%250).encode()).digest())
    author = signing.public_key_xonly.format().hex()
    kind = (1,1,1,0,10002,3,7)[i%7]
    parent = key(i//10)
    tags = [["e",parent,"","root"],["e",parent,"","root"],["t","É"],["",""]]
    if kind == 3:
        tags = [["p",key(n+i)] for n in range(160 if i%5==0 else 8)]
    content = "café 🌍 "+key(i)*(1+i%9) if kind in (0,1) else ""
    payload = [0,author,1700000000+i,kind,tags,content]
    digest = hashlib.sha256(json.dumps(payload,separators=(",",":"),ensure_ascii=False).encode()).digest()
    signature = signing.sign_schnorr(digest,aux_randomness=None)
    raw = dict(id=digest.hex(),pubkey=author,created_at=payload[2],kind=kind,tags=tags,
               content=content,sig=signature.hex(),extension={"n":i,"v":[None,True]})
    return (raw["id"],author,payload[2],kind,signature.hex(),content,json.dumps(raw,ensure_ascii=False))


def payload():
    data = [signed_event(i) for i in range(24000)]
    for table in ("full_event","raw_event"):
        query(f"""CREATE TABLE {table}(id text PRIMARY KEY, author text, stamp bigint, kind int,
              sig text, content text, raw jsonb COMPRESSION lz4,
              seen timestamptz DEFAULT now(), inserted timestamptz DEFAULT now(), compact bool DEFAULT false)""")
        for cols in ["author,stamp DESC","kind,stamp DESC,id DESC","author,kind,stamp DESC",
                     "author,kind,stamp DESC,id DESC","kind,seen,id"]:
            query(f"CREATE INDEX ON {table}({cols})")
        def inputs(batch):
            if table=="full_event":
                return batch
            # Only exact matches can use NULL as the read-through sentinel.
            return [r[:4]+(None,None,r[6]) for r in batch]
        insert = f"INSERT INTO {table}(id,author,stamp,kind,sig,content,raw) VALUES %s"
        start = mark()
        execute_values(cursor,insert,inputs(data[:20000]),page_size=250)
        cost(table+" bulk",start)
        start = mark()
        writes = []
        for cycle in range(4):
            leaving = [r[0] for r in data[cycle*1000:cycle*1000+1000]]
            query(f"DELETE FROM {table} WHERE id=ANY(%s)",(leaving,))
            for i in range(20000+cycle*1000,21000+cycle*1000):
                begin = time.perf_counter()
                execute_values(cursor, insert,inputs([data[i]]))
                writes.append(1000*(time.perf_counter()-begin))
            query(f"VACUUM ANALYZE {table}")
        times(table+" ingest",writes)
        cost(table+" refill",start)
        report(table)
        query(f"""CREATE VIEW read_{table} AS SELECT id,author,stamp,kind,raw,
           coalesce(sig,raw->>'sig') sig,coalesce(content,raw->>'content') content FROM {table}""")
    for table in ("full_event","raw_event"):
        rows = query(f"SELECT id,raw,sig,content FROM read_{table} ORDER BY stamp")
        for row,source in zip(rows,data[4000:],strict=True):
            ident,raw,sig,content = row
            assert raw == json.loads(source[6]) and row[2:] == source[4:6] and ident == source[0]
            encoded = json.dumps([0,raw["pubkey"],raw["created_at"],raw["kind"],raw["tags"],content],
                                 separators=(",",":"),ensure_ascii=False).encode()
            assert hashlib.sha256(encoded).hexdigest() == ident
            assert PublicKeyXOnly(bytes.fromhex(raw["pubkey"])).verify(bytes.fromhex(sig),bytes.fromhex(ident))

    def reads(table):
        other = connection()
        client = other.cursor()
        client.execute("SET search_path=feasibility,public")
        values = {}
        for i in range(220):
            offset = 4000+(i*83)%19000
            ids = [r[0] for r in data[offset:offset+32]]
            cases = [
                ("id","raw::text WHERE id=%s",ids[0]),
                ("batch","raw::text WHERE id=ANY(%s)",ids),
                ("thread","raw::text WHERE id=ANY(%s) ORDER BY stamp,id",ids[:12]),
                ("author","raw::text WHERE author=%s ORDER BY stamp DESC LIMIT 20",data[offset][1]),
                ("moderation","id,content WHERE id=ANY(%s)",ids),
                ("replay","id,content,sig,raw::text WHERE id=ANY(%s) ORDER BY stamp",ids)]
            for name,fields,arg in cases:
                sql = fields.replace(" WHERE",f" FROM read_{table} WHERE")
                before = time.perf_counter()
                assert query("SELECT "+sql,(arg,),client)
                values.setdefault(name,[]).append((time.perf_counter()-before)*1000)
        other.close()
        return values

    for table in ("full_event","raw_event"):
        with ThreadPoolExecutor(3) as pool:
            jobs = [pool.submit(reads,table) for _ in range(3)]
            results = [job.result() for job in jobs]
            for label in results[0]:
                times(table+" "+label,[v for group in results for v in group[label]])
    print("all signed JSON, extensions, content and signature checks passed")


print(scalar("SELECT version()"))
payload()
graph()
calendar()
print("completed")
