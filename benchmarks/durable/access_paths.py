"""Disposable PostgreSQL 18 rank access-path and calendar merge probe."""
import time

import psycopg2


database = psycopg2.connect(host="127.0.0.1", dbname="durable_synthetic",
                            user="postgres", password="disposable")
database.autocommit = True
cursor = database.cursor()


def query(sql):
    cursor.execute(sql)
    return cursor.fetchall() if cursor.description else []


def scalar(sql):
    return query(sql)[0][0]


def mark():
    query("CHECKPOINT")
    return time.perf_counter(), scalar("SELECT pg_current_wal_insert_lsn()")


def cost(label, start):
    wal = scalar(f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{start[1]}')")
    print(label, round(time.perf_counter()-start[0],3), "seconds", wal, "WAL")


query("SET jit=off")
query("SET work_mem='16MB'")
query("SET statement_timeout='120s'")
query("SET max_parallel_workers_per_gather=0")
query("CREATE SCHEMA bounded")
query("SET search_path=bounded")
query("""CREATE UNLOGGED TABLE seed AS
         SELECT encode(sha256(int4send(i)),'hex') id,
                encode(sha256(int4send(i%10000)),'hex') author,
                (i/1000)::bigint AS day, i%1000 AS slot,
                CASE WHEN i%5<>0 THEN (i%7)::text END lang,
                (i%29)::float8 score1,(i%31)::float8 score7,(i%37)::float8 score30
         FROM generate_series(0,364999) i""")

for table in ("unbounded","recent"):
    query(f"CREATE TABLE {table} AS TABLE seed")
    query(f"ALTER TABLE {table} ADD PRIMARY KEY(id)")
    query(f"CREATE INDEX ON {table}(author,lang,day DESC)")
    query(f"CREATE INDEX ON {table}(day DESC,id DESC)")
    query(f"CREATE INDEX ON {table}(lang,day DESC,id DESC)")
    start = mark()
    for window in (1,7,30):
        condition = "day>=304" if table=="recent" else "true"
        for scoped in (True,False):
            prefix = "lang," if scoped else ""
            where = condition + (" AND lang IS NOT NULL" if scoped else "")
            query(f"""CREATE INDEX rank_{table}_{window}_{int(scoped)} ON {table}
                ({prefix}score{window} DESC,day DESC,id) WHERE {where}""")
    cost(table+" rank build",start)
    start = mark()
    for cycle in range(4):
        query(f"""UPDATE {table} SET score1=score1+1,score7=score7+1,score30=score30+1
                  WHERE (day>=335 AND slot%8={cycle}) OR slot%127={cycle}""")
        query(f"VACUUM ANALYZE {table}")
    cost(table+" churn",start)
    print("aged",table,query(f"""SELECT pg_table_size('{table}'),pg_indexes_size('{table}'),
          sum(pg_relation_size(indexrelid)) FROM pg_stat_user_indexes
          WHERE relname='{table}' AND indexrelname LIKE 'rank_%'""")[0])

query("SET plan_cache_mode=force_generic_plan")
for window in (1,7,30):
    for scoped in (True,False):
        results = []
        for table in ("unbounded","recent"):
            extra = " AND day>=304" if table=="recent" else ""
            if scoped:
                extra += " AND lang='3'"
            query(f"""PREPARE page(bigint,int) AS SELECT id FROM {table}
                WHERE day >= $1 {extra} ORDER BY score{window} DESC,day DESC,id
                LIMIT 51 OFFSET $2""")
            sql = f"EXECUTE page({365-window},51)"
            results.append(query(sql))
            plan = scalar("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+sql)[0]
            print("page",window,scoped,table,len(results[-1]),plan["Execution Time"],
                  plan["Plan"]["Shared Hit Blocks"]+plan["Plan"]["Shared Read Blocks"])
            query("DEALLOCATE page")
        assert results[0] == results[1] and len(results[0]) == 51

# Suffix windows use one ordered stream per day, traversing the existing PK.
query("CREATE TABLE members(day date,kind int,author text,PRIMARY KEY(day,kind,author))")
query("""INSERT INTO members
         SELECT date '2026-01-01'+daynum, i%16,
                encode(sha256(int4send(i+60000*daynum)),'hex')
         FROM generate_series(0,29) daynum CROSS JOIN generate_series(1,240000) i""")
query("VACUUM ANALYZE members")
branches = [f"""(SELECT kind,author,day FROM members WHERE day=date '2026-01-01'+{day}
                 ORDER BY kind,author)""" for day in range(30)]
sql = f"""SELECT kind,count(*) FILTER (WHERE last_day >= date '2026-01-30'),
            count(*) FILTER (WHERE last_day >= date '2026-01-24'),count(*)
          FROM (SELECT kind,author,max(day) last_day
                FROM ({" UNION ALL ".join(branches)}) parts
                GROUP BY kind,author ORDER BY kind,author) a
          GROUP BY kind ORDER BY kind"""
for run in range(2):
    start = time.perf_counter()
    assert query(sql) == [(i,15000,37500,123750) for i in range(16)]
    print("calendar merge",run,round(time.perf_counter()-start,3))
plan = scalar("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+sql)[0]["Plan"]
print("calendar blocks", [plan[k] for k in ("Shared Read Blocks","Temp Read Blocks",
                                          "Temp Written Blocks")], "Merge Append" in str(plan))
print("completed")
