"""Bound the temporary footprint of the 7.2M-row calendar fixture."""
import time

import psycopg2

db = psycopg2.connect(host="127.0.0.1", dbname="durable_synthetic",
                      user="postgres", password="disposable")
db.autocommit = True
cur = db.cursor()
cur.execute("SET jit=off")
cur.execute("SET work_mem='16MB'")
cur.execute("SET max_parallel_workers_per_gather=0")
cur.execute("SET statement_timeout='100s'")
cur.execute("CREATE TABLE members(day date,kind int,author text,PRIMARY KEY(day,kind,author))")
cur.execute("""INSERT INTO members
         SELECT date '2026-01-01'+daynum, i%16,
                encode(sha256(int4send(i+60000*daynum)),'hex')
         FROM generate_series(0,29) daynum CROSS JOIN generate_series(1,240000) i""")
cur.execute("VACUUM ANALYZE members")
cur.execute("SET statement_timeout='2s'")
cur.execute("SET temp_file_limit='16MB'")
cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
# Equality on each calendar day and kind first, then a disjoint text range.
# Test data consists exclusively of lowercase hexadecimal keys.
sql = """
    SELECT count(*) FILTER (WHERE last_day >= date '2026-01-30'),
           count(*) FILTER (WHERE last_day >= date '2026-01-24'),count(*),sum(n)
    FROM (SELECT m.author,max(m.day) last_day,count(*) n
          FROM generate_series(0,29) d
          CROSS JOIN LATERAL (
              SELECT author,day FROM members
              WHERE day=date '2026-01-01'+d AND kind=%s AND author>=%s AND author<=%s
              OFFSET 0
          ) m GROUP BY m.author) grouped
"""
for repetition in range(2):
    begin = time.perf_counter()
    latencies = []
    for kind in range(16):
        total = [0]*4
        for bucket in "0123456789abcdef":
            parameters = (kind,bucket+"0"*63,bucket+"f"*63)
            start = time.perf_counter()
            cur.execute(sql,parameters)
            values = cur.fetchone()
            latencies.append(time.perf_counter()-start)
            total = [old+int(value) for old,value in zip(total,values)]
        assert total == [15000,37500,123750,450000]
    latencies.sort()
    print("bucket seconds",repetition,round(time.perf_counter()-begin,3),
          "p95/max ms",round(latencies[243]*1000,3),round(latencies[-1]*1000,3))
cur.execute("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+sql,parameters)
plan = cur.fetchone()[0][0]["Plan"]
print("bucket example",plan["Temp Written Blocks"],"Index Only Scan" in str(plan))
cur.execute("COMMIT")
