"""Print a read-only PostgreSQL simulation of the deployed qualification gate."""
from pathlib import Path

fence = Path(__file__).with_name("sgi-qualification-fence.sql").read_text().strip()
# Inline the exact schema-173 reader over the CTEs below. A function call
# would read the real tables instead of the simulated publication.
migration = Path(__file__).resolve().parents[2] / "migrations/000173_qualified_audience_publication.sql"
reader = migration.read_text().split("CREATE FUNCTION read_qualified_follower_count(", 1)[1]
reader = reader.split("LANGUAGE sql STABLE AS $$", 1)[1].split(";", 1)[0]
reader = reader.replace("p_pubkey", "NULL::text").replace("p_observed_verified", "true")
call = "read_qualified_follower_count(NULL::text,true)"
assert fence.count(call) == 1
fence = fence.replace(call, "reader_probe")
print(r"""\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '2s';
WITH cases(id,phase,invalidated,shadow,locked,seal,active,valid_policy,exp,moderated,expected) as (
values
 (1,'disabled',true,false,false,false,true,true,110,true,true),
 (2,'disabled',false,false,false,false,true,true,110,true,false),
 (3,'building',false,true,true,false,true,true,120,true,true),
 (4,'preparing',false,true,false,false,true,true,120,true,false),
 (5,'building',false,true,true,false,true,true,3600,true,false),
 (6,'ready',false,true,false,true,true,true,120,true,false),
 (7,'ready',false,false,false,true,true,true,3200,true,true),
 (8,'ready',false,false,false,false,true,true,3200,true,false),
 (9,'ready',false,false,false,true,false,true,3200,true,false),
 (10,'ready',false,false,false,true,true,false,3200,true,false),
 (11,'ready',false,false,false,true,true,true,0,true,false),
 (12,'draining',false,false,false,true,true,true,2400,true,true),
 (13,'draining',false,false,false,true,true,true,2400,false,false),
 (14,'ready',true,false,false,true,true,true,120,true,false),
 (15,'ready',false,false,false,true,true,true,9000,true,false),
 (16,'building',false,false,true,false,true,true,1200,true,true),
 -- Public-only recovery. All of these have the exact two-hour scope.
 (17,'preparing',false,false,false,false,true,true,6000,true,true),
 (18,'building',false,false,false,false,true,true,6000,true,true),
 (19,'ready',false,false,false,true,true,true,-1,true,true),
 (20,'ready',false,false,false,true,true,true,6000,false,true),
 (21,'draining',false,false,false,true,true,true,6000,false,true),
 (22,'building',false,true,false,false,true,true,6000,true,false),
 (23,'building',false,false,false,false,true,false,6000,true,false),
 (24,'building',false,false,false,false,false,true,6000,true,false),
 (25,'building',true,false,false,false,true,true,6000,true,false),
 (26,'ready',false,false,false,false,true,true,-1,true,false),
 (27,'ready',false,false,false,true,true,false,-1,true,false),
 -- Fault injection in the reader result or the repair budget.
 (28,'preparing',false,false,false,false,true,true,6000,true,false),
 (29,'building',false,false,false,false,true,true,6000,true,false),
 (30,'ready',false,false,false,true,true,true,-1,true,false),
 (31,'ready',false,false,false,true,true,true,6000,false,false),
 (32,'building',false,false,false,false,true,true,6000,true,false)
), checked AS (select id,expected,t.* from cases z CROSS JOIN LATERAL (
WITH lifecycle_policy_state AS (
    SELECT true singleton,case when z.active then 1 else 2 end active_generation,
    '97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62' active_digest),
trust_seeds AS (SELECT repeat('a',64) pubkey,true is_active),
qualified_audience_moderation AS (SELECT true singleton,1 revision),
qualified_audience_count_seal AS (SELECT 1 generation WHERE z.seal),
qualified_audience_dirty_targets AS (
    SELECT n::text pubkey FROM generate_series(1,case when z.id=32 then 16385 else 0 end) n),
qualified_audience_counts AS (SELECT '' pubkey,1 follower_count WHERE false),
pg_locks AS (select 42 pid,'advisory' locktype,15704 classid,1 objid,2 objsubid,'ExclusiveLock' mode,true granted,1 database WHERE z.locked),
pg_stat_activity AS (select 42 pid,1 datid,current_database() datname,'nostrmash_runtime' usename,'nostrmash-qualification-shadow' application_name,now() backend_start),
qualified_audience_publication AS (
    SELECT true singleton,z.phase,z.invalidated,1 generation,
    now()+make_interval(secs=>case when z.id>=17 then z.exp-7200 else -600 end) snapshot_at,
    case when z.phase<>'preparing' then now()-interval '4 minutes' end electorate_at,
    case when z.phase='ready' then now() end published_at,
    now()+make_interval(secs=>z.exp) expires_at,
    case when z.phase='preparing' then NULL when z.moderated then 1 else 0 end moderation_revision,
    case when z.shadow then 'local-qualified-genuine-v1' when z.valid_policy then
    'local-qualified-genuine-v1/1/'||active_digest||'/'||encode(sha256(convert_to(repeat('a',64),'UTF8')),'hex') else 'old' end policy from lifecycle_policy_state),
actual_reader(status,follower_count,generation,electorate_at,published_at,expires_at,policy,moderation_revision) AS (
""" + reader + r"""
),
reader_probe AS (
    SELECT case when z.id=28 then 'ready' else status end status,
           case when z.id=29 then 0 else follower_count end follower_count,
           case when z.id=30 then 2 else generation end generation,
           case when z.id=31 then 'other' else policy end policy, expires_at
    FROM actual_reader)
select """ + fence + r""" actual) t)
select count(*) cases, 1 / (count(*)=32 and bool_and(actual is not distinct from expected))::int as all_passed from checked;
COMMIT;
""")
