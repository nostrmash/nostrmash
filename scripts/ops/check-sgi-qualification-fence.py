"""Print a read-only PostgreSQL simulation of the deployed qualification gate."""
from pathlib import Path

fence = Path(__file__).with_name("sgi-qualification-fence.sql").read_text().strip()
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
 (16,'building',false,false,true,false,true,true,1200,true,true)
), checked AS (select id,expected,t.* from cases z CROSS JOIN LATERAL (
WITH lifecycle_policy_state AS (
    SELECT true singleton,case when z.active then 1 else 2 end active_generation,
    '97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62' active_digest),
trust_seeds AS (SELECT repeat('a',64) pubkey,true is_active),
qualified_audience_moderation AS (SELECT true singleton,1 revision),
qualified_audience_count_seal AS (SELECT 1 generation WHERE z.seal),
qualified_audience_dirty_targets AS (SELECT '' pubkey WHERE false),
pg_locks AS (select 42 pid,'advisory' locktype,15704 classid,1 objid,2 objsubid,'ExclusiveLock' mode,true granted,1 database WHERE z.locked),
pg_stat_activity AS (select 42 pid,1 datid,current_database() datname,'nostrmash_runtime' usename,'nostrmash-qualification-shadow' application_name,now() backend_start),
qualified_audience_publication AS (
    SELECT true singleton,z.phase,z.invalidated,1 generation,now()-interval '10 minutes' snapshot_at,
    now()-interval '4 minutes' electorate_at,case when z.phase='ready' then now() end published_at,
    now()+make_interval(secs=>z.exp) expires_at, case when z.moderated then 1 else 0 end moderation_revision,
    case when z.shadow then 'local-qualified-genuine-v1' when z.valid_policy then
    'local-qualified-genuine-v1/1/'||active_digest||'/'||encode(sha256(convert_to(repeat('a',64),'UTF8')),'hex') else 'old' end policy from lifecycle_policy_state)
select """ + fence + r""" actual) t)
select count(*) cases, 1 / (count(*)=16 and bool_and(actual is not distinct from expected))::int as all_passed from checked;
COMMIT;
""")
