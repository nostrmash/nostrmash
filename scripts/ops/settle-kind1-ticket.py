#!/usr/bin/env python3
"""Run or reconcile exactly one separately authorized expiry ticket. Never issues one."""
import argparse
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import runpy
import subprocess
import time
import hashlib
import stat
import math
import uuid

host = runpy.run_path(str(Path(__file__).with_name('run-crawl-host.py')))
require = host["require"]
UTC = dt.timezone.utc
READ = """
BEGIN READ ONLY;
SET LOCAL statement_timeout='2s';
SET LOCAL lock_timeout='125ms';
SET LOCAL timezone='UTC';
SELECT jsonb_build_object('settled',t.consumed_at IS NOT NULL,'deleted',t.deleted,
 'failed',t.failure_state IS NOT NULL,'wal',t.final_wal_bytes,'frontier',s.canonical_closed_before,
 'backup',t.signed_backup_sha256,'payloads',t.payload_sha256_by_id,'receipts',t.evidence_receipts,
 'as_of',t.as_of,'expected',t.expected_frontier,'fresh',t.expires_at>clock_timestamp()+interval '10s'
 AND t.expires_at<=clock_timestamp()+interval '5min' AND t.as_of<=clock_timestamp()
 AND t.as_of>clock_timestamp()-interval '5min',
 'policy',s.active_generation=t.generation AND s.active_digest=t.digest AND historical_owns_totals(),
 'system',(SELECT system_identifier::text FROM pg_control_system()),
 'exact',encode(sha256(convert_to(f.prosrc,'UTF8')),'hex')='31776eeda30b9ccb7995634ce9573a8fff2ad130c922f9da109ea765d9172476')
FROM lifecycle_expiry.kind1_tickets t CROSS JOIN public.lifecycle_policy_state s CROSS JOIN pg_proc f
WHERE t.id=:'ticket'::uuid AND t.generation=1 AND t.digest=:'digest'
 AND t.max_payload_bytes=1048576 AND t.max_wal_bytes=536870912 AND s.singleton
 AND f.oid='lifecycle_expiry.expire_kind1_page(uuid)'::regprocedure;
ROLLBACK;
"""
APPLY = r"""
SET statement_timeout='6s';
SET lock_timeout='125ms';
SET timezone='UTC';
SELECT current_user='nostrmash_lifecycle_expirer' AND session_user=current_user
 AND current_setting('temp_file_limit')='0'
 AND NOT has_table_privilege(current_user,'public.events','INSERT,UPDATE,DELETE,TRUNCATE')
 AND NOT has_table_privilege(current_user,'lifecycle_expiry.kind1_tickets','INSERT,UPDATE,DELETE')
 AS restricted \gset
\if :restricted
 SELECT json_build_object('refused',refusal IS NOT NULL) FROM lifecycle_expiry.apply_kind1_ticket(:'ticket'::uuid);
\else
 \quit
\endif
"""


def query(service, ticket, statement):
    # Credentials for the receipt reader and the actor are separate libpq services.
    env = {k: os.environ[k] for k in ('PATH', 'HOME', 'PGSERVICEFILE', 'PGPASSFILE') if k in os.environ}
    result = subprocess.run(['psql', '-XAtqw', '-v', 'ON_ERROR_STOP=1', '-v', 'ticket='+ticket,
                             '-v', 'digest='+host['DIGEST'], 'service='+service], env=env,
                            input=statement, text=True, capture_output=True, timeout=9, check=True)
    return json.loads(result.stdout)


def once(directory, ticket, cfg, proof, page, observe, execute, admission):
    marker = directory / (ticket+'.attempt')
    result = directory / (ticket+'.receipt')
    row = observe()
    require(row['system'] == str(cfg['postgres_system_id']) and row['backup'] == proof['signed_backup_sha256']
            and row['payloads'] == page['payload_sha256_by_id'] and sorted(row['receipts']) == sorted(page['evidence_receipts'])
            and row['expected'] == page['expected_frontier'] and
            dt.datetime.fromisoformat(row['as_of']) == dt.datetime.fromisoformat(page['as_of'].replace('Z', '+00:00')))
    if marker.exists():
        require(json.loads(marker.read_bytes()) == proof)
    if not row['settled']:
        # A SIGKILL or disconnected COMMIT is never authority for a second dispatch.
        require(not marker.exists() and not result.exists() and row['policy'] and row['exact']
                and row['fresh'] and row['frontier'] == row['expected'] and admission())
        require(observe() == row)
        host['save'](marker, proof)
        execute()
        row = observe()
    require(row['settled'] and row['backup'] == proof['signed_backup_sha256'] and
            row['system'] == str(cfg['postgres_system_id']))
    receipt = {k: row[k] for k in ('deleted','failed','wal','frontier','backup')}
    if not result.exists():
        host['save'](result, receipt)
    else:
        require(json.loads(result.read_bytes()) == receipt)
    expected = max(page['expected_frontier'], math.ceil(dt.datetime.fromisoformat(page['cutoff'].replace('Z','+00:00')).timestamp()))
    require(not row['failed'] and row['deleted'] == proof['notes'] and row['frontier'] == expected
            and 0 <= row['wal'] <= 536870912)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory',type=Path)
    parser.add_argument('ticket',type=uuid.UUID)
    parser.add_argument('configuration',type=Path)
    parser.add_argument('verifier',type=Path)
    parser.add_argument('--execute',action='store_true',help='spend an existing independently approved ticket once')
    args=parser.parse_args()
    directory=args.directory
    ticket=str(args.ticket)
    os.umask(0o077)
    metadata=directory.lstat()
    require(stat.S_ISDIR(metadata.st_mode) and metadata.st_uid==os.getuid() and metadata.st_mode & 0o077==0)
    cfg=json.loads(args.configuration.read_bytes())
    with (directory/'.expiry.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        manifest=directory/(ticket+'.page')
        archive=directory/(ticket+'.jsonl')
        proof=json.loads(subprocess.run([args.verifier,manifest,archive],check=True,capture_output=True,timeout=5).stdout)
        raw=manifest.read_bytes()
        require(hashlib.sha256(raw).hexdigest()==proof['manifest_sha256'])
        page=json.loads(raw)
        def observe():
            return query("nostrmash_ticket_review",ticket,READ)
        def execute():
            return query("nostrmash_expiry_actor",ticket,APPLY)
        def admission():
            if not args.execute:
                return False
            host['verify_release'](cfg)
            runner=host['Runner'](cfg,directory/'unused',{})
            observer=host['observer']
            observer['validate_pressure_checks'](cfg)
            require(len(cfg['checks'])>=9 and not Path(cfg['permit']).exists())
            for _ in range(19):
                start=time.monotonic()
                require(not observer['evaluate'](cfg['checks'],lambda q:observer['query_value'](cfg['prometheus'],q)))
                runner.checked=start
                if runner.pressure():
                    return not host['snapshot'](cfg,{})['active'] and not Path(cfg['permit']).exists()
                time.sleep(2)
            return False
        # The operator holds the host scheduler stopped. Its exclusive ledger lock
        # also fences any simultaneous systemd restart during the reviewed cut.
        with (args.configuration.parent/'crawl.lock').open('a') as control:
            fcntl.flock(control,fcntl.LOCK_EX|fcntl.LOCK_NB)
            state=json.loads((args.configuration.parent/'ledger.json').read_bytes())
            require(not state['pending'] and not state['halt'])
            print(json.dumps(once(directory,ticket,cfg,proof,page,observe,execute,admission)))


if __name__=='__main__':
    try:
        main()
    except (OSError,ValueError,TypeError,KeyError,subprocess.SubprocessError):
        raise SystemExit('Expiry held. Reconcile the original ticket and attempt record.') from None
