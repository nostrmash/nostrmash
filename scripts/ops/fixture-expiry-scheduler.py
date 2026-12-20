"""Hosted disposable fixture adapter. Require local test URLs and a disposable scope."""
import json
import re
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit, unquote
import uuid

s = runpy.run_path(str(Path(__file__).with_name('settle-kind1-ticket.py')))
ticket = str(uuid.UUID(sys.argv[1]))
owner = os.environ['TEST_EXPIRY_ACTOR_DATABASE_URL']
actor = os.environ['TEST_EXPIRY_ACTOR_LOGIN_URL']
if any(urlsplit(url).hostname not in ('127.0.0.1','localhost') for url in (owner,actor)):
    raise SystemExit('Disposable localhost only')
os.umask(0o077)


def sql(url, query, **params):
    cmd = ['psql','-XAtqw','-v','VERBOSITY=verbose','-v','ON_ERROR_STOP=1','-v','ticket='+ticket,'-v','digest='+s['host']['DIGEST']]
    for name,value in params.items():
        cmd.extend(['-v',name+'='+value])
    parts = urlsplit(url)
    connection = dict(PATH=os.environ['PATH'],PGDATABASE=unquote(parts.path[1:]),
                      PGHOST=parts.hostname,PGPORT=str(parts.port or 5432),
                      PGUSER=unquote(parts.username),PGPASSWORD=unquote(parts.password or ''),PGSSLMODE='disable')
    proc = subprocess.run(cmd, env=connection, input=query,
                          capture_output=True,text=True,timeout=10)
    if proc.returncode:
        codes = re.findall(r'(?::|\s)\s*([0-9A-Z]{5}):',proc.stderr)
        hints = [k for k in ('connection limit','too many connections','password authentication failed',
                 'permission denied','already exists','not permitted','invalid command','syntax error',
                 'does not exist','ambiguous','must be','unsupported','not allowed','could not connect',
                 'superuser','reserved','expired','psql: error') if k in proc.stderr]
        raise RuntimeError(('Fixture statement refused',codes,hints))
    return proc.stdout


def observe():
    return json.loads(sql(owner,s['READ']))


with tempfile.TemporaryDirectory() as temp:
    directory = Path(temp)
    manifest = directory/'fixture.page'
    manifest.write_bytes(sys.stdin.buffer.read())
    page = json.loads(manifest.read_bytes())
    scope = sql(owner,"SELECT count(*) FROM historical_effect_scope WHERE epoch='expiry-fixture';")
    if scope.strip()!='1' or len(page['payload_sha256_by_id']) != 1:
        raise SystemExit('Missing fixture authority')
    source = next(iter(page['payload_sha256_by_id']))
    archive = directory/'fixture.jsonl'
    archive.write_text(sql(owner,"SELECT raw_json::text FROM events WHERE id=:'source';",source=source))
    verifier = os.environ['TEST_EXPIRY_VERIFIER']
    proof = json.loads(subprocess.check_output([verifier,manifest,archive]))
    sql(owner,"UPDATE lifecycle_expiry.kind1_tickets SET signed_backup_sha256=:'sha' WHERE id=:'ticket'::uuid AND consumed_at IS NULL;",sha=proof['signed_backup_sha256'])
    cfg = {'postgres_system_id': observe()['system']}

    def execute():
        result = json.loads(sql(actor,s['APPLY']))
        if result['refused']:
            raise RuntimeError('Fixture actor refused')
        raise ConnectionError('Lost response after commit')

    try:
        s['once'](directory,ticket,cfg,proof,page,observe,execute,lambda:True)
    except ConnectionError:
        pass
    else:
        raise RuntimeError('Expected interrupted settlement')
    receipt=s['once'](directory,ticket,cfg,proof,page,observe,execute,lambda:False)
    print(json.dumps(receipt))
