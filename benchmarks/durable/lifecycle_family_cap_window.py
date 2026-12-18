"""Apply or revert the specifically approved 18 December two-family lease."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import time

GB = 1_000_000_000
UNIT = 'nostrmash-v2-admission.service'
TIMER = 'nostrmash-v2-family-cap-revert.timer'
REVERT = 'nostrmash-v2-family-cap-revert.service'
ALERT = 'nostrmash-v2-transition-alert.service'
APPROVED = {'expanded_tags': 1_150_000_000, 'feed_and_discovery': 2_200_000_000}
ORIGINAL = {'expanded_tags': 1_000_000_000, 'feed_and_discovery': 1_250_000_000}


def system(*args):
    return subprocess.check_output(('systemctl', *args), text=True, timeout=30).strip()


def now():
    return datetime.now(timezone.utc)


def write(path, data, mode=0o600):
    fd, pending = tempfile.mkstemp(prefix=f'.{path.name}.', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            os.fchmod(stream.fileno(), mode)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(pending, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(pending).unlink(missing_ok=True)


def encoded(data):
    return (json.dumps(data, sort_keys=True, indent=2) + '\n').encode()


def current_invocation():
    pid = int(system('show', UNIT, '-p', 'MainPID', '--value'))
    if pid <= 1:
        raise ValueError('single live observer is required')
    args = Path(f'/proc/{pid}/cmdline').read_bytes().decode().rstrip('\0').split('\0')
    script_index = next(i for i, value in enumerate(args) if value.endswith('/observe-continuous-ingest.py'))
    script, baseline, output = args[script_index:script_index+3]
    return dict(script=script, baseline=baseline, output=output,
                queue=args[args.index('--queue-policy')+1], live=args[args.index('--transition')+1],
                gid=int(args[args.index('--reader-gid')+1]))


def policy_rows(cfg, old, updated):
    observer = runpy.run_path(cfg['script'])
    baseline = observer['load_budget'](Path(cfg['baseline']), Path(cfg['queue']))
    old_effective = observer['apply_transition'](baseline, json.loads(old))
    next_effective = observer['apply_transition'](baseline, json.loads(updated))
    if (observer['RESERVE'], observer['DURABLE_CEILING'], old_effective['transition_durable_ceiling_bytes'],
        old_effective['meili_growth_ceiling_bytes'], observer['durable_commitment'](old_effective)) != (
            100*GB, 330*GB, 55*GB, 3*GB, 1_680_000_000):
        raise ValueError('fixed pressure or commitment baseline changed')
    return observer, old_effective, next_effective


def assert_lease(cfg):
    lease = json.loads(Path(cfg['output']).read_bytes())
    age = (now()-datetime.fromisoformat(lease['observed_at'])).total_seconds()
    if not (lease['allow'] is True and 0 <= age < 15):
        raise ValueError('fresh allowing admission lease required')


def validate_shadow(cfg, observer, old_effective, next_effective):
    previous = None
    old_queue = observer['WorkloadQueues'](old_effective['queue_budgets'])
    new_queue = observer['WorkloadQueues'](next_effective['queue_budgets'])
    recovery = observer['AdmissionRecovery']()
    for number in range(4):
        sample = observer['capture'](old_effective, Path(cfg['output']).parent)
        old_holds, _ = observer['evaluate'](old_effective, sample, previous)
        new_holds, warnings = observer['evaluate'](next_effective, sample, previous)
        if 'resource-identity' in old_holds or 'resource-identity' in new_holds:
            raise ValueError('shadow resource identity changed')
        old_holds += old_queue.observe(sample)[0]
        pressure, low = new_queue.observe(sample)
        new_holds += pressure
        if old_holds != new_holds:
            raise ValueError('shadow policies disagree on holds')
        previous = sample
        permitted = recovery.observe(new_holds, low)
        if number < 3:
            time.sleep(4)
    report = observer['resource_report'](next_effective, sample)
    aggregate = report['postgres_bytes']+report['meili_bytes']+1_680_000_000+40_740_000_000
    engine = report['meili_bytes']+30_000_000
    print('NM_CAP_SHADOW', permitted, new_holds, warnings, 55*GB-aggregate,
          report['free_bytes'], flush=True)
    if not permitted or aggregate >= 55*GB or engine >= old_effective['meili_baseline_bytes']+3*GB or report['free_bytes'] <= 212_420_000_000:
        raise ValueError('shadow lease or fixed funding gates did not pass')


def switch(cfg, effective, observer, live_bytes, *, reversing=False):
    live, output = Path(cfg['live']), Path(cfg['output'])
    before = live.read_bytes()
    system('stop', UNIT)
    try:
        observer['PUBLISH'](output, cfg['gid'], dict(epoch=effective['epoch'], mount_id=effective['mount_id'],
            postgres_system_id=effective['postgres_system_id'], observed_at=now().isoformat(), allow=False))
        print('NM_CAP_HOLD', json.loads(output.read_bytes())['allow'], flush=True)
        write(live, live_bytes)
        system('start', UNIT)
        system('is-active', UNIT)
    except BaseException:
        write(live, live_bytes if reversing else before)
        system('start', UNIT)
        raise


def install_timer(state, deadline):
    units = Path('/etc/systemd/system')
    calendar = deadline.strftime('%Y-%m-%d %H:%M:%S UTC')
    service = f'''[Unit]
Description=Revert the approved NostrMash seven-day family caps
[Service]
Type=oneshot
ExecStart=/usr/bin/python3 {Path(__file__).resolve()} expire {state}
'''
    schedule = f'''[Unit]
Description=Expire the approved NostrMash family caps
[Timer]
OnCalendar={calendar}
AccuracySec=1s
Persistent=true
[Install]
WantedBy=timers.target
'''
    for name, value in ((REVERT, service), (TIMER, schedule)):
        path = units / name
        if not path.exists():
            write(path, value.encode(), 0o644)
        elif path.read_text() != value:
            raise ValueError(f'different expiry unit already exists: {name}')
    system('daemon-reload')
    system('enable', '--now', TIMER)
    system('is-active', TIMER)
    system('is-enabled', TIMER)
    print('NM_CAP_EXPIRY', deadline.isoformat(), system('show', TIMER, '-p', 'NextElapseUSecRealtime', '--value'), flush=True)


def apply(state):
    cfg = current_invocation()
    assert_lease(cfg)
    live = Path(cfg['live'])
    old = live.read_bytes()
    new = json.loads(old)
    if {name: new['families'][name] for name in APPROVED} != ORIGINAL:
        raise ValueError('source caps changed')
    new['families'].update(APPROVED)
    new['decision'] += ' | 18 December owner approval, independently expiring seven-day family caps.'
    updated = encoded(new)
    observer, baseline, effective = policy_rows(cfg, old, updated)
    validate_shadow(cfg, observer, baseline, effective)
    assert_lease(cfg)
    record = state/'operation.json'
    if record.exists():
        operation = json.loads(record.read_bytes())
        if (operation['config'], (state/'prior.json').read_bytes(), (state/'approved.json').read_bytes()) != (cfg, old, updated):
            raise ValueError('staged cap operation no longer matches the original authority')
        deadline = datetime.fromisoformat(operation['expiry'])
        if deadline <= now():
            raise ValueError('cap operation deadline has passed')
    else:
        deadline = now().replace(microsecond=0)+timedelta(days=7)
        write(state/'prior.json', old)
        write(state/'approved.json', updated)
        write(record, encoded(dict(config=cfg, expiry=deadline.isoformat())))
    install_timer(state, deadline)
    assert_lease(cfg)
    if live.read_bytes() != old:
        raise ValueError('source policy changed during staging')
    switch(cfg, effective, observer, updated)
    print('NM_CAP_ACTIVE_FILE', APPROVED, flush=True)
    system('--no-block', 'start', ALERT)


def restore(state, scheduled):
    operation = json.loads((state/'operation.json').read_bytes())
    if scheduled and now() < datetime.fromisoformat(operation['expiry']):
        raise ValueError('cannot run scheduled rollback before its expiry')
    cfg = operation['config']
    old, updated = (state/'prior.json').read_bytes(), (state/'approved.json').read_bytes()
    live = Path(cfg['live']).read_bytes()
    if live == old:
        print('NM_CAP_ALREADY_ORIGINAL', flush=True)
        return
    if live != updated:
        raise ValueError('active policy differs from the exact approved transition')
    observer, baseline, _ = policy_rows(cfg, old, updated)
    switch(cfg, baseline, observer, old, reversing=True)
    print('NM_CAP_REVERTED', ORIGINAL, flush=True)
    system('--no-block', 'start', ALERT)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('apply', 'expire', 'restore'))
    parser.add_argument('state', type=Path)
    args = parser.parse_args()
    state_stat = args.state.stat()
    if os.getuid() != 0 or state_stat.st_uid != 0 or state_stat.st_mode & 0o077:
        raise ValueError('root-owned private operation directory is required')
    with (args.state/'operation.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.action == 'apply':
            apply(args.state)
        else:
            restore(args.state, args.action == 'expire')


if __name__ == '__main__':
    try:
        main()
    except (OSError, KeyError, TypeError, ValueError, StopIteration, subprocess.SubprocessError) as error:
        print(f'NM_CAP_BLOCKED {type(error).__name__}: {error}', file=sys.stderr)
        sys.exit(1)
