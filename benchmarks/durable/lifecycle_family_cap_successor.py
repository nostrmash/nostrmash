#!/usr/bin/env python3
"""Receipt-bound successor to the approved 18 December family window."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import time

from lifecycle_funding import ADVERSE_WEEK, FAMILIES, review_expiring_caps

START = datetime.fromisoformat('2026-12-25T10:02:50+00:00')
END = datetime.fromisoformat('2027-01-01T10:02:50+00:00')
REFRESH = datetime.fromisoformat('2026-12-24T22:12:00+00:00')
START_DEADLINE = START + timedelta(minutes=3)
CAPS = {'expanded_tags': 1_600_000_000, 'feed_and_discovery': 1_800_000_000,
        'graph_edges': 5_400_000_000, 'profiles': 1_700_000_000}
UNIT = 'nostrmash-v2-family-cap-successor'
OLD_UNIT = 'nostrmash-v2-family-cap-revert.service'
CONTROL = Path('/etc/systemd/system')
RECOVERY_WORK = (Path('/data/nostrmash-pg-recovery-20261219'),
                 Path('/data/nostrmash-search-recovery-20261218'))


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def clock():
    return datetime.now(timezone.utc)


def validate_review(review, proposed, read_at):
    at = datetime.fromisoformat(review['observed_at'])
    if not REFRESH-timedelta(minutes=6) <= at <= read_at <= REFRESH+timedelta(minutes=20):
        raise ValueError('the scheduled 24 December comparison is required')
    if tuple(review['matched_horizons_hours']) != (2, 6, 12) or set(review['families']) != FAMILIES:
        raise ValueError('the same-policy full 15-family comparison is required')
    if (review['retained_adverse_week_bytes'] != ADVERSE_WEEK or
            min(review['minimum_transition_margin_bytes'], review['transition_margin_bytes'],
                review['meili_margin_bytes']) <= 0):
        raise ValueError('ordinary funding has changed')
    gaps = [name for name, row in review['families'].items() if row['peak_stress_bytes'] > proposed[name]]
    if gaps:
        raise ValueError(f'forecasts exceed the approved caps for {", ".join(sorted(gaps))}')


def assert_recovery_idle():
    if any(path.exists() for path in RECOVERY_WORK):
        raise ValueError('reconcile separately funded recovery work before applying the successor')


@contextmanager
def locked(state):
    if state.is_symlink() or state.stat().st_uid != 0 or state.stat().st_mode & 0o077:
        raise ValueError('root-owned private operation directory is required')
    with (state/'operation.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def units(state):
    command = f'/usr/bin/python3 -B {Path(__file__).resolve()}'
    for action, at in (('refresh', REFRESH), ('activate', START), ('expire', END)):
        names = UNIT+'-'+action
        after = f'After={OLD_UNIT}\n' if action == 'activate' else ''
        retry = 'Restart=on-failure\nRestartSec=10s\n' if action == 'expire' else ''
        yield names+'.service', (
            f'[Unit]\nDescription=NostrMash temporary cap successor {action}\n{after}'
            '[Service]\nType=oneshot\n'
            f'ExecStart={command} {action} {state}\nTimeoutStartSec=220\n{retry}')
        yield names+'.timer', (
            '[Unit]\nDescription=Scheduled NostrMash cap operation\n[Timer]\n'
            f'OnCalendar={at:%Y-%m-%d %H:%M:%S UTC}\nAccuracySec=1s\nPersistent=true\n'
            '[Install]\nWantedBy=timers.target\n')


def stage(state, prior):
    if not clock() < REFRESH or state.joinpath('receipt.json').exists():
        raise ValueError('staging is permitted once, before the refresh')
    script = prior/'cap-window.py'
    wrapper = runpy.run_path(str(script))
    with locked(prior):
        baseline = (prior/'prior.json').read_bytes()
        predecessor = (prior/'approved.json').read_bytes()
        operation = json.loads((prior/'operation.json').read_bytes())
        cfg = wrapper['current_invocation']()
        if (operation['config'] != cfg or datetime.fromisoformat(operation['expiry']) != START or
                Path(cfg['live']).read_bytes() != predecessor):
            raise ValueError('the predecessor timing or applied policy changed')
        new = json.loads(baseline)
        new['families'].update(CAPS)
        new['decision'] += ' | Owner-approved 25 December successor, automatically expires 1 January.'
        proposed = wrapper['encoded'](new)
        observer, current, effective = wrapper['policy_rows'](cfg, predecessor, proposed)
        if set(new['families']) != FAMILIES or observer['durable_commitment'](effective) != observer['durable_commitment'](current):
            raise ValueError('unexpected family or commitment changes')
        for name, raw in (('prior.json', baseline), ('predecessor.json', predecessor), ('approved.json', proposed)):
            wrapper['write'](state/name, raw)
        wrapper['write'](state/'operation.json', wrapper['encoded'](dict(config=cfg, expiry=END.isoformat())))
        wrapper['write'](state/'receipt.json', wrapper['encoded'](dict(
            legacy_script=str(script), legacy_hash=digest(script.read_bytes()),
            predecessor=digest(predecessor), prior=digest(baseline), approved=digest(proposed))))
    for name, content in units(state):
        destination = CONTROL/name
        if destination.exists() and destination.read_text() != content:
            raise ValueError(f'previously installed unit differs: {name}')
        wrapper['write'](destination, content.encode(), 0o644)
    wrapper['system']('daemon-reload')
    for action in ('expire', 'refresh', 'activate'):
        timer = f'{UNIT}-{action}.timer'
        wrapper['system']('enable', '--now', timer)
        wrapper['system']('is-active', timer)
        wrapper['system']('is-enabled', timer)


def load(state):
    receipt = json.loads((state/'receipt.json').read_bytes())
    script = Path(receipt['legacy_script'])
    if digest(script.read_bytes()) != receipt['legacy_hash']:
        raise ValueError('reviewed reversion implementation changed')
    policies = tuple((state/f'{name}.json').read_bytes() for name in ('prior', 'predecessor', 'approved'))
    if tuple(map(digest, policies)) != (receipt['prior'], receipt['predecessor'], receipt['approved']):
        raise ValueError('staged policy bytes changed')
    operation = json.loads((state/'operation.json').read_bytes())
    if datetime.fromisoformat(operation['expiry']) != END:
        raise ValueError('fixed end changed')
    return runpy.run_path(str(script)), operation['config'], *policies


def refresh(state, wrapper, cfg, predecessor, proposed):
    if wrapper['current_invocation']() != cfg or Path(cfg['live']).read_bytes() != predecessor:
        raise ValueError('source policy changed before the scheduled review')
    with subprocess.Popen(['journalctl', '-u', wrapper['UNIT'], '--since', '26 hours ago',
                           '-o', 'cat', '--no-pager'], text=True, stdout=subprocess.PIPE) as journal:
        rows = [json.loads(line) for line in journal.stdout if line.startswith('{"event": "continuous_admission_resources"')]
        if journal.wait(timeout=20):
            raise ValueError('observer journal could not be read')
    review = review_expiring_caps(rows, 30_000_000)
    now = clock()
    # Keep the whole cut for one consolidated proposal if a gate rejects it.
    receipt = dict(read_at=now.isoformat(), approved=digest(proposed), review=review, accepted=False)
    wrapper['write'](state/'review.json', wrapper['encoded'](receipt))
    assert_recovery_idle()
    validate_review(review, json.loads(proposed)['families'], now)
    receipt['accepted'] = True
    wrapper['write'](state/'review.json', wrapper['encoded'](receipt))
    print('NM_CAP_REFRESH', review['observed_at'], review['transition_margin_bytes'], flush=True)


def activate(state, wrapper, cfg, baseline, proposed):
    if not START <= clock() < START_DEADLINE or wrapper['current_invocation']() != cfg:
        raise ValueError('activation is outside the authorised cut or observer changed')
    evidence = json.loads((state/'review.json').read_bytes())
    if evidence['accepted'] is not True or evidence['approved'] != digest(proposed):
        raise ValueError('a passing review of these exact policy bytes is required')
    validate_review(evidence['review'], json.loads(proposed)['families'], datetime.fromisoformat(evidence['read_at']))
    live = Path(cfg['live'])
    # Keep the original timer and its ordinary fail-safe reversion. A delayed or
    # denying publisher can prevent the successor without skipping that revert.
    while clock() < START_DEADLINE-timedelta(seconds=35):
        if live.read_bytes() == baseline:
            try:
                wrapper['assert_lease'](cfg)
                break
            except ValueError:
                pass
        time.sleep(2)
    else:
        raise ValueError('predecessor did not revert and produce a permitting lease by the cut')
    expiry = f'{UNIT}-expire.timer'
    wrapper['system']('is-active', expiry)
    wrapper['system']('is-enabled', expiry)
    observer, original, effective = wrapper['policy_rows'](cfg, baseline, proposed)
    wrapper['validate_shadow'](cfg, observer, original, effective)
    wrapper['assert_lease'](cfg)
    assert_recovery_idle()
    if live.read_bytes() != baseline or clock() >= START_DEADLINE:
        raise ValueError('baseline or activation deadline changed')
    wrapper['switch'](cfg, effective, observer, proposed)
    if live.read_bytes() != proposed:
        raise ValueError('the publisher did not retain the approved bytes')
    print('NM_CAP_SUCCESSOR_ACTIVE', CAPS, 'until', END.isoformat(), flush=True)
    wrapper['system']('--no-block', 'start', wrapper['ALERT'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('stage', 'refresh', 'activate', 'expire'))
    parser.add_argument('state', type=Path)
    parser.add_argument('--predecessor', type=Path)
    args = parser.parse_args()
    if os.getuid() != 0:
        parser.error('the root-owned observer operator is required')
    with locked(args.state):
        if args.action == 'stage':
            stage(args.state, args.predecessor)
            return
        wrapper, cfg, baseline, predecessor, proposed = load(args.state)
        if args.action == 'refresh':
            refresh(args.state, wrapper, cfg, predecessor, proposed)
        elif args.action == 'activate':
            activate(args.state, wrapper, cfg, baseline, proposed)
        else:
            wrapper['restore'](args.state, True)


if __name__ == '__main__':
    main()
