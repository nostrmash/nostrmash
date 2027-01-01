"""Compare a bounded host-only export with an immutable baseline."""
import collections
import json
import re
import sys
from pathlib import Path


def load(path):
    if path.stat().st_size > 22_000_000:
        raise ValueError("outside cohort envelope")
    rows = {}
    with path.open() as stream:
        for line in stream:
            if line == "complete\n" and not stream.read(1):
                break
            if not re.fullmatch(r"[a-f0-9]{64}\|(?:-1|[0-3])(?:\|[01]){4}\n", line):
                raise ValueError("incomplete or over-budget cohort")
            key, *data = line.split("|")
            if key in rows:
                raise ValueError("duplicate membership")
            rows[key] = tuple(map(int, data))
        else:
            raise ValueError("missing completion marker")
    if not any(r[0] == 0 for r in rows.values()):
        raise ValueError("empty critical cohort")
    return rows


def compare(baseline, latest):
    result = {}
    for name, members in (("fixed", baseline), ("dynamic", latest)):
        counts = collections.defaultdict(collections.Counter)
        for key, (hop, before, *_) in members.items():
            if hop < 0:
                continue
            _, head, enrolled, attempted, complete = latest.get(key, (-1, 0, 0, 0, 0))
            counts[hop].update(authors=1, heads=head, enrolled=enrolled,
                               attempted=attempted, complete=complete,
                               missing_enrolled=int(enrolled and not head))
            if name == "fixed":
                counts[hop].update(gained=int(head and not before), lost=int(before and not head))
        result[name] = counts
    return result


if __name__ == "__main__":
    print(json.dumps(compare(load(Path(sys.argv[1])), load(Path(sys.argv[2]))), sort_keys=True))
