"""Measure both signed import lanes on a disposable, idle PostgreSQL socket."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import quote

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("socket", type=Path, help="private Unix socket directory for a disposable database")
parser.add_argument("--port", type=int, default=5432)
args = parser.parse_args()
socket = args.socket.resolve(strict=True)
if not (socket / f".s.PGSQL.{args.port}").is_socket() or socket.stat().st_mode & 0o077:
    parser.error("use the private socket of the isolated server")
env = dict(os.environ, TEST_CRAWL_COST_DATABASE_URL=(
    f"postgresql://postgres@localhost:{args.port}/postgres?host={quote(str(socket))}&sslmode=disable"
))
ops = Path(__file__).resolve().parent
root = ops.parents[1]
store = root / "internal/store/events_contact_crawl.go"
source = store.read_text()
trial = source
for key, old, new in (("MaxTargets   ", 64, 256), ("MaxTagValues ", 256, 512)):
    marker = f"ContactCrawlFirstImport{key}= {old}"
    if source.count(marker) != 1:
        raise SystemExit("review changed admission limits before replay")
    trial = trial.replace(marker, f"ContactCrawlFirstImport{key}= {new}")

# Go only sees the alternative limits while compiling the second test.
# Neither the checkout nor any running service receives the trial source.
with tempfile.TemporaryDirectory() as work:
    stub = Path(work) / "trial.go"
    stub.write_text(trial)
    overlay = Path(work) / "overlay.json"
    files = {str(root / "internal/worker/runtime/sgi_cost_test.go"): str(ops / "testdata/sgi_cost_test.go")}
    for label in ("current", "offline trial"):
        if label == "offline trial":
            files[str(store)] = str(stub)
        overlay.write_text(json.dumps({"Replace": files}))
        print(label, flush=True)
        result = subprocess.run(
            ["go", "test", "-count=1", "-p", "2", "-overlay", str(overlay),
             "./internal/worker/runtime", "-run", "^TestIsolatedSGICost$", "-v", "-timeout=120s"],
            cwd=root, env=dict(env, PWD=str(root)), stdout=subprocess.PIPE, text=True)
        print(result.stdout)
        result.check_returncode()
        expected = 14 if label == "current" else 18
        if result.stdout.count("MEASURE ") != expected or "SKIP" in result.stdout:
            raise SystemExit("incomplete signed-list workload")
