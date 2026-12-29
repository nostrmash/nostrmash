from pathlib import Path
import sys
import hashlib

# Keep the installed version's measurement and recovery logic unchanged.
# A different host version needs its own review. The original stays in place.
source, destination = map(Path, sys.argv[1:])
old = source.read_bytes()
if hashlib.sha256(old).hexdigest() != 'de3e6c59b1ecd8fd16d4c9b0feca863cae1bbbd460e0d81a5255cd5ad2da0b0e':
    raise SystemExit("observer version drift")
marker = b"""(SELECT phase='disabled' AND invalidated FROM qualified_audience_publication WHERE singleton)"""
if old.count(marker) != 1:
    raise SystemExit("unexpected admission query")
fence = Path(__file__).with_name("sgi-qualification-fence.sql").read_text().strip()
# Insert a variable in the query template. SQL contains regex braces.
changed = old.replace(marker, b"{sgi_qualification_gate(budget)}")
offset = changed.index(b"def capture(budget, directory):")
gate = ("def sgi_qualification_gate(budget):\n"
        "    if budget.get('operating') is True:\n"
        "        return " + repr(fence) + "\n"
        "    return " + repr(marker.decode()) + "\n\n\n")
changed = changed[:offset] + gate.encode() + changed[offset:]
compile(changed, str(destination), 'exec')
with destination.open("xb") as out:
    out.write(changed)
