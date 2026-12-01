"""Race two independent invocations, then redeliver after the winner exits."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import time

directory, scope, dispatch = sys.argv[1:]
command = [str(Path(directory) / "host"), "-dir", directory, "-scope", scope, "-dispatch", dispatch]

def claim(duration):
    result = subprocess.run(command + ["-claim", duration], capture_output=True, text=True, timeout=15)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return json.loads(result.stdout)

with ThreadPoolExecutor(max_workers=2) as pool:
    results = list(pool.map(claim, ["4s", "4s"]))
winners = [row for row in results if row is not None]
if len(winners) != 1 or winners[0]["Version"] != 1 or winners[0]["RunID"] != "hydrated-review":
    raise RuntimeError(f"expected one worker to acquire the seeded run, got {results}")
if claim("4s") is not None:
    raise RuntimeError("redelivery acquired an active lease")
deadline = time.monotonic() + 12
while time.monotonic() < deadline:
    replacement = claim("30s")
    if replacement is not None:
        break
    time.sleep(0.25)
else:
    raise RuntimeError("replacement worker could not recover the expired dispatch")
if (replacement["Version"] != 2 or replacement["Token"] == winners[0]["Token"]
        or replacement["DispatchID"] != winners[0]["DispatchID"]):
    raise RuntimeError("takeover lost dispatch identity or reused a lease")
