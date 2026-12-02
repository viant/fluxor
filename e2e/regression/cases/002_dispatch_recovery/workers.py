"""Race two independent workers and redeliver while the winner's lease is active."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys

directory, scope, dispatch, expected_version = sys.argv[1:]
command = [str(Path(directory) / "host"), "-dir", directory, "-scope", scope,
           "-dispatch", dispatch, "-claim", "10m"]


def claim():
    result = subprocess.run(command, capture_output=True, text=True, timeout=60, check=True)
    return json.loads(result.stdout)


with ThreadPoolExecutor(max_workers=2) as pool:
    futures = [pool.submit(claim) for _ in range(2)]
    results = [future.result() for future in futures]
winners = [row for row in results if row is not None]
if (len(winners) != 1 or winners[0]["Version"] != int(expected_version)
        or winners[0]["RunID"] != "hydrated-review"
        or winners[0]["DispatchID"] != bytes.fromhex(dispatch).decode()):
    raise RuntimeError(f"expected one worker to acquire the seeded dispatch, got {results}")
if claim() is not None:
    raise RuntimeError("redelivery acquired an active lease")
