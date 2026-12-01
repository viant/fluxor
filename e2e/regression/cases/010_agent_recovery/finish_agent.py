import json
import sqlite3
import sys

key = bytes.fromhex(sys.argv[2]).decode()
with sqlite3.connect(sys.argv[1]) as db:
    raw, sends = db.execute("SELECT request,sends FROM execution WHERE dispatch=?", (key,)).fetchone()
    request = json.loads(raw)
    assert sends == 1
    assert request["inputs"] == {"subject": "Travel review"}
    assert request["outputs"] == {"summary": "string"}
    assert request["executor"]["agentRevision"] == "agent-7"
    assert request["executor"]["playbookRevision"] == "playbook-3"
    db.execute("UPDATE execution SET finished=1 WHERE dispatch=?", (key,))
