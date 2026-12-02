import hashlib
import json
import sqlite3
import sys

dispatch = bytes.fromhex(sys.argv[2]).decode()
with sqlite3.connect(sys.argv[1]) as db:
    raw, sends = db.execute("SELECT request, sends FROM execution WHERE dispatch=?", (dispatch,)).fetchone()
    request = json.loads(raw)
    assert sends == 1, sends
    assert request["executor"]["playbookRevision"] == "playbook-3"
    files = request["attachments"]
    assert [(f["port"], f["ordinal"], f["kind"], f["target"], f.get("revision"), f.get("fingerprint")) for f in files] == [
        ("source", 0, "document", "doc://fixture/brief", "7", hashlib.sha256(b"brief revision 7").hexdigest()),
        ("evidence", 0, "attachment", "file://fixture/review.pdf", "1", hashlib.sha256(b"review.pdf").hexdigest()),
        ("evidence", 1, "link", "https://example.test/source", None, None),
    ], files
    assert len({f["bindingId"] for f in files}) == len({f["valueId"] for f in files}) == 3
    db.execute("UPDATE execution SET finished=1 WHERE dispatch=?", (dispatch,))
