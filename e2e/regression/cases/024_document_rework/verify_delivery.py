import hashlib
import json
import sqlite3
import sys

dispatch = bytes.fromhex(sys.argv[2]).decode()
with sqlite3.connect(sys.argv[1]) as mailbox:
    rows = mailbox.execute(
        "SELECT recipient, body, sends, files, attachments FROM message WHERE dispatch=?",
        (dispatch,),
    ).fetchall()
assert len(rows) == 1, rows
recipient, body, sends, slots, attachments = rows[0]
assert (recipient, body, sends) == ("observer", "Approved brief", 1)
files = json.loads(attachments)
assert json.loads(slots) == [
    {"bindingId": ref["bindingId"], "valueId": ref["valueId"]} for ref in files
]
assert [(ref["kind"], ref["target"], ref.get("revision")) for ref in files] == [
    ("document", "doc://fixture/brief", "8"),
    ("link", "https://example.test/source", None),
]
assert files[0]["fingerprint"] == hashlib.sha256(b"brief revision 8").hexdigest()
