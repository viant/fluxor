import json
import sqlite3
import sys

with sqlite3.connect(sys.argv[1]) as mailbox:
    files, refs = mailbox.execute(
        "select files, attachments from message where dispatch = ?",
        (bytes.fromhex(sys.argv[2]).decode(),),
    ).fetchone()
    pinned, delivered = json.loads(files), json.loads(refs)
    assert pinned == [
        {"bindingId": ref["bindingId"], "valueId": ref["valueId"]} for ref in delivered
    ]
    assert [(ref["target"], ref["revision"], ref["ordinal"]) for ref in delivered] == [
        ("file://fixture/review.pdf", "1", 0), ("file://fixture/review.xlsx", "1", 1)
    ]
