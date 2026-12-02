"""Submit the same reviewed version through two different human MCP sessions."""
from concurrent.futures import ThreadPoolExecutor
import json
import sys
from threading import Barrier
from urllib.request import Request, urlopen

url, task_id, version, fingerprint = sys.argv[1:]
version = int(version)
protocol = "2026-07-28"
barrier = Barrier(2, timeout=15)
tokens = {"reviewer": "fixture-assignment-reviewer", "observer": "fixture-assignment-peer"}


def call(actor, method, arguments):
    body = {"jsonrpc": "2.0", "id": actor, "method": "tools/call", "params": {
        "name": method, "arguments": arguments, "_meta": {
            "io.modelcontextprotocol/protocolVersion": protocol,
            "io.modelcontextprotocol/clientCapabilities": {}}}}
    headers = {"Content-Type": "application/json", "Accept": "application/json",
               "Authorization": f"Bearer {tokens[actor]}", "MCP-Protocol-Version": protocol,
               "Mcp-Method": "tools/call", "Mcp-Name": method}
    req = Request(url, data=json.dumps(body).encode(), headers=headers)
    with urlopen(req, timeout=20) as response:
        return json.load(response)


def submit(actor):
    return call(actor, "workflow_respond", {
        "taskId": task_id, "expectedStepVersion": version, "reviewHash": fingerprint,
        "key": "accept-review", "outcome": "approve",
        "attachments": [{"port": "signedReview", "target": "file://fixture/review.pdf"}],
    })


def review(actor):
    task = call(actor, "workflow_get_assignment", {"id": task_id})["result"]["structuredContent"]
    if (task["status"], task["stepVersion"], task["reviewHash"]) != ("active", version, fingerprint):
        raise ValueError(f"{actor} received different review material")
    barrier.wait()
    return actor, submit(actor)


with ThreadPoolExecutor(max_workers=2) as pool:
    replies = dict(pool.map(review, tokens))
winners = [actor for actor, reply in replies.items() if "result" in reply]
if len(winners) != 1:
    raise ValueError(f"expected one decision receipt: {replies}")
winner = winners[0]
for actor, reply in replies.items():
    if actor == winner:
        receipt = reply["result"]["structuredContent"]
        if (receipt["taskId"], receipt["reviewedVersion"], receipt["outcome"]) != (task_id, version, "approve"):
            raise ValueError(f"wrong committed receipt: {receipt}")
        if submit(actor)["result"]["structuredContent"] != receipt:
            raise ValueError("retry returned a different receipt")
    elif reply.get("error", {}).get("code") != -32009:
        raise ValueError(f"expected decision conflict for {actor}: {reply}")
print(f"winner={winner}")
