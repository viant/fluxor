"""Race separate MCP clients on the first submission of one pinned workflow."""
from concurrent.futures import ThreadPoolExecutor
import json
import sys
from threading import Barrier
from urllib.request import Request, urlopen

url, key = sys.argv[1:]
protocol = "2026-07-28"
clients = 4
start = Barrier(clients, timeout=15)


def admit(client):
    body = {"jsonrpc": "2.0", "id": client, "method": "tools/call", "params": {
        "name": "workflow_start", "arguments": {
            "uri": "workflow://example/document-review", "key": key, "expectedRevision": "1"},
        "_meta": {"io.modelcontextprotocol/protocolVersion": protocol,
                  "io.modelcontextprotocol/clientCapabilities": {}}}}
    request = Request(url, data=json.dumps(body).encode(), headers={
        "Content-Type": "application/json", "Accept": "application/json",
        "Authorization": "Bearer fixture-account-a", "MCP-Protocol-Version": protocol,
        "Mcp-Method": "tools/call", "Mcp-Name": "workflow_start"})
    start.wait()
    with urlopen(request, timeout=30) as response:
        reply = json.load(response)
    if reply.get("id") != client or "error" in reply:
        raise ValueError(f"admission failed for client {client}: {reply}")
    return reply["result"]["structuredContent"]


with ThreadPoolExecutor(max_workers=clients) as pool:
    receipts = list(pool.map(admit, range(1, clients + 1)))
first = receipts[0]
if any(receipt != first for receipt in receipts[1:]):
    raise ValueError(f"concurrent starts returned different runs: {receipts}")
print(f"admittedRunID={first['id']}")
