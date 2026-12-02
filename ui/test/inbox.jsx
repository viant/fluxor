// This synthetic host is built only for the Endly browser suite.
import React from 'react';
import {createRoot} from 'react-dom/client';
import {WorkflowInbox} from '../src/index.jsx';

const query = new URLSearchParams(location.search);
const sessions = {member: 'fixture-assignment-reviewer', peer: 'fixture-assignment-peer'};
const token = sessions[query.get('session')] || 'fixture-decisions-human';
let dropDecisionReply = query.has('dropDecisionReply');

async function callTool(name, args) {
  const version = '2026-07-28';
  const response = await fetch('/mcp', {
    method: 'POST',
    headers: {'Content-Type': 'application/json', Accept: 'application/json', Authorization: `Bearer ${token}`,
      'MCP-Protocol-Version': version, 'Mcp-Method': 'tools/call', 'Mcp-Name': name},
    body: JSON.stringify({jsonrpc: '2.0', id: crypto.randomUUID(), method: 'tools/call', params: {
      name, arguments: args, _meta: {'io.modelcontextprotocol/protocolVersion': version, 'io.modelcontextprotocol/clientCapabilities': {}},
    }}),
  });
  const reply = await response.json();
  if (!response.ok || reply.error) {
    const error = new Error(reply.error?.message || 'Workflow request failed.');
    error.code = reply.error?.code;
    throw error;
  }
  if (name === 'workflow_respond' && dropDecisionReply) {
    dropDecisionReply = false;
    throw new Error('Connection interrupted after submission.');
  }
  return reply.result.structuredContent;
}

createRoot(document.getElementById('root')).render(<WorkflowInbox callTool={callTool}/>);
