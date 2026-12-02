import React, {useEffect, useMemo, useRef, useState} from 'react';
import WorkflowReview, {WorkflowReferences} from './WorkflowReview.jsx';

import DecisionAttachments from './DecisionAttachments.jsx';
import FluxorWindow from './FluxorWindow.jsx';
import metadata from './workflow-inbox-window.json';

const assignmentStatuses = ['active', 'completed', 'cancelled', 'expired'];
const runStatuses = ['running', 'waiting', 'completed', 'failed', 'cancelled'];

// callTool(name, args) returns the authenticated Fluxor tool's structuredContent.
// Mount a new inbox when the host changes the authenticated workspace.
export default function WorkflowInbox({callTool, openReference}) {
  const [view, setView] = useState('assignments');
  const services = useMemo(() => ({
    workflowInbox: {assignments: () => setView('assignments'), runs: () => setView('runs')},
  }), []);
  const content = <InboxView key={view} view={view} callTool={callTool} openReference={openReference}/>;
  return <FluxorWindow uri="window://fluxor/workflow-inbox" bundle={metadata} services={services} slots={{content}}/>;
}

function InboxView({view, callTool, openReference}) {
  const runs = view === 'runs';
  const title = runs ? 'Workflow runs' : 'Workflow assignments';
  const [status, setStatus] = useState(runs ? '' : 'active');
  const [selectedID, setSelectedID] = useState('');
  const [receipt, setReceipt] = useState(null);
  function changeStatus(next) {
    setSelectedID('');
    setReceipt(null);
    setStatus(next);
  }
  return <section className="fluxor-inbox" aria-label={title}>
    <h2>{title}</h2>
    {receipt && <p role="status">Recorded {receipt.outcome}.</p>}
    {selectedID ? <>
      <button type="button" onClick={() => setSelectedID('')}>Back to {view}</button>
      {runs
        ? <RunDetail key={selectedID} runID={selectedID} callTool={callTool} openReference={openReference}/>
        : <WorkflowAssignment key={selectedID} taskID={selectedID} callTool={callTool} openReference={openReference}
            onDecision={value => {setReceipt(value); setSelectedID('');}}/>}
    </> : <>
      <label>Status <select aria-label="Status" value={status} onChange={event => changeStatus(event.target.value)}>
        {runs && <option value="">All</option>}
        {(runs ? runStatuses : assignmentStatuses).map(value => <option key={value} value={value}>{value}</option>)}
      </select></label>
      <InboxPage key={status} view={view} status={status} callTool={callTool} select={id => {setReceipt(null); setSelectedID(id);}}/>
    </>}
  </section>;
}

function InboxPage({view, status, callTool, select}) {
  const [cursors, setCursors] = useState(['']);
  const [page, setPage] = useState(null);
  const [error, setError] = useState('');
  const [refresh, setRefresh] = useState(0);
  const cursor = cursors[cursors.length - 1];
  useEffect(() => {
    let current = true;
    setPage(null); setError('');
    (async () => {
      try {
        const result = await callTool(view === 'runs' ? 'workflow_list_runs' : 'workflow_list_assignments', {status, pageSize: 20, cursor});
        if (current) setPage(result);
      } catch (err) {
        if (current) setError(err.message);
      }
    })();
    return () => {current = false;};
  }, [callTool, view, status, cursor, refresh]);
  return <>
    <button type="button" onClick={() => setRefresh(n => n + 1)}>Refresh</button>
    {error && <p role="alert">{error}</p>}
    {!page && !error && <p role="status">Loading {view}…</p>}
    {page && <>
      {(page.runs || page.tasks)?.length ? <ul>
        {page.runs?.map(run => <li key={run.id}>
          <button type="button" onClick={() => select(run.id)}>{run.uri}</button>
          <small>Run {run.id} · {run.status} · {run.createdAt}</small>
        </li>)}
        {page.tasks?.map(task => <li key={task.id}>
          <button type="button" onClick={() => select(task.id)}>{task.step}</button>
          <small>Run {task.runId} · {task.openedAt}</small>
        </li>)}
      </ul> : <p>No {status && status+' '}{view}.</p>}
      {cursors.length > 1 && <button type="button" onClick={() => setCursors(cursors.slice(0, -1))}>Previous page</button>}
      {page.nextCursor && <button type="button" onClick={() => setCursors([...cursors, page.nextCursor])}>Next page</button>}
    </>}
  </>;
}

function RunDetail({runID, callTool, openReference}) {
  const [run, setRun] = useState(null);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [inspect, setInspect] = useState(false);
  useEffect(() => {
    let current = true;
    (async () => {
      try {
        const result = await callTool('workflow_get_run', {id: runID});
        if (current) setRun(result);
      } catch (err) {
        if (current) setError(err.message);
      }
    })();
    return () => {current = false;};
  }, [runID, callTool, revision]);
  function refresh() {
    setRun(null);
    setError('');
    setInspect(false);
    setRevision(value => value + 1);
  }
  return <section aria-label="Run details">
    <button type="button" onClick={refresh}>Refresh run</button>
    {error && <p role="alert">{error}</p>}
    {!run && !error && <p role="status">Loading run…</p>}
    {run && <>
      <h3>{run.uri}</h3>
      <p>Run {run.id} · Definition revision {run.revision}</p>
      <p>Status · {run.status}{run.businessState && <> · {run.businessState}</>}</p>
      {run.currentVisit && <>
        <p>Current step · {run.currentVisit.step} · Visit {run.currentVisit.visit} · {run.currentVisit.status}</p>
        <button type="button" aria-expanded={inspect} onClick={() => setInspect(value => !value)}>Visit details</button>
        {inspect && <VisitHistory runID={run.id} visitID={run.currentVisit.visitId} callTool={callTool} openReference={openReference}/>}
      </>}
      <WorkflowReferences references={run.references} openReference={openReference} label="Run files"/>
    </>}
  </section>;
}

export function WorkflowAssignment(props) {
  return <AssignmentForm key={props.taskID} {...props}/>;
}

function AssignmentForm({taskID, callTool, openReference, onDecision}) {
  const [task, setTask] = useState(null);
  const [revision, reload] = useState(0);
  const [showHistory, setShowHistory] = useState(false);
  const [note, setNote] = useState('');
  const [files, setFiles] = useState([]);
  const form = useRef(null);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const [retry, setRetry] = useState(null);
  const mounted = useRef(false);
  const sending = useRef(false);
  useEffect(() => {
    mounted.current = true;
    let current = true;
    (async () => {
      try {
        const result = await callTool('workflow_get_assignment', {id: taskID});
        if (current) setTask(result);
      } catch (err) {
        if (current) setError(err.message);
      }
    })();
    return () => {current = false; mounted.current = false;};
  }, [taskID, callTool, revision]);
  async function send(request) {
    if (sending.current) return;
    sending.current = true;
    setBusy(true); setError('');
    try {
      const receipt = await callTool('workflow_respond', request);
      if (mounted.current) {
        setRetry(null);
        setTask({...task, status: 'completed', outcome: receipt.outcome, outcomes: []});
        onDecision?.(receipt);
      }
    } catch (err) {
      if (mounted.current) {
        setError(err.message);
        if (err.code === -32009 || err.code === -32004 || err.code === -32003) {
          setRetry(null);
          setTask(null);
          setNote('');
          setFiles([]);
          reload(value => value + 1);
        } else if (err.code === -32602) {
          setRetry(null);
        } else {
          setRetry(request);
        }
      }
    } finally {
      sending.current = false;
      if (mounted.current) setBusy(false);
    }
  }
  function choose(outcome) {
    if (!form.current.reportValidity()) return;
    const request = {taskId: task.id, key: crypto.randomUUID(), expectedStepVersion: task.stepVersion, reviewHash: task.reviewHash, outcome, note};
    if (files.length) {
      request.attachments = files.map(({port, kind, target, revision, visibility}) =>
        ({port, kind, target, visibility, ...(revision && {revision})}));
    }
    send(request);
  }
  return <>
    {error && <p role="alert">{error}</p>}
    {!task && !error && <p role="status">Loading assignment…</p>}
    {task && <form ref={form} onSubmit={e => e.preventDefault()}><WorkflowReview task={task} legend={task.step} disabled={busy || !!retry} openReference={openReference}
      onChoose={choose}>
      <p>Status · {task.status}</p>
      {task.expiresAt && <p>Review deadline · <time dateTime={task.expiresAt}>{new Date(task.expiresAt).toLocaleString()}</time></p>}
      {task.outcome && <p>Decision · {task.outcome}</p>}
      {task.outcomes?.length > 0 && <label>Decision note <textarea value={note} onChange={event => setNote(event.target.value)}/></label>}
      {task.outcomes?.length > 0 && <DecisionAttachments rows={files} onChange={setFiles}/>}
    </WorkflowReview></form>}
    {task?.status === 'completed' && <button type="button" aria-expanded={showHistory}
      onClick={() => setShowHistory(value => !value)}>Visit history</button>}
    {showHistory && <VisitHistory runID={task.runId} visitID={task.visitId} callTool={callTool} openReference={openReference}/>}
    {retry && <button type="button" disabled={busy} onClick={() => send(retry)}>Retry decision</button>}
  </>;
}

function VisitHistory({runID, visitID, callTool, openReference}) {
  const [visit, setVisit] = useState(null);
  const [error, setError] = useState('');
  useEffect(() => {
    let current = true;
    (async () => {
      try {
        const result = await callTool('workflow_get_step_run', {runId: runID, visitId: visitID});
        if (current) setVisit(result);
      } catch (err) {
        if (current) setError(err.message);
      }
    })();
    return () => {current = false;};
  }, [runID, visitID, callTool]);
  if (error) return <p role="alert">{error}</p>;
  if (!visit) return <p role="status">Loading visit…</p>;
  return <section aria-label="Visit history">
    <p>Visit {visit.visit}{visit.endedAt && <> · Completed {visit.endedAt} UTC</>}</p>
    {visit.note && <><h3>Decision note</h3><p>{visit.note}</p></>}
    <WorkflowReferences references={visit.references} openReference={openReference} label="Files recorded with this visit"/>
  </section>;
}
