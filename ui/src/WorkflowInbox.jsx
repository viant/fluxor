import React, {useEffect, useRef, useState} from 'react';
import WorkflowReview, {WorkflowReferences} from './WorkflowReview.jsx';

const statuses = ['active', 'completed', 'cancelled', 'expired'];

// callTool(name, args) returns the authenticated Fluxor tool's structuredContent.
// Mount a new inbox when the host changes the authenticated workspace.
export default function WorkflowInbox({callTool, openReference}) {
  const [status, setStatus] = useState('active');
  const [taskID, setTaskID] = useState('');
  const [receipt, setReceipt] = useState(null);
  function changeStatus(next) {
    setTaskID('');
    setReceipt(null);
    setStatus(next);
  }
  return <section className="fluxor-inbox" aria-label="Workflow assignments">
    <h2>Workflow assignments</h2>
    {receipt && <p role="status">Recorded {receipt.outcome}.</p>}
    {taskID ? <>
      <button type="button" onClick={() => setTaskID('')}>Back to assignments</button>
      <WorkflowAssignment key={taskID} taskID={taskID} callTool={callTool} openReference={openReference}
        onDecision={value => {setReceipt(value); setTaskID('');}}/>
    </> : <>
      <label>Status <select aria-label="Status" value={status} onChange={event => changeStatus(event.target.value)}>
        {statuses.map(value => <option key={value} value={value}>{value}</option>)}
      </select></label>
      <TaskPage key={status} status={status} callTool={callTool} select={id => {setReceipt(null); setTaskID(id);}}/>
    </>}
  </section>;
}

function TaskPage({status, callTool, select}) {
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
        const result = await callTool('workflow_list_assignments', {status, pageSize: 20, cursor});
        if (current) setPage(result);
      } catch (err) {
        if (current) setError(err.message);
      }
    })();
    return () => {current = false;};
  }, [callTool, status, cursor, refresh]);
  return <>
    <button type="button" onClick={() => setRefresh(n => n + 1)}>Refresh</button>
    {error && <p role="alert">{error}</p>}
    {!page && !error && <p role="status">Loading assignments…</p>}
    {page && <>
      {page.tasks?.length ? <ul>{page.tasks.map(task => <li key={task.id}>
        <button type="button" onClick={() => select(task.id)}>{task.step}</button>
        <small>Run {task.runId} · {task.openedAt}</small>
      </li>)}</ul> : <p>No {status} assignments.</p>}
      {cursors.length > 1 && <button type="button" onClick={() => setCursors(cursors.slice(0, -1))}>Previous page</button>}
      {page.nextCursor && <button type="button" onClick={() => setCursors([...cursors, page.nextCursor])}>Next page</button>}
    </>}
  </>;
}

export function WorkflowAssignment(props) {
  return <AssignmentForm key={props.taskID} {...props}/>;
}

function AssignmentForm({taskID, callTool, openReference, onDecision}) {
  const [task, setTask] = useState(null);
  const [revision, reload] = useState(0);
  const [showHistory, setShowHistory] = useState(false);
  const [note, setNote] = useState('');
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
          reload(value => value + 1);
        } else {
          setRetry(request);
        }
      }
    } finally {
      sending.current = false;
      if (mounted.current) setBusy(false);
    }
  }
  return <>
    {error && <p role="alert">{error}</p>}
    {!task && !error && <p role="status">Loading assignment…</p>}
    {task && <WorkflowReview task={task} legend={task.step} disabled={busy || !!retry} openReference={openReference}
      onChoose={outcome => send({taskId: task.id, key: crypto.randomUUID(), expectedStepVersion: task.stepVersion,
        reviewHash: task.reviewHash, outcome, note})}>
      <p>Status · {task.status}</p>
      {task.expiresAt && <p>Review deadline · <time dateTime={task.expiresAt}>{new Date(task.expiresAt).toLocaleString()}</time></p>}
      {task.outcome && <p>Decision · {task.outcome}</p>}
      {task.outcomes?.length > 0 && <label>Decision note <textarea value={note} onChange={event => setNote(event.target.value)}/></label>}
    </WorkflowReview>}
    {task?.status === 'completed' && <button type="button" aria-expanded={showHistory}
      onClick={() => setShowHistory(value => !value)}>Visit history</button>}
    {showHistory && <VisitHistory task={task} callTool={callTool} openReference={openReference}/>}
    {retry && <button type="button" disabled={busy} onClick={() => send(retry)}>Retry decision</button>}
  </>;
}

function VisitHistory({task, callTool, openReference}) {
  const [visit, setVisit] = useState(null);
  const [error, setError] = useState('');
  useEffect(() => {
    let current = true;
    (async () => {
      try {
        const result = await callTool('workflow_get_step_run', {runId: task.runId, visitId: task.visitId});
        if (current) setVisit(result);
      } catch (err) {
        if (current) setError(err.message);
      }
    })();
    return () => {current = false;};
  }, [task.runId, task.visitId, callTool]);
  if (error) return <p role="alert">{error}</p>;
  if (!visit) return <p role="status">Loading visit…</p>;
  return <section aria-label="Visit history">
    <p>Visit {visit.visit}{visit.endedAt && <> · Completed {visit.endedAt} UTC</>}</p>
    {visit.note && <><h3>Decision note</h3><p>{visit.note}</p></>}
    <WorkflowReferences references={visit.references} openReference={openReference} label="Files recorded with this visit"/>
  </section>;
}
