import React, {useState} from 'react';
import WorkflowReview, {WorkflowReferences} from './WorkflowReview.jsx';
import {referenceTypes} from './AgentPorts.jsx';

export default function WorkflowTestResult({result, onChoose, onDecision, onAgentResult, disabled = false}) {
  if (!result?.run) return null;
  const {run, path, pending, pendingAgent} = result;
  return <section className="fluxor-test-result" aria-label="Workflow test result">
    <header>
      <h3>Test run</h3>
      <span>{run.status}</span>
    </header>
    {run.businessState && <p>Business state <strong>{run.businessState}</strong></p>}
    <ol aria-label="Executed steps">
      {path.map((visit, index) => <li key={index}>
        <strong>{visit.step}</strong>
        <span>{visit.kind}{visit.outcome && ` · ${visit.outcome}`}</span>
        <WorkflowReferences references={visit.reviewedFiles} label="Reviewed files"/>
        <WorkflowReferences references={visit.agentAttachments} label="Files sent to agent"/>
        {visit.agentSample && <details><summary>Sample agent result</summary><pre>{JSON.stringify(visit.agentSample.errorCode || visit.agentSample.files?.length ? visit.agentSample : visit.agentSample.outputs || {}, null, 2)}</pre></details>}
        {visit.message && <div><strong>Preview message to {visit.message.recipient}</strong><p>{visit.message.body}</p><WorkflowReferences references={visit.messageAttachments} label="Delivered files"/></div>}
      </li>)}
    </ol>
    {pendingAgent && <AgentSampleForm key={pendingAgent.step} agent={pendingAgent} disabled={disabled} onSubmit={onAgentResult}/>}
    {pending && <HumanSampleForm key={pending.id || pending.step} task={pending} disabled={disabled} onSubmit={onDecision} onChoose={onChoose}/>}
  </section>;
}

function HumanSampleForm({task, disabled, onSubmit, onChoose}) {
  const [files, setFiles] = useState([]);
  function edit(id, fields) {
    setFiles(rows => rows.map(row => row.id === id ? {...row, ...fields} : row));
  }
  function submit(outcome) {
    if (!onSubmit) { onChoose(task.step, outcome); return; }
    const samples = files.map(({id, ...file}) => file);
    onSubmit({step: task.step, outcome, ...(samples.length ? {files: samples} : {})});
  }
  return <WorkflowReview task={task} legend={`Test an outcome for ${task.step}`} disabled={disabled} onChoose={submit}>
    {onSubmit && <>
      {files.map((file, index) => <fieldset key={file.id}>
        <legend>Sample decision file {index + 1}</legend>
        <label>Output port<input value={file.port} onChange={e => edit(file.id, {port: e.target.value})}/></label>
        <label>Kind<select aria-label="Sample file kind" value={file.kind} onChange={e => edit(file.id, {kind: e.target.value, url: '', name: '', revision: '', content: ''})}>
          {referenceTypes.map(kind => <option key={kind}>{kind}</option>)}
        </select></label>
        <SampleFileFields file={file} change={(name, value) => edit(file.id, {[name]: value})}/>
        <button type="button" onClick={() => setFiles(rows => rows.filter(row => row.id !== file.id))}>Remove sample file</button>
      </fieldset>)}
      <button type="button" onClick={() => setFiles(rows => [...rows, {id: crypto.randomUUID(), kind: 'attachment', port: ''}])}>Add sample file</button>
    </>}
  </WorkflowReview>;
}

function SampleFileFields({file, change}) {
  return <>
    {file.kind === 'link' ? <label>URL<input type="url" value={file.url || ''} onChange={e => change('url', e.target.value)}/></label>
      : <><label>Name<input value={file.name || ''} onChange={e => change('name', e.target.value)}/></label>
        <label>Revision<input value={file.revision || ''} onChange={e => change('revision', e.target.value)}/></label>
        <label>Sample content<textarea value={file.content || ''} onChange={e => change('content', e.target.value)}/></label></>}
    <label>Visibility<select aria-label="Sample visibility" value={file.visibility || 'private'} onChange={e => change('visibility', e.target.value)}>
      <option>private</option><option>public</option>
    </select></label>
  </>;
}

function AgentSampleForm({agent, disabled, onSubmit}) {
  const [outcome, setOutcome] = useState(agent.outcomes[0]);
  const ports = Object.entries(agent.outputs || {});
  const referencePorts = ports.filter(([, kind]) => referenceTypes.includes(kind));
  const [files, setFiles] = useState(() => Object.fromEntries(referencePorts.map(([port, kind]) => [port,
    kind === 'link' ? {port, kind, url: ''} : {port, kind, name: '', revision: '', content: ''}])));
  const field = (port, name, value) => setFiles({...files, [port]: {...files[port], [name]: value}});
  const [text, setText] = useState('{}');
  const [error, setError] = useState('');
  function submit() {
    let outputs;
    try { outputs = JSON.parse(text); } catch { setError('Enter valid JSON for the sample outputs.'); return; }
    if (!outputs || typeof outputs !== 'object' || Array.isArray(outputs)) {
      setError('Enter an object with one field per output.'); return;
    }
    setError('');
    onSubmit({step: agent.step, outcome, outputs, ...(referencePorts.length ? {files: Object.values(files)} : {})});
  }
  return <fieldset disabled={disabled}>
    <legend>Test agent step {agent.step}</legend>
    <p>{agent.performer.ref}{agent.performer.playbook && <> · {agent.performer.playbook}</>}</p>
    <label>Sample outcome<select aria-label="Sample outcome" value={outcome} onChange={e => setOutcome(e.target.value)}>
      {agent.outcomes.map(value => <option key={value}>{value}</option>)}
    </select></label>
    {Object.keys(agent.outputs || {}).length > 0 && <p>{Object.entries(agent.outputs).map(([key, type]) => `${key} (${type})`).join(', ')}</p>}
    {referencePorts.map(([port, kind]) => <fieldset key={port}>
      <legend>Sample {kind} for {port}</legend>
      <SampleFileFields file={files[port]} change={(name, value) => field(port, name, value)}/>
    </fieldset>)}
    {ports.some(([, kind]) => !referenceTypes.includes(kind)) && <label>Sample outputs (JSON)<textarea aria-label="Sample outputs (JSON)" value={text} onChange={e => setText(e.target.value)}/></label>}
    {error && <p role="alert">{error}</p>}
    <button type="button" onClick={submit}>Run with sample result</button>
    <button type="button" onClick={() => onSubmit({step: agent.step, errorCode: 'executor_failed'})}>Simulate agent failure</button>
  </fieldset>;
}
