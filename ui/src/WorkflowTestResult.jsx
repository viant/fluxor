import React, {useState} from 'react';
import WorkflowReview, {WorkflowReferences} from './WorkflowReview.jsx';
import {referenceTypes} from './AgentPorts.jsx';

export default function WorkflowTestResult({result, onChoose, onAgentResult, disabled = false}) {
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
        <WorkflowReferences references={visit.agentAttachments} label="Files sent to agent"/>
        {visit.agentSample && <details><summary>Sample agent result</summary><pre>{JSON.stringify(visit.agentSample.errorCode || visit.agentSample.files?.length ? visit.agentSample : visit.agentSample.outputs || {}, null, 2)}</pre></details>}
        {visit.message && <div><strong>Preview message to {visit.message.recipient}</strong><p>{visit.message.body}</p></div>}
      </li>)}
    </ol>
    {pendingAgent && <AgentSampleForm key={pendingAgent.step} agent={pendingAgent} disabled={disabled} onSubmit={onAgentResult}/>}
    {pending && <WorkflowReview task={pending} legend={`Test an outcome for ${pending.step}`} disabled={disabled}
      onChoose={outcome => onChoose(pending.step, outcome)}/>}
  </section>;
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
      {kind === 'link' ? <label>URL<input type="url" value={files[port].url} onChange={e => field(port, 'url', e.target.value)}/></label>
        : <><label>Name<input value={files[port].name} onChange={e => field(port, 'name', e.target.value)}/></label>
          <label>Revision<input value={files[port].revision} onChange={e => field(port, 'revision', e.target.value)}/></label>
          <label>Sample content<textarea value={files[port].content} onChange={e => field(port, 'content', e.target.value)}/></label></>}
      <label>Visibility<select value={files[port].visibility || 'private'} onChange={e => field(port, 'visibility', e.target.value)}>
        <option>private</option><option>public</option>
      </select></label>
    </fieldset>)}
    {ports.some(([, kind]) => !referenceTypes.includes(kind)) && <label>Sample outputs (JSON)<textarea aria-label="Sample outputs (JSON)" value={text} onChange={e => setText(e.target.value)}/></label>}
    {error && <p role="alert">{error}</p>}
    <button type="button" onClick={submit}>Run with sample result</button>
    <button type="button" onClick={() => onSubmit({step: agent.step, errorCode: 'executor_failed'})}>Simulate agent failure</button>
  </fieldset>;
}
