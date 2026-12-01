import React, {useState} from 'react';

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
        {visit.agentSample && <details><summary>Sample agent result</summary><pre>{JSON.stringify(visit.agentSample.outputs || {}, null, 2)}</pre></details>}
        {visit.message && <div><strong>Preview message to {visit.message.recipient}</strong><p>{visit.message.body}</p></div>}
      </li>)}
    </ol>
    {pendingAgent && <AgentSampleForm key={pendingAgent.step} agent={pendingAgent} disabled={disabled} onSubmit={onAgentResult}/>}
    {pending && <fieldset>
      <legend>Test an outcome for {pending.step}</legend>
      {pending.outcomes.map(outcome => <button type="button" key={outcome}
        disabled={disabled} onClick={() => onChoose(pending.step, outcome)}>{outcome}</button>)}
    </fieldset>}
  </section>;
}

function AgentSampleForm({agent, disabled, onSubmit}) {
  const [outcome, setOutcome] = useState(agent.outcomes[0]);
  const [text, setText] = useState('{}');
  const [error, setError] = useState('');
  function submit() {
    let outputs;
    try { outputs = JSON.parse(text); } catch { setError('Enter valid JSON for the sample outputs.'); return; }
    if (!outputs || typeof outputs !== 'object' || Array.isArray(outputs)) {
      setError('Enter an object with one field per output.'); return;
    }
    setError('');
    onSubmit({step: agent.step, outcome, outputs});
  }
  return <fieldset disabled={disabled}>
    <legend>Test agent step {agent.step}</legend>
    <p>{agent.performer.ref}{agent.performer.playbook && <> · {agent.performer.playbook}</>}</p>
    <label>Sample outcome<select aria-label="Sample outcome" value={outcome} onChange={e => setOutcome(e.target.value)}>
      {agent.outcomes.map(value => <option key={value}>{value}</option>)}
    </select></label>
    {Object.keys(agent.outputs || {}).length > 0 && <p>{Object.entries(agent.outputs).map(([key, type]) => `${key} (${type})`).join(', ')}</p>}
    <label>Sample outputs (JSON)<textarea aria-label="Sample outputs (JSON)" value={text} onChange={e => setText(e.target.value)}/></label>
    {error && <p role="alert">{error}</p>}
    <button type="button" onClick={submit}>Run with sample result</button>
  </fieldset>;
}
