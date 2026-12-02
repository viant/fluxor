import React, {useState} from 'react';

export const referenceTypes = ['attachment', 'document', 'link'];
const types = ['string', 'number', 'boolean', 'object', 'array', 'json', ...referenceTypes];

export default function AgentPorts({inputs = {}, inputsFromSteps = {}, outputs = {}, producers, setInputs, setInputsFromSteps, setOutputs, readOnly}) {
  const [input, setInput] = useState('');
  const [source, setSource] = useState('');
  const [producer, setProducer] = useState('');
  const [output, setOutput] = useState('');
  const [type, setType] = useState('string');
  const remove = (map, key) => Object.fromEntries(Object.entries(map).filter(([name]) => name !== key));
  return <>
    <h4>Agent inputs</h4>
    {Object.entries(inputs).map(([key, ref]) => <div key={key} className="fluxor-outcome">
      <label>Run input for {key}<input value={ref} onChange={e => setInputs({...inputs, [key]: e.target.value})}/></label>
      {!readOnly && <button type="button" onClick={() => setInputs(remove(inputs, key))}>Remove input {key}</button>}
    </div>)}
    {Object.entries(inputsFromSteps).map(([key, ref]) => <div key={key} className="fluxor-outcome">
      <span>{key} ← {ref.step} / {ref.port}</span>
      {!readOnly && <button type="button" onClick={() => setInputsFromSteps(remove(inputsFromSteps, key))}>Remove input {key}</button>}
    </div>)}
    {!readOnly && <div className="fluxor-outcome">
      <label>Agent input name<input value={input} onChange={e => setInput(e.target.value)}/></label>
      <label>Input source<select aria-label="Input source" value={producer} onChange={e => {setProducer(e.target.value); setSource('');}}>
        <option value="">Run input</option>
        {Object.keys(producers).map(id => <option key={id} value={id}>{id}</option>)}
      </select></label>
      {producer ? <label>Step output<select aria-label="Step output" value={source} onChange={e => setSource(e.target.value)}>
        <option value="">Choose an output</option>
        {Object.entries(producers[producer] || {}).map(([port, kind]) => <option key={port} value={port}>{port} ({kind})</option>)}
      </select></label> : <label>Run input name<input value={source} onChange={e => setSource(e.target.value)}/></label>}
      <button type="button" disabled={!input.trim() || !source.trim() || Object.hasOwn(inputs, input.trim()) || Object.hasOwn(inputsFromSteps, input.trim())} onClick={() => {
        if (producer) setInputsFromSteps({...inputsFromSteps, [input.trim()]: {step: producer, port: source}});
        else setInputs({...inputs, [input.trim()]: source.trim()});
        setInput(''); setSource('');
      }}>Bind input</button>
    </div>}
    <h4>Task outputs</h4>
    {Object.entries(outputs).map(([key, value]) => <div key={key} className="fluxor-outcome">
      <label>Type for {key}<select value={value} onChange={e => setOutputs({...outputs, [key]: e.target.value})}>
        {types.map(t => <option key={t}>{t}</option>)}
      </select></label>
      {!readOnly && <button type="button" onClick={() => setOutputs(remove(outputs, key))}>Remove output {key}</button>}
    </div>)}
    {!readOnly && <div className="fluxor-outcome">
      <label>Output name<input value={output} onChange={e => setOutput(e.target.value)}/></label>
      <label>Output type<select aria-label="Output type" value={type} onChange={e => setType(e.target.value)}>
        {types.map(t => <option key={t}>{t}</option>)}
      </select></label>
      <button type="button" disabled={!output.trim() || Object.hasOwn(outputs, output.trim())} onClick={() => {
        setOutputs({...outputs, [output.trim()]: type}); setOutput('');
      }}>Add output</button>
    </div>}
  </>;
}
