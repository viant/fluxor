import React, {useMemo, useState} from 'react';
import AgentPorts, {referenceTypes} from './AgentPorts.jsx';
import WorkflowWindow from './WorkflowWindow.jsx';
import WorkflowFiles from './WorkflowFiles.jsx';
import WorkflowCanvas from './WorkflowCanvas.jsx';
import {positions, placeTask, precedingSteps} from './graph.js';

export default function WorkflowBuilder({definition: doc, onChange, readOnly = false}) {
  const [selection, select] = useState('');
  const [mode, setMode] = useState('');
  const [name, setName] = useState('');
  const [kind, setKind] = useState('human');
  const [libraryTask, setLibraryTask] = useState('');
  const [outcome, setOutcome] = useState('');
  const [error, setError] = useState('');
  const points = useMemo(() => positions(doc || {}), [doc]);
  if (!doc?.steps || !doc?.tasks) return <p role="alert">A workflow definition needs tasks and steps.</p>;
  const steps = Object.keys(doc.steps);
  const selected = Object.hasOwn(doc.steps, selection) ? selection : doc.start;
  const step = doc.steps[selected];
  const task = doc.tasks[step?.task];
  const change = next => { if (!readOnly) onChange(next); };
  const update = patch => change({...doc, steps: {...doc.steps, [selected]: {...step, ...patch}}});
  const portField = {human: 'reviewAttachments', ai: 'inputAttachments'}[task?.kind];
  const ports = (portField ? step[portField] : step?.message?.attachments) || [];
  const updatePorts = attachments => update(portField ? {[portField]: attachments} : {message: {...step.message, attachments}});
  const editPort = (index, patch) => updatePorts(ports.map((port, i) => i === index ? {...port, ...patch} : port));
  const choose = id => { select(id); setOutcome(''); setError(''); };
  const close = () => { setMode(''); setName(''); setError(''); };
  function add(event) {
    event.preventDefault();
    const id = name.trim();
    let next = doc;
    let ref = libraryTask;
    if (mode === 'new') {
      if (!id || Object.hasOwn(doc.tasks, id)) {setError('Enter an unused task ID.'); return;}
      ref = id;
      next = {...doc, tasks: {...doc.tasks, [id]: kind === 'terminal' ? {kind} : {kind, outcomes: ['done']}}};
    }
    if (!Object.hasOwn(next.tasks, ref)) {setError('Choose a reusable task.'); return;}
    const added = placeTask(next, ref);
    change(added.doc); choose(added.id); close();
  }
  function addOutcome() {
    const value = outcome.trim();
    if (!value || task.outcomes?.includes(value)) {setError('Enter an unused outcome name.'); return;}
    change({...doc, tasks: {...doc.tasks, [step.task]: {...task, outcomes: [...(task.outcomes || []), value]}}});
    setError(''); setOutcome('');
  }
  function removeOutcome(label) {
    const nextSteps = {...doc.steps};
    for (const [id, placement] of Object.entries(doc.steps)) {
      if (placement.task !== step.task) continue;
      const updated = {...placement};
      if (Object.hasOwn(placement.transitions || {}, label)) {
        updated.transitions = {...placement.transitions};
        delete updated.transitions[label];
      }
      if (placement.failureOutcome === label) delete updated.failureOutcome;
      if (placement.message?.deliveredOutcome === label) {
        updated.message = {...placement.message};
        delete updated.message.deliveredOutcome;
      }
      nextSteps[id] = updated;
    }
    change({...doc, steps: nextSteps, tasks: {...doc.tasks, [step.task]: {...task, outcomes: task.outcomes.filter(o => o !== label)}}});
  }
  function edge(label, patch) {
    update({transitions: {...step.transitions, [label]: {...step.transitions?.[label], ...patch}}});
  }
  function move(id, x, y) {
    change({...doc, layout: {...doc.layout, steps: {...doc.layout?.steps, [id]: {x: Math.max(8, Math.round(x)), y: Math.max(8, Math.round(y))}}}});
  }
  const preceding = precedingSteps(doc, selected);
  const producers = Object.create(null);
  for (const id of preceding) {
    const outputs = doc.tasks[doc.steps[id].task]?.outputs || {};
    const inline = Object.entries(outputs).filter(([, kind]) => !referenceTypes.includes(kind));
    if (inline.length) producers[id] = Object.fromEntries(inline);
  }
  const incoming = Object.values(doc.steps).some(s => Object.values(s.transitions || {}).some(e => e?.to === selected));
  function removeStep() {
    const nextSteps = {...doc.steps};
    delete nextSteps[selected];
    const next = {...doc, steps: nextSteps};
    if (doc.layout?.steps) {
      const coords = {...doc.layout.steps};
      delete coords[selected];
      next.layout = {...doc.layout, steps: coords};
    }
    change(next); choose(doc.start);
  }

  const toolbar = <>
    <div className="fluxor-toolbar">
      <WorkflowFiles definition={doc} readOnly={readOnly} onLoad={next => { change(next); choose(next.start); close(); }}/>
      <label>Starting step <select aria-label="Starting step" value={doc.start || ''} disabled={readOnly} onChange={e => change({...doc, start: e.target.value})}>
        {steps.map(id => <option key={id}>{id}</option>)}
      </select></label>

    </div>
    {mode && !readOnly && <div className="fluxor-add" role="group" aria-label="New step">
      {mode === 'new' ? <><label>Task ID <input value={name} onChange={e => setName(e.target.value)}/></label>
        <label>Task kind <select aria-label="Task kind" value={kind} onChange={e => setKind(e.target.value)}>
          {['human', 'ai', 'message', 'terminal'].map(k => <option key={k}>{k}</option>)}
        </select></label></> : <label>Reusable task <select aria-label="Reusable task" value={libraryTask} onChange={e => setLibraryTask(e.target.value)}>
          {Object.keys(doc.tasks).map(id => <option key={id}>{id}</option>)}
        </select></label>}
      <button type="button" onClick={add}>Place step</button><button type="button" onClick={close}>Cancel</button>
    </div>}
    {error && <p role="alert">{error}</p>}
  </>;
  const canvas = <WorkflowCanvas doc={doc} points={points} selected={selected} onSelect={choose} onMove={move} readOnly={readOnly}/>;
  const inspector = step && task && <fieldset className="fluxor-inspector" disabled={readOnly}>
        <legend>{selected}</legend>
        <p>Task <strong>{step.task}</strong></p>
        {task.kind === 'message' && <>
          <label>Recipient account user<input value={step.message?.recipient || ''} onChange={e => update({message: {...step.message, recipient: e.target.value}})}/></label>
          <label>Message body<textarea value={step.message?.body || ''} onChange={e => update({message: {...step.message, body: e.target.value}})}/></label>
          <label>Outcome after delivery<select aria-label="Outcome after delivery" value={step.message?.deliveredOutcome || ''} onChange={e => update({message: {...step.message, deliveredOutcome: e.target.value}})}>
            <option value="">{task.outcomes?.length === 1 ? task.outcomes[0] : 'Choose an outcome'}</option>
            {(task.outcomes || []).map(label => <option key={label}>{label}</option>)}
          </select></label>
        </>}
        {(portField || task.kind === 'message') && <>
          {portField && <h4>{task.kind === 'ai' ? 'Files for agent' : 'Files to review'}</h4>}
          {ports.map((port, index) => <div key={index} className="fluxor-outcome">
            <label>Attachment source<select aria-label={`Attachment source ${index + 1}`} value={port.step || ''} onChange={e => editPort(index, {step: e.target.value})}>
              <option value="">Run inputs</option>{(portField ? preceding : steps).map(id => <option key={id} value={id}>{id}</option>)}
            </select></label>
            <label>Attachment port<input value={port.port || ''} onChange={e => editPort(index, {port: e.target.value})}/></label>
            {!readOnly && <button type="button" onClick={() => updatePorts(ports.filter((_, i) => i !== index))}>Remove attachment port</button>}
          </div>)}
          {!readOnly && <button type="button" onClick={() => updatePorts([...ports, {port: ''}])}>Add attachment port</button>}
        </>}
        {task.kind === 'human' && <label>Assign to <select aria-label="Assign to" value={step.performer?.kind || 'role'} onChange={e => update({performer: {...step.performer, kind: e.target.value, ref: ''}})}>
          {['user', 'role', 'group'].map(k => <option key={k}>{k}</option>)}
        </select></label>}
        {['human','ai'].includes(task.kind) && <label>{task.kind === 'ai' ? 'Agent reference' : 'Assignee reference'}
          <input value={step.performer?.ref || ''} onChange={e => update({performer: {kind: task.kind === 'ai' ? 'agent' : 'role', ...step.performer, ref: e.target.value}})}/>
        </label>}
        {task.kind === 'human' && <label>Review timeout (seconds) <input type="number" min="1" step="1" value={step.timeoutSeconds || ''}
          onChange={e => update({timeoutSeconds: e.target.value === '' ? undefined : Number(e.target.value)})}/></label>}
        {task.kind === 'ai' && <label>Playbook reference <input value={step.performer?.playbook || ''} onChange={e => update({performer: {...step.performer, playbook: e.target.value}})}/></label>}
        {task.kind === 'ai' && <label>On agent failure<select aria-label="On agent failure" value={step.failureOutcome || ''} onChange={e => update({failureOutcome: e.target.value || undefined})}>
          <option value="">Fail workflow</option>{(task.outcomes || []).map(value => <option key={value}>{value}</option>)}
        </select></label>}
        {task.kind === 'ai' && <AgentPorts key={selected} readOnly={readOnly} inputs={step.inputs} outputs={task.outputs}
          inputsFromSteps={step.inputsFromSteps} producers={producers} setInputsFromSteps={inputsFromSteps => update({inputsFromSteps})}
          setInputs={inputs => update({inputs})}
          setOutputs={outputs => change({...doc, tasks: {...doc.tasks, [step.task]: {...task, outputs}}})}/>}
        {task.kind !== 'terminal' && <><label>Maximum visits <input type="number" min="0" value={step.maxVisits ?? ''} onChange={e => update({maxVisits: Number(e.target.value)})}/></label>
          <h4>Outcomes</h4>
          {(task.outcomes || []).map(label => <div key={label} className="fluxor-outcome">
            <strong>{label}</strong><label>Next step for {label}<select aria-label={`Next step for ${label}`} value={step.transitions?.[label]?.to || ''} onChange={e => edge(label, {to: e.target.value})}>
              <option value="">Choose a step</option>{steps.map(id => <option key={id}>{id}</option>)}
            </select></label>
            <label>Business state for {label}<input value={step.transitions?.[label]?.businessState || ''} onChange={e => edge(label, {businessState: e.target.value})}/></label>
            {!readOnly && <button type="button" onClick={() => removeOutcome(label)}>Remove outcome {label}</button>}
          </div>)}
          {!readOnly && <div className="fluxor-outcome"><label>New task outcome<input value={outcome} onChange={e => setOutcome(e.target.value)}/></label>
            <button type="button" onClick={addOutcome}>Add outcome</button></div>}</>}
        {!readOnly && <button type="button" disabled={selected === doc.start || incoming} onClick={removeStep}
          title={selected === doc.start || incoming ? 'Choose another starting step and redirect incoming transitions before removal.' : undefined}>Remove step</button>}
      </fieldset>;

  return <WorkflowWindow toolbar={toolbar} canvas={canvas} inspector={inspector} readOnly={readOnly}
    newTask={() => {close(); setMode('new');}}
    reuseTask={() => {close(); setLibraryTask(Object.keys(doc.tasks)[0] || ''); setMode('reuse');}}/>;
}
