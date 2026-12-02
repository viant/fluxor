import React, {useEffect, useRef, useState} from 'react';
import {parseDocument, stringify} from 'yaml';

function readWorkflow(text) {
  const document = parseDocument(text, {uniqueKeys: true, stringKeys: true});
  const problem = document.errors[0] || document.warnings[0];
  if (problem) throw problem;
  const value = document.toJS({maxAliasCount: 100});
  const record = entry => entry !== null && typeof entry === 'object' && !Array.isArray(entry);
  if (!record(value) || value.schemaVersion !== 1 || !record(value.tasks) || !record(value.steps) ||
      !Object.hasOwn(value.steps, value.start)) {
    throw new Error('Expected a version 1 workflow with tasks, steps and a starting step.');
  }
  const stringMap = map => record(map) && Object.values(map).every(item => typeof item === 'string');
  const portList = ports => Array.isArray(ports) && ports.every(port => record(port) && optionalText(port.step) && optionalText(port.port));
  const optionalText = text => text == null || typeof text === 'string';
  for (const [id, task] of Object.entries(value.tasks)) {
    if (!record(task) || !['human', 'ai', 'message', 'terminal'].includes(task.kind) ||
        (task.outcomes != null && !(Array.isArray(task.outcomes) && task.outcomes.every(item => typeof item === 'string'))) ||
        (task.outputs != null && !stringMap(task.outputs))) {
      throw new Error(`Task “${id}” has an invalid kind, outcome list or output declaration.`);
    }
  }
  for (const [id, step] of Object.entries(value.steps)) {
    if (!record(step) || typeof step.task !== 'string' || !Object.hasOwn(value.tasks, step.task)) {
      throw new Error(`Step “${id}” needs a declared task.`);
    }
    const edges = step.transitions ?? {};
    const actor = step.performer ?? {};
    const message = step.message ?? {};
    const files = message.attachments ?? [];
    if (!optionalText(step.failureOutcome) || !record(edges) || !Object.values(edges).every(edge => record(edge) && optionalText(edge.to) && optionalText(edge.businessState)) ||
        !record(actor) || ![actor.kind, actor.ref, actor.playbook].every(optionalText) ||
        !record(message) || ![message.recipient, message.body, message.deliveredOutcome].every(optionalText) ||
        !portList(files) || !portList(step.reviewAttachments ?? []) || !portList(step.inputAttachments ?? []) ||
        (step.inputs != null && !stringMap(step.inputs)) ||
        (step.inputsFromSteps != null && !(record(step.inputsFromSteps) && Object.values(step.inputsFromSteps).every(
          ref => record(ref) && typeof ref.step === 'string' && typeof ref.port === 'string')))) {
      throw new Error(`Step “${id}” has invalid bindings or transitions.`);
    }
  }
  // Workflow definitions pass through a JSON management API. Reject YAML-only
  // graphs that cannot be represented there (cyclic aliases and nonfinite numbers).
  JSON.stringify(value, (_key, item) => {
    if (typeof item === 'number' && !Number.isFinite(item)) throw new Error('Workflow numbers must be finite.');
    return item;
  });
  return value;
}

export default function WorkflowFiles({definition, onLoad, readOnly}) {
  const [error, setError] = useState('');
  const fileInput = useRef(null);
  const latest = useRef(0);
  useEffect(() => () => { latest.current++; }, [readOnly]);
  async function load(event) {
    const file = event.target.files[0];
    event.target.value = '';
    if (!file || readOnly) return;
    const sequence = ++latest.current;
    try {
      const next = readWorkflow(await file.text());
      if (sequence === latest.current) { onLoad(next); setError(''); }
    } catch (problem) {
      if (sequence === latest.current) setError(problem.message);
    }
  }
  function download() {
    const url = URL.createObjectURL(new Blob([stringify(definition, {lineWidth: 0})], {type: 'application/yaml'}));
    const link = document.createElement('a');
    link.href = url;
    link.download = 'workflow.yaml';
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  return <>
    {!readOnly && <>
      <input ref={fileInput} type="file" hidden accept=".yaml,.yml,application/yaml,text/yaml" aria-label="Workflow YAML file" onChange={load}/>
      <button type="button" onClick={() => fileInput.current?.click()}>Load YAML</button>
    </>}
    <button type="button" onClick={download}>Export YAML</button>
    {error && <span role="alert">{error}</span>}
  </>;
}
