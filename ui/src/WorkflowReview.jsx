import React from 'react';

function webLink(file) {
  if (file.kind !== 'link') return false;
  try {
    return ['https:', 'http:'].includes(new URL(file.target).protocol);
  } catch {
    return false;
  }
}

export default function WorkflowReview({task, legend, disabled, onChoose, openReference, children}) {
  return <fieldset disabled={disabled}>
    <legend>{legend}</legend>
    <WorkflowReferences references={task.references} openReference={openReference} label="Files to review"/>
    {task.reviewIncomplete && <p role="status">A required review item is unavailable.</p>}
    {children}
    {task.outcomes?.map(outcome => <button type="button" key={outcome}
      disabled={task.reviewIncomplete} onClick={() => onChoose(outcome)}>{outcome}</button>)}
  </fieldset>;
}

export function WorkflowReferences({references, openReference, label}) {
  if (!references?.length) return null;
  return <ul aria-label={label}>{references.map(file => <li key={file.bindingId}>
    {openReference ? <button type="button" onClick={() => openReference(file)}>{file.target}</button>
      : webLink(file) ? <a href={file.target} target="_blank" rel="noreferrer">{file.target}</a> : file.target}
    {file.revision && <> · revision {file.revision}</>}
  </li>)}</ul>;
}
