import React from 'react';

export default function DecisionAttachments({rows, onChange}) {
  function edit(id, fields) {
    onChange(rows.map(row => row.id === id ? {...row, ...fields} : row));
  }
  function add() {
    onChange([...rows, {id: crypto.randomUUID(), kind: 'attachment', port: '', target: '', revision: '', visibility: 'private'}]);
  }
  return <div className="fluxor-decision-files">
    {rows.map(({id, kind, port, target, revision, visibility}, index) =>
      <fieldset key={id}>
        <legend>Decision reference {index + 1}</legend>
        <label>Output port <input required value={port} onChange={e => edit(id, {port: e.target.value})}/></label>
        <label>Kind <select aria-label="Kind" value={kind} onChange={e => edit(id, {kind: e.target.value, revision: ''})}>
          <option value="attachment">Attachment</option><option value="document">Document</option><option value="link">Link</option>
        </select></label>
        <label>Target <input required value={target} onChange={e => edit(id, {target: e.target.value})}/></label>
        {kind !== 'link' && <label>Revision <input value={revision} onChange={e => edit(id, {revision: e.target.value})}/></label>}
        <label>Visibility <select aria-label="Visibility" value={visibility} onChange={e => edit(id, {visibility: e.target.value})}>
          <option value="private">Private</option><option value="public">Public</option>
        </select></label>
        <button type="button" onClick={() => onChange(rows.filter(row => row.id !== id))}>Remove reference</button>
      </fieldset>)}
    <button type="button" onClick={add}>Attach reference</button>
  </div>;
}
