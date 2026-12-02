export const width = 174;
export const height = 62;

export function newWorkflow() {
  return {schemaVersion: 1, start: 'finish', tasks: {finish: {kind: 'terminal'}}, steps: {finish: {task: 'finish'}}};
}

// Place each step on its earliest reachable level. Cycles and unconnected drafts
// remain selectable. Saved coordinates override the automatic layout.
export function positions(doc) {
  const steps = doc.steps || {};
  const depths = new Map();
  const pending = Object.hasOwn(steps, doc.start) ? [doc.start] : [];
  if (pending.length) depths.set(doc.start, 0);
  for (let i = 0; i < pending.length; i++) {
    const id = pending[i];
    for (const edge of Object.values(steps[id]?.transitions || {})) {
      if (edge && Object.hasOwn(steps, edge.to) && !depths.has(edge.to)) {
        depths.set(edge.to, depths.get(id) + 1);
        pending.push(edge.to);
      }
    }
  }
  const counts = new Map();
  const result = new Map();
  for (const id of Object.keys(steps)) {
    const depth = depths.get(id) || 0;
    const index = counts.get(depth) || 0;
    counts.set(depth, index + 1);
    const saved = doc.layout?.steps?.[id];
    result.set(id, Number.isFinite(saved?.x) && Number.isFinite(saved?.y)
      ? {x: saved.x, y: saved.y}
      : {x: 24 + depth * 260, y: 28 + index * 104});
  }
  return result;
}

export function nextID(base, existing) {
  let id = base;
  for (let suffix = 2; Object.hasOwn(existing, id); suffix++) id = base + '-' + suffix;
  return id;
}

export function placeTask(doc, taskID) {
  const kind = doc.tasks[taskID].kind;
  const id = nextID(taskID, doc.steps);
  const step = {task: taskID};
  if (kind === 'human') step.performer = {kind: 'role', ref: ''};
  if (kind === 'ai') step.performer = {kind: 'agent', ref: ''};
  return {id, doc: {...doc, steps: {...doc.steps, [id]: step}}};
}

// An output is available on entry only when every route to the consumer visits its producer.
export function precedingSteps(doc, consumer) {
  function bypasses(producer) {
    const pending = [doc.start];
    const source = doc.steps[producer];
    if (source.failureOutcome) pending.push(source.transitions?.[source.failureOutcome]?.to);
    const seen = new Set([producer]);
    while (pending.length) {
      const id = pending.pop();
      if (seen.has(id)) continue;
      if (id === consumer) return true;
      seen.add(id);
      for (const edge of Object.values(doc.steps[id]?.transitions || {})) pending.push(edge?.to);
    }
    return false;
  }
  return Object.keys(doc.steps).filter(id => id !== consumer && !bypasses(id));
}
