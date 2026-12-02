import React, {useMemo, useRef} from 'react';
import FluxorWindow from './FluxorWindow.jsx';
import metadata from './workflow-window.json';

export default function WorkflowWindow({toolbar, canvas, inspector, readOnly, newTask, reuseTask}) {
  const commands = useRef({});
  commands.current = {newTask, reuseTask};
  const services = useMemo(() => ({
    workflowAuthoring: {
      newTask: () => commands.current.newTask(),
      reuseTask: () => commands.current.reuseTask(),
    },
  }), []);
  const bundle = useMemo(() => {
    if (!readOnly) return metadata;
    const variant = metadata.variants.shared;
    const spec = variant.window;
    const content = spec.view.content;
    const containers = content.containers.filter(item => item.id !== 'task-actions');
    const window = {...spec, view: {...spec.view, content: {...content, containers}}};
    return {...metadata, variants: {shared: {...variant, window}}};
  }, [readOnly]);
  return <section className="fluxor-builder" aria-label="Workflow builder">
    <FluxorWindow uri="window://fluxor/workflow-builder" bundle={bundle} services={services} slots={{toolbar, canvas, inspector}}/>
  </section>;
}
