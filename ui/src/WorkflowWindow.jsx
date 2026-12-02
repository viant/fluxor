import React, {createContext, useCallback, useContext, useMemo, useRef} from 'react';
import {ResourceWindow} from 'forge/resource-window';
import {useSetting} from 'forge/settings';
import 'forge/packs/blueprint';
import metadata from './workflow-window.json';

const uri = 'window://fluxor/workflow-builder';
const BuilderSlots = createContext({});
function Slot({name}) {
  return useContext(BuilderSlots)[name] ?? null;
}

export default function WorkflowWindow({toolbar, canvas, inspector, readOnly, newTask, reuseTask}) {
  const {services} = useSetting();
  const commands = useRef({});
  commands.current = {newTask, reuseTask};
  const loadResource = useCallback(requested => {
    if (requested !== uri) throw new Error('Unknown Fluxor window.');
    const variant = metadata.variants.shared;
    const spec = variant.window;
    const content = spec.view.content;
    const containers = readOnly ? content.containers.filter(item => item.id !== 'task-actions') : content.containers;
    const window = {...spec, actions: {...spec.actions}, view: {...spec.view, content: {...content, containers}}};
    return {...metadata, variants: {shared: {...variant, window}}};
  }, [readOnly]);
  const hostServices = useMemo(() => ({
    ...services,
    workflowAuthoring: {
      newTask: () => commands.current.newTask(),
      reuseTask: () => commands.current.reuseTask(),
    },
    hostWindow: {...services?.hostWindow, loadResource, renderSlot: name => <Slot name={name}/>},
  }), [services, loadResource]);
  return <section className="fluxor-builder" aria-label="Workflow builder">
    <BuilderSlots.Provider value={{toolbar, canvas, inspector}}>
      <ResourceWindow uri={uri} hostServices={hostServices}/>
    </BuilderSlots.Provider>
  </section>;
}
