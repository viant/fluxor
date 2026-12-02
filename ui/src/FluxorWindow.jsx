import React, {createContext, useCallback, useContext, useMemo} from 'react';
import {ResourceWindow} from 'forge/resource-window';
import {useSetting} from 'forge/settings';
import 'forge/packs/blueprint';

const Slots = createContext({});
function Slot({name}) {
  return useContext(Slots)[name] ?? null;
}

export default function FluxorWindow({uri, bundle, slots, services}) {
  const settings = useSetting();
  const loadResource = useCallback(requested => {
    if (requested !== uri) throw new Error('Unknown Fluxor window.');
    const variant = bundle.variants.shared;
    const spec = variant.window;
    return {...bundle, variants: {shared: {...variant, window: {...spec, actions: {...spec.actions}}}}};
  }, [uri, bundle]);
  const hostServices = useMemo(() => ({
    ...settings.services, ...services,
    hostWindow: {...settings.services?.hostWindow, loadResource, renderSlot: name => <Slot name={name}/>},
  }), [settings.services, services, loadResource]);
  return <Slots.Provider value={slots}><ResourceWindow uri={uri} hostServices={hostServices}/></Slots.Provider>;
}
