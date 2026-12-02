import React, {useState} from 'react';
import {createRoot} from 'react-dom/client';
import {WorkflowBuilder, newWorkflow} from './index.jsx';
import './workflow.css';

function App() {
  const [definition, setDefinition] = useState(newWorkflow);
  return <WorkflowBuilder definition={definition} onChange={setDefinition}/>;
}
createRoot(document.getElementById('root')).render(<App/>);
