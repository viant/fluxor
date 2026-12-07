import './taskView.css';
import React from 'react';
import {WorkflowAssignment} from './WorkflowInbox.jsx';

function AssignmentView(props) {
  return <section className="fluxor-inbox fluxor-task" aria-label="Workflow assignment">
    <WorkflowAssignment {...props}/>
  </section>;
}

export default [{
  id: 'fluxor',
  label: 'Workflow tasks',
  endpoint: '/v1/workflow/mcp',
  resourceUri: 'ui://fluxor/assignments/v1',
  countTool: 'workflow_count_assignments',
  listTool: 'workflow_list_assignments',
  viewTools: ['workflow_get_assignment', 'workflow_get_step_run', 'workflow_respond'],
  views: {'fluxor.assignment': AssignmentView},
}];
