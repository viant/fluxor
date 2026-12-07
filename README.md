# Fluxor

Fluxor is an embeddable Go workflow engine. AI Studio authors and publishes workflow definitions. Fluxor runs them and stores their state in SQLite or MySQL.

## Durable workflow storage

Initialize an empty SQLite or MySQL 8 database with [Fluxor’s execution schema](schema/workflow.sql). Fluxor embeds this file as `schema.Workflow`. Studio preview, Datly transcription and the Endly suites all use it. Open the durable engine with `fluxor.Open(ctx, db, host)`, where `host` resolves published definitions and authorizes run and artifact reads. Close the service before closing the SQL pool. For SQLite, enable foreign keys on each connection. Use UTC for database sessions.

Call `workflow_start` with `expectedRevision`, `expectedFingerprint`, or both to require an exact published workflow. A stale pin returns MCP conflict `-32009` before creating the run. An identical retry with the same start key returns the original run and its pin, including after a new revision becomes active.

A worker can call `service.WorkNext(ctx, ttl)` to poll the shared queue or `service.WorkDispatch(ctx, scopeID, dispatchID, ttl)` for a serverless notification. For a human step, Fluxor opens the declared user, role or group assignment and puts the run into the waiting state. A terminal step completes the run. Each change commits with its dispatch receipt and history event.

Set **Review timeout (seconds)** on a human step, or set `timeoutSeconds` in its YAML. Leaving it empty allows an indefinite wait. The database clock starts the deadline when the assignment opens. Late decisions are rejected immediately. The next polling worker closes the expired assignment and visit, marks the run failed, and records a single `task_expired` event. A serverless host using targeted dispatch notifications should also invoke `WorkNext` periodically to settle elapsed deadlines. Reviewers can see the deadline in the inbox and find the task under **Expired**.

For a message step, configure the recipient account user, body and delivery outcome in the builder. An attachment port selects run inputs or outputs from the latest completed visit of a named step. Fluxor pins the ordered file bindings and their revision fingerprints when it queues the message. Before a first send, it verifies those identities and checks current sender and recipient access. The host implements `workflow.MessageChannel` with a receipt lookup and an idempotent send keyed by the dispatch ID. A replacement worker looks up the receipt before sending. Studio previews use a disposable mailbox. If delivery would exceed the destination step’s visit limit, the worker cancels that dispatch before sending, closes the run as failed, and records a `message_visit_limit` event. Earlier deliveries retain their receipts.

A host admitting an AI step supplies the exact agent revision and optional playbook revision and SHA-256 in `workflow.Revision.Executors`, keyed by step ID. Fluxor records these selections at admission and on the corresponding visit.

An AI step can bind a run input by name or consume a typed output from an earlier step. For example, `inputsFromSteps: {draft: {step: prepare, port: summary}}` passes the `prepare` step’s `summary` output to the consuming agent as `draft`. Every route to the consuming step must pass through the producer. Fluxor pins the value and producing visit when it queues the consumer. The host implements `workflow.AgentInputAuthority` to authorize that private value for the pinned executor on each dispatch.

An AI task can declare an output port as `document`, `attachment`, or `link`. For example, with `outputs: {draft: document}`, the executor returns `{"outputs":{"draft":{"target":"doc://design/brief","revision":"7"}}}` alongside its outcome and execution IDs. The host implements `workflow.AgentAttachmentAuthority` to authorize the pinned executor to attach the revision and to supply its digest, owner and policy. Visibility defaults to private. A human step can select this document with `reviewAttachments: [{step: prepare, port: draft}]`. An external link carries its URL without a revision or digest.

An AI step selects files with `inputAttachments: [{port: evidence}, {step: prepare, port: draft}]`. Each port contributes its references in ordinal order. Fluxor pins their binding, value and revision identities when it queues the step. Before each executor lookup or submission it checks current access for both the initiator and the subject returned by the host’s `workflow.AgentAttachmentPrincipal`. The executor receives the complete selection in `AgentExecution.Attachments`. If any selected file becomes inaccessible or changes identity, the dispatch stops before the executor call. If a reached step requires a file or JSON input that its immutable source omitted, Fluxor closes the visit and run as failed and records an `input_missing` event. A later change to file permissions can still be retried against the original binding.



Use `workflow_list_runs` to page through visible runs in the current workspace. It accepts an optional workflow URI and execution status. Use `workflow_get_run` to read the details of a selected run.

For an inbox badge, call `workflow_count_assignments` with an empty argument object. It returns the active task count after checking the caller’s current account, memberships and task policies. The optional `status` filter also supports `completed`, `cancelled` and `expired`.

For an opt-in Agently bell, point the UI build variable `AGENTLY_TASK_PROVIDERS` at the absolute path of [the Fluxor provider](ui/src/taskProviders.jsx). Mount the authenticated workflow MCP server at `/v1/workflow/mcp`. Its private JSON resource `ui://fluxor/assignments/v1` describes how to display active assignments. The installed provider binds that resource to the same review form used by the inbox. The host still authorizes every read and decision.

A client can list its assignments with `workflow_list_assignments` and inspect the pinned outcomes with `workflow_get_assignment`. To submit an outcome, call `workflow_respond` with the task ID, review hash, expected step version and a request key. The host supplies direct human-interaction evidence through `HumanDecisionAuthority`. The decision, output attachments, successor visit and dispatch commit together. Repeat the same request to retrieve its receipt.

On an AI step, **On agent failure** selects a declared outcome for a confirmed executor failure. For example, setting `failureOutcome: needsReview` routes the run to the human review step on that edge. The attempt and AI visit retain their failed status and the attempt records the executor’s error code. The failure produces no outputs. Leave the field empty to end the run on failure. **Simulate agent failure** exercises this path in Studio’s local test.

On a human step, **Files to review** selects run attachment ports or output ports from earlier steps. Opening the task records each selected file’s identity and revision in the task-opened event. Assignment details show the references visible to the current reviewer. A decision requires access to every selected item and the same reviewed identities after a restart. To exercise this in a Studio preview, include a sample in the test parameters, for example `{"files":[{"port":"brief","name":"brief.pdf","revision":"r7","content":"draft seven"}]}`. Preview creates a disposable reference for that sample.

Start and decision requests accept `kind` on each reference. A managed `document` or `attachment` requires the host to supply the revision and SHA-256. A `link` records the authorized URL. Reviewing a link identifies the address that was shown. Hosts classify references in `AdmittedAttachment.Kind`, which defaults to `attachment` for existing file providers.

AI Studio’s **Test locally** tab runs a selected saved workflow in a disposable SQLite database. It displays the visited steps and lets the author try each available human outcome. The Studio test method also accepts a scenario such as `{"decisions":[{"step":"review","outcome":"approve"}]}`. Omitting decisions stops the preview at the first human wait.

In **Test locally**, choose **Add sample file** on a human decision to exercise its output port. A managed sample takes a name, revision and content. A link takes a URL. The test result shows each completed review’s files and the references delivered with each message. A scripted decision accepts the same samples, for example `{"step":"draft","outcome":"submit","files":[{"kind":"document","port":"brief","name":"brief.txt","revision":"8","content":"Amended draft"}]}`.

## Workflow inbox

Embed `WorkflowInbox` from `fluxor-ui` in a host authenticated as the reviewer. Its `callTool(name, args)` prop returns the runtime MCP result’s `structuredContent` and throws on error. Preserve the MCP error code on `error.code` so a revoked or superseded review refreshes from the server. Mount it with a React key that changes with the authenticated account and workspace. The inbox pages active and historical tasks, loads the selected review materials and records an outcome with the reviewed hash and step version. Use **Attach reference** to include a managed document, file or link on a decision. Set its output port and visibility, and enter a revision to select an exact version. A retry after a lost response sends the same request key and attachments. A host that already lists notifications can embed `WorkflowAssignment` with `taskID`, `callTool` and `onDecision(receipt)` to open one task directly. Pass `openReference(reference)` to open a versioned document or file through the host’s artifact service.

The **Runs** view lists authorized workflow runs by status. Open a run to see its pinned definition revision, business state and visible files. For a running or waiting workflow, `workflow_get_run` also returns `currentVisit` when the step-history authority grants access. The visit ID opens `workflow_get_step_run`. Completed, failed and cancelled runs omit the current visit.

Use `workflow_get_step_run` with the `runId` and `visitId` from an assignment or decision receipt to inspect one visit. The host implements `workflow.StepHistoryAuthority` to authorize the visit and separately grant access to its decision outcome and note. Fluxor also checks current run access and filters each visit-bound reference through its artifact policy. The reviewer inbox opens this read from **Visit history** on a completed task. Hosts without a history authority return the same result as an unknown visit.

Use `workflow_cancel` with `runId` and `expectedVersion` from the latest run read. The host grants the operation through `workflow.CancellationAuthority`. Cancellation closes pending tasks and visits, fences leased workers, and records one event at the new run version. Retrying the same version returns the committed receipt. Its `reconcile` list identifies previously claimed message or agent dispatches that may have reached their provider. Use those dispatch IDs with the provider to establish the external outcome. Fluxor stops issuing those dispatches and preserves their existing receipts and execution IDs.

## Workflow builder

AI Studio embeds `WorkflowBuilder` from `fluxor-ui`. The standalone editor uses the same component. Forge renders the task actions and split-pane layout from the [builder window definition](ui/src/workflow-window.json). Fluxor supplies the graph canvas and step editing controls.

From `ui`, run `npm ci` and `npm run dev` to open the editor. **Load YAML** opens a version 1 workflow from a local `.yaml` or `.yml` file. **Export YAML** downloads the current graph, including its task bindings, transitions and layout. A file import edits the current draft. AI Studio saves the draft through its existing management action.

Run `endly -r=ui` from `e2e` to build the editor and run its Chromium tests. On macOS the suite opens Google Chrome by default. Set `CHROME_BIN` to the Chrome or Chromium executable on other systems or to override the default. The suite starts headless Chromium with a temporary browser profile. Its review case builds a workflow from an empty editor, exports it, and starts that exact definition on the Fluxor runtime over MCP. It replaces the host, submits a human decision through the browser, retries a lost response, then runs a fresh worker to completion. The case compares the admitted fingerprint with the export and verifies the terminal state, decision count and drained queue through an independent SQL connection. The YAML case compares the downloaded file with the expected workflow and reopens it in the editor.

## Durable workflow end-to-end tests

Use the Endly CLI with nested workflow URL loading and direct CDP support (tested with [92c736bb](https://github.com/viant/endly/commit/92c736bbc08762b4303372007a3083b29fb72b55)), Go, Docker, Node.js 22, npm, OpenSSL and Chrome or Chromium. From the Fluxor project root, run

```sh
cd e2e
endly
```

Endly loads [run.yaml](e2e/run.yaml) by default. It transcribes the workflow DQL, builds the host, starts a disposable Docker MySQL 8 instance on a loopback port, and runs the runtime and headless browser suites. The browser cases use isolated SQLite databases. Endly resolves project paths from the working directory and keeps each run’s files under `.cache/e2e`.

For a narrower run, use these commands from `e2e`.

| Scope | Command |
| --- | --- |
| Transcription only | `endly -r=rule` |
| Headless browser only | `endly -r=ui` |
| Full suite with SQLite instead of Docker | `endly driver=sqlite` |
| Review rework on SQLite without rebuilding the UI or transcribing | `endly -selector-mode=path -i=test_run_review_rework -t=allocate,build,agent,mailbox,sqlite,database,sqliteInventory,sqliteConstraints,hydrate,test driver=sqlite` |

Both runtime database targets apply `schema/workflow.sql`, verify the table inventory and check for unwanted CHECK constraints. Endly expands the regression template for each numbered folder under `regression/cases` and `regression/ui`. Each case owns its `test.yaml`. DSUnit hydrates runtime cases from their `dbsetup/fluxor` fixtures. The runtime cases exercise the MCP host and check committed rows through an independent database connection. The human-dispatch case starts a review via MCP, delivers the notification to two fresh worker processes and verifies that the inbox contains one assignment. The rework case follows review → edit → review, rejects a second edit beyond the visit limit and approves the same pending task. It verifies all three decisions and their reviewed versions in SQL.

The named-user, group and role cases use two interactive reviewer identities and the same subject in a second account. They change the fixture directory while a review is open, then check inbox visibility, decision access and the recorded actor. The role case races two authorized reviewers over HTTP. The headless group case leaves a review open across membership removal and completes it through the remaining member’s inbox.

The document rework case starts with a private document, a private PDF and a public link. After a host restart, the reviewer requests changes to revision 7 and approves revision 8. The case reopens both decisions and checks that the recipient gets only the approved document and link, once, after a lost delivery acknowledgement.

The agent file handoff case edits an AI step in headless Chromium and exports it to YAML. The runtime admits those exact definition bytes after YAML-to-JSON conversion. A worker sends a document revision, a PDF and a link to the fixture executor, loses the acknowledgment, and resumes in a fresh process. The case checks the submitted references, a single submission, the persisted terminal state and the admitted definition hash. The SQLite and Docker MySQL process suites use the same execution checks.


## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Getting Started](#getting-started)
- [Defining Workflows](#defining-workflows)
- [Custom Actions](#custom-actions)
- [Executors](#executors)
- [Task Allocation](#task-allocation)
- [Advanced Features](#advanced-features)
- [Optional Task Approval & Policy Layer](#optional-task-approval--policy-layer)
- [Contributing](#contributing)
- [License](#license)

## Overview

Fluxor is designed to provide a flexible, extensible workflow engine that can be integrated into any Go application. It supports:

- Complex workflow definitions with nested tasks
- Task dependencies and conditional execution
- Custom actions and executors
- State management and persistence
- Pausable and resumable workflows
- Dynamic task allocation

## Key Features

- **Declarative Workflow Definitions**: Define workflows in YAML or JSON
- **Task Dependencies**: Specify dependencies between tasks to control execution order
- **Custom Actions**: Create and register custom actions to extend the engine
- **State Management**: Track workflow state and execution history
- **Concurrency Control**: Control the level of parallelism in workflow execution
- **Extensible Architecture**: Easily extend the engine with custom components
- **Optional Human Approval**: Pause selected tasks until a human (or custom logic) approves them
- **Ad-hoc Execution**: Run a single task or sub-pipeline on demand for quick streaming, tests, debugging or manual reruns without launching the full workflow

## Architecture

Fluxor consists of the following main components:

- **Workflow Model**: Defines the structure of workflows, tasks, and transitions
- **Process Engine**: Manages the lifecycle of workflow processes
- **Task Executor**: Executes individual tasks within a workflow
- **Task Allocator**: Allocates tasks to execution workers
- **Persistence Layer**: Stores workflow definitions and execution state
- **Extension System**: Allows for custom actions and executors

### Component Diagram

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Workflow      │    │      Task       │    │   Extension     │
│   Definition    │───▶│    Allocator    │───▶│     System      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                              │                        │
                              ▼                        ▼
                       ┌─────────────────┐    ┌─────────────────┐
                       │     Process     │    │      Task       │
                       │     Engine      │◀───│     Executor    │
                       └─────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌─────────────────┐
                       │   Persistence   │
                       │      Layer      │
                       └─────────────────┘

                              │ (approval request)
                              ▼
                       ┌─────────────────┐
                       │  Approval Queue │
                       └────────┬────────┘
                                │ consume
                                ▼
                       ┌─────────────────┐
                       │  Approval       │
                       │   Service       │
                       └─────────────────┘
```

The Approval components are initialised only when the **optional policy layer** (see below) is enabled.

## Getting Started

### Installation

```bash
go get github.com/viant/fluxor
```

### Basic Usage

```go
package main

import (
	"context"
	"fmt"
	"github.com/viant/fluxor"
	"time"
)

func main() {
	err := runIt()
	if err != nil {
		panic(err)
	}
}

func runIt() error {
	srv := fluxor.New()
	runtime := srv.Runtime()
	ctx := context.Background()
	workflow, err := runtime.LoadWorkflow(ctx, "parent.yaml")
	if err != nil {
		return err
	}
	_ = runtime.Start(ctx)
	process, wait, err := runtime.StartProcess(ctx, workflow, map[string]interface{}{})
	if err != nil {
		return err
	}
	output, err := wait(ctx, time.Minute)
	if err != nil {
		return err
	}
	fmt.Printf("output: %+v\n", output)
	return nil
}
```


## Defining Workflows

Fluxor workflows are defined in YAML or JSON. Here's a simple example:

```yaml
init:
  i: 0

pipeline:
  start:
    action: printer:print
    input:
      message: 'Parent started'
  loop:
    inc:
      action: nop:nop
      post:
        i: ${i + 1}

    runChildren:
      action: workflow:run
      input:
        location: children
        context:
          iteration: $i
  body:
    action: printer:print
    input:
      message: 'Iteration: $i'
    goto:
      when: i < 3
      task: loop

  stop:
    action: printer:print
    input:
      message: 'Parent stoped'

```

Alternatively, you can define the pipeline as an ordered sequence of task definitions:

```yaml
pipeline:
  - id: list
    service: system/storage
    action: list
    with:
      URL: "file://."
  - id: show
    service: printer
    action: print
    with:
      message: ${ $.list.entries }
```


## Custom Actions

Custom actions allow you to extend Fluxor with your own functionality:

```go
package myaction

import (
    "context"
    "github.com/viant/fluxor/model/types"
    "reflect"
)

type Input struct {
    Param1 string `json:"param1"`
    Param2 int    `json:"param2"`
}

type Output struct {
    Result string `json:"result"`
}

type Service struct{}

func (s *Service) Name() string {
    return "my/action"
}

func (s *Service) Methods() types.Signatures {
    return []types.Signature{
        {
            Name:        "execute",
            Description: "Executes custom action logic using provided input parameters to produce output.",
            Input:       reflect.TypeOf(&Input{}),
            Output:      reflect.TypeOf(&Output{}),
        },
    }
}

func (s *Service) Method(name string) (types.Executable, error) {
    if name == "execute" {
        return s.execute, nil
    }
    return nil, types.NewMethodNotFoundError(name)
}

func (s *Service) execute(ctx context.Context, in, out interface{}) error {
    input := in.(*Input)
    output := out.(*Output)
    
    // Implement your action logic
    output.Result = fmt.Sprintf("Processed %s with value %d", input.Param1, input.Param2)
    
    return nil
}
```

Register your custom action:

```go
actions.Register(&myaction.Service{})
```

## Executors

Executors handle the execution of tasks within workflows:

```yaml
task:
  action: system/executor
  commands:
    - echo "Hello, World!"
```

The built-in `system/executor` action allows you to run shell commands.

## Task Allocation

The task allocator is responsible for assigning tasks to execution workers and managing dependencies between tasks. It ensures tasks are executed in the correct order based on their dependencies.

```go
alloc := allocator.New(
    processDAO,
    taskExecutionDAO,
    queue,
    allocator.DefaultConfig(),
)
go alloc.Start(ctx)
```

## Advanced Features

### Task Dependencies

```yaml
taskB:
  dependsOn: taskA
  action: printer:print
  input:
    message: "Task B depends on Task A"
```


### Parallel Execution

```yaml
parallelTasks:
  tasks:
    - id: task1
      async: true
      action: printer:print
      input:
        message: "Running in parallel 1"
    
    - id: task2
      async: true
      action: printer:print
      input:
        message: "Running in parallel 2"
```

### Template Tasks

Template tasks allow you to repeat a sub-task over each element of a collection. Use the `template` keyword with a `selector` and an inner `task` definition:

```yaml
pipeline:
  processOrders:
    template:
      selector:
        - name: order
          value: "$orders"
      task:
        processOne:
          action:
            service: printer
            method: print
            input:
              message: $order
```

In this example, `processOrders` will spawn one `processOne` task for each element in `orders`, binding the current element to `$order` in each task.

⚠️  Runtime validation: at the moment the selector expression is expanded the
resolved value **must** be a slice or array. If it evaluates to any other
type (string, map, scalar, nil, …) Fluxor fails the task with an explicit
error message and the workflow moves to its normal failure path (or retries
if a retry-strategy is defined).



### Ad-hoc Execution

  Sometimes you only want to run *one* task (or a small subset of the pipeline)
  to verify behaviour, re-process a failed item or perform a quick manual job.
  Fluxor exposes a convenience helper that executes a task outside the context
of a full workflow run:

  ```go
  taskID  := "transformCsv"
input   := map[string]any{"file": "customers.csv"}

  // Execute the task once and wait synchronously for the result.
  output, err := runtime.RunTaskOnce(ctx, workflow, taskID, input)
  if err != nil {
  log.Fatal(err)
}
fmt.Printf("%s output: %+v\n", taskID, output)
```

Under the hood the engine still uses the same allocator / processor / executor
infrastructure so semantics stay identical⁠—you just avoid spinning up the
entire parent workflow.
input:
message: "Order: $order"


## Optional Task Approval & Policy Layer

Fluxor includes an **opt-in** policy subsystem that can pause task execution until it is manually approved – perfect for production safety-nets, dry-runs or interactive debugging.

## Runtime Control Plane (pause / resume / cancel)

Starting with v0.4 Fluxor ships a lightweight control-plane that lets operators interact with a **live** workflow run after it has started.

| Action | Effect |
|--------|--------|
| `pause`  | Stops **scheduling** new tasks. In-flight executions finish normally. |
| `resume` | Re-enables scheduling after a pause. |
| `cancel` | Immediately cancels the per-process context (<code>ctx.Done()</code>) so long-running tasks terminate early **and** stops further scheduling. | 
| `resumeFailed` | Rewinds a workflow that ended in *failed* / *cancelled* state and re-starts it. |

Simple API calls:

```go
// pause / resume
_ = processor.PauseProcess(ctx,   "workflow/123")
_ = processor.ResumeProcess(ctx,  "workflow/123")

// graceful cancellation
_ = processor.CancelProcess(ctx,  "workflow/123", "cli kill")

// give the workflow another try after fixing the root cause
_ = processor.ResumeFailedProcess(ctx, "workflow/123")
```

### Life-cycle diagram

```
          ┌────────────┐               ┌───────────────┐
   start  │  running   │ pause         │ pauseRequested│
─────────►│            │──────────────►│               │
          └─────┬──────┘               └──────┬────────┘
                │ resume                         │ all running
                │                                │ tasks drained
                │                                ▼
                │               ┌───────────────┐
                └───────────────│   paused      │
                                 └──────┬────────┘ resume
                                        │
                                        ▼
                                  (back to running)

cancel        ┌──────────────┐
─────────────►│cancelRequested│── allocator ──► cancelled
              └──────────────┘

```

## One-line Progress Tracker

Every root workflow carries a context-local *Progress* tracker.  Allocator, Processor and Executor update it with a single helper:

```go
progress.UpdateCtx(ctx, progress.Delta{Pending:-1, Running:+1})
```

The tracker keeps aggregate counters (total / completed / skipped / failed / …) for **all** sub-workflows and exposes an optional callback to stream live updates to dashboards.

Snapshot at any time:

```go
if p, ok := progress.GetSnapshot(ctx); ok {
    fmt.Printf("%.1f%% done (%d/%d)\n",
        100*float64(p.CompletedTasks)/float64(p.TotalTasks),
        p.CompletedTasks, p.TotalTasks)
}
```

### Execution Modes

| Mode | Behaviour |
|------|-----------|
| `auto` | Run tasks immediately (default). |
| `ask`  | Create an approval request before running each task (unless whitelisted). |
| `deny` | Skip the task and mark the execution as failed. |

### Minimal Example

```go
ctx := policy.WithPolicy(context.Background(), &policy.Policy{
    Mode: policy.ModeAsk,
})

proc, wait, _ := runtime.StartProcess(ctx, wf, nil)
// ... respond to approval prompts ...
```

### End-to-end Flow

1. The executor evaluates the policy before every task.
2. If `Mode==ask` and no decision has been recorded yet, it emits an `approval.Request` message and suspends the execution (`waitForApproval`).
3. The Approval Service consumes the request, calls your `AskFunc`, persists the decision and – if approved – re-enqueues the execution so a worker can continue processing.

The default `AskFunc` bundled with Fluxor simply returns `true` (auto-approve) so that enabling the feature never blocks development.  Provide your own callback via `fluxor.WithApprovalAskFunc` for real-world use cases.


## Contributing

Contributions to Fluxor are welcome! Please feel free to submit a Pull Request.

## License

Fluxor is licensed under the [LICENSE](LICENSE) file in the root directory of this source tree.

---

© 2012-2023 Viant, inc. All rights reserved.

### When/GoTo predicates with matcher functions

Fluxor provides unambiguous helper functions for string matching inside `when:` and `goto:` predicates:

- matcher.contains(left, right) — substring match
- matcher.not_contains(left, right) — negated substring match
- matcher.regexpr(left, pattern) — regular expression match
- matcher.not_regexpr(left, pattern) — negated regex match

Example: continue the loop while the index is below 10 or the text has a digit 8:

```yaml
init:
  i: 0
  text: value-18

pipeline:
  loop:
    action: printer:print
    input:
      message: 'Iteration: $i ($text)'
    post:
      i: ${i + 1}
    goto:
      when: i < 10 || matcher.regexpr(text, '8')
      task: loop
```

Note: for compatibility, older DSL forms `left ~/pattern/` and `left /contains/ right` are also recognized, but the `matcher.*` functions are preferred because they avoid ambiguity.
