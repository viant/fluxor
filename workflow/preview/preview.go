// Package preview exercises one selected workflow definition in a disposable database.
package preview

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/viant/fluxor/schema"
	"github.com/viant/fluxor/workflow"
	_ "modernc.org/sqlite"
)

type Choice struct {
	Step    string `json:"step"`
	Outcome string `json:"outcome"`
}
type AgentSample struct {
	Step    string                     `json:"step"`
	Outcome string                     `json:"outcome"`
	Outputs map[string]json.RawMessage `json:"outputs,omitempty"`
}
type AgentWait struct {
	Step      string             `json:"step"`
	Performer workflow.Performer `json:"performer"`
	Outcomes  []string           `json:"outcomes"`
	Outputs   map[string]string  `json:"outputs,omitempty"`
}
type Scenario struct {
	AgentResults []AgentSample  `json:"agentResults,omitempty"`
	Inputs       map[string]any `json:"inputs,omitempty"`
	Decisions    []Choice       `json:"decisions,omitempty"`
}
type Visit struct {
	AgentSample *AgentSample      `json:"agentSample,omitempty"`
	Message     *workflow.Message `json:"message,omitempty"`
	Step        string            `json:"step"`
	Kind        string            `json:"kind"`
	Outcome     string            `json:"outcome,omitempty"`
}
type Result struct {
	PendingAgent *AgentWait                 `json:"pendingAgent,omitempty"`
	Run          *workflow.Summary          `json:"run"`
	Path         []Visit                    `json:"path"`
	Pending      *workflow.AssignmentDetail `json:"pending,omitempty"`
}

// Run drives the same start, worker, task read and decision commands as the
// runtime. An omitted decision returns the current wait and its available outcomes.
func Run(ctx context.Context, uri, revision string, document []byte, scenario Scenario) (*Result, error) {
	graph, err := workflow.DecodeDefinition(document)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "fluxor-preview-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	db, err := sql.Open("sqlite", filepath.Join(dir, "workflow.db")+"?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schema.Workflow); err != nil {
		return nil, err
	}
	store, err := workflow.NewDatabase(ctx, db)
	if err != nil {
		return nil, err
	}
	defer store.Close(ctx)
	host := &previewHost{revision: workflow.Revision{URI: uri, Revision: revision, Provider: "preview", PolicyRef: "preview", SnapshotRef: uri, Fingerprint: sha256.Sum256(document), Document: document}}
	// Preview agents are scenario fixtures. Their immutable playbook document
	// describes the requested sample and never resolves or invokes a live model.
	host.revision.Executors = make(map[string]workflow.ExecutorPin)
	for node, step := range graph.Steps {
		if graph.Tasks[step.Task].Kind != "ai" {
			continue
		}
		pin := workflow.ExecutorPin{AgentURI: step.Performer.Ref, AgentRevision: "preview"}
		if step.Performer.Playbook != "" {
			fixture, err := json.Marshal(struct {
				Playbook string
				Samples  []AgentSample
			}{step.Performer.Playbook, scenario.AgentResults})
			if err != nil {
				return nil, err
			}
			pin.PlaybookURI, pin.PlaybookRevision, pin.PlaybookHash = step.Performer.Playbook, "preview", fmt.Sprintf("%x", sha256.Sum256(fixture))
		}
		host.revision.Executors[node] = pin
	}
	svc, err := workflow.NewService(store, host)
	if err != nil {
		return nil, err
	}
	author := workflow.Principal{Subject: "author", Scope: workflow.Scope{Issuer: "preview", Tenant: "preview", Account: "preview", Workspace: "preview"}}
	run, err := svc.Start(ctx, author, workflow.StartRequest{URI: uri, Key: "preview", Inputs: scenario.Inputs})
	if err != nil {
		return nil, err
	}
	result := &Result{Run: run}
	node := graph.Start
	n, agents := 0, 0
	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		done, err := svc.WorkNext(ctx, time.Minute)
		if err != nil {
			return nil, err
		}
		if !done {
			return nil, errors.New("preview has no runnable visit")
		}
		result.Run, err = svc.Get(ctx, author, run.ID)
		if err != nil {
			return nil, err
		}
		step := graph.Steps[node]
		visit := Visit{Step: node, Kind: graph.Tasks[step.Task].Kind}
		if result.Run.Status == "completed" {
			if agents != len(scenario.AgentResults) {
				return nil, fmt.Errorf("preview completed with %d unused agent results", len(scenario.AgentResults)-agents)
			}
			if n != len(scenario.Decisions) {
				return nil, fmt.Errorf("preview completed with %d unused decisions", len(scenario.Decisions)-n)
			}
			result.Path = append(result.Path, visit)
			return result, nil
		}
		if visit.Kind == "ai" && result.Run.Status == "waiting" {
			task := graph.Tasks[step.Task]
			if agents == len(scenario.AgentResults) {
				result.PendingAgent = &AgentWait{Step: node, Performer: *step.Performer, Outcomes: task.Outcomes, Outputs: task.Outputs}
				result.Path = append(result.Path, visit)
				return result, nil
			}
			sample := scenario.AgentResults[agents]
			if sample.Step != node {
				return nil, fmt.Errorf("preview agent result %d names %q, current step is %q", agents+1, sample.Step, node)
			}
			host.sample = &sample
			advanced, err := svc.WorkNext(ctx, time.Minute)
			if err != nil {
				return nil, err
			}
			if !advanced {
				return nil, errors.New("preview agent did not run")
			}
			result.Run, err = svc.Get(ctx, author, run.ID)
			if err != nil {
				return nil, err
			}
			visit.AgentSample = &sample
			if result.Run.Status == "failed" {
				result.Path = append(result.Path, visit)
				return result, nil
			}
			visit.Outcome = sample.Outcome
			result.Path = append(result.Path, visit)
			node = step.Transitions[visit.Outcome].To
			agents++
			continue
		}
		if visit.Kind == "message" && result.Run.Status == "waiting" {
			delivered, err := svc.WorkNext(ctx, time.Minute)
			if err != nil {
				return nil, err
			}
			if !delivered || host.lastMessage == nil {
				return nil, errors.New("preview message was not delivered")
			}
			m := host.lastMessage
			visit.Outcome = m.Message.DeliveredOutcome
			visit.Message = &m.Message
			result.Path = append(result.Path, visit)
			node = step.Transitions[visit.Outcome].To
			continue
		}
		if result.Run.Status != "waiting" || step.Performer == nil {
			return nil, fmt.Errorf("unexpected preview state %q at %s", result.Run.Status, node)
		}
		reviewer := author
		reviewer.Subject = "test-reviewer"
		host.performer = *step.Performer
		if host.performer.Kind == "user" {
			reviewer.Subject = host.performer.Ref
		}
		page, err := svc.ListAssignments(ctx, reviewer, workflow.AssignmentRequest{})
		if err != nil {
			return nil, err
		}
		if len(page.Tasks) != 1 || page.Tasks[0].Step != node {
			return nil, errors.New("preview could not resolve the current assignment")
		}
		task, err := svc.GetAssignment(ctx, reviewer, page.Tasks[0].ID)
		if err != nil {
			return nil, err
		}
		if n == len(scenario.Decisions) {
			result.Pending = task
			result.Path = append(result.Path, visit)
			return result, nil
		}
		choice := scenario.Decisions[n]
		if choice.Step != node {
			return nil, fmt.Errorf("preview decision %d names %q, current step is %q", n+1, choice.Step, node)
		}
		_, err = svc.Respond(ctx, reviewer, workflow.DecisionRequest{TaskID: task.ID, ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion, Key: fmt.Sprint(n + 1), Outcome: choice.Outcome})
		if err != nil {
			return nil, err
		}
		visit.Outcome = choice.Outcome
		result.Path = append(result.Path, visit)
		node = step.Transitions[choice.Outcome].To
		n++
	}
}

// This host belongs to one private preview database. All test performers and
// role memberships exist only for the duration of this call.
type previewHost struct {
	sample        *AgentSample
	agentDispatch string
	agentResult   *workflow.AgentResult
	revision      workflow.Revision
	performer     workflow.Performer
	lastMessage   *workflow.MessageDelivery
}

func (h *previewHost) Admit(_ context.Context, _ workflow.Principal, in workflow.StartRequest) (*workflow.Revision, error) {
	if h.revision.URI != in.URI {
		return nil, errors.New("unknown preview workflow")
	}
	return &h.revision, nil
}
func (*previewHost) AdmitAttachment(context.Context, workflow.Principal, *workflow.Revision, workflow.AttachmentInput) (*workflow.AdmittedAttachment, error) {
	return nil, errors.New("preview file authority unavailable")
}
func (*previewHost) AuthorizeRead(context.Context, workflow.Principal, string, string) (workflow.RunAccess, error) {
	return workflow.RunAccess{}, nil
}
func (*previewHost) AuthorizeReference(context.Context, workflow.Principal, workflow.ReferenceAccess) (bool, error) {
	return false, nil
}
func (h *previewHost) AssignmentMemberships(_ context.Context, p workflow.Principal) ([]workflow.Assignee, error) {
	if p.Subject == "test-reviewer" && (h.performer.Kind == "role" || h.performer.Kind == "group") {
		return []workflow.Assignee{{Kind: h.performer.Kind, Key: h.performer.Ref}}, nil
	}
	return nil, nil
}
func (h *previewHost) AuthorizeTask(_ context.Context, _ workflow.Principal, t workflow.TaskAccess) (bool, error) {
	return t.Assignee.Kind == h.performer.Kind && t.Assignee.Key == h.performer.Ref, nil
}
func (h *previewHost) AuthorizeHumanDecision(ctx context.Context, p workflow.Principal, t workflow.TaskAccess) (bool, error) {
	return h.AuthorizeTask(ctx, p, t)
}

// A preview's isolated channel records the message for display in the test result.
func (h *previewHost) LookupMessage(_ context.Context, m workflow.MessageDelivery) (string, error) {
	if h.lastMessage != nil && h.lastMessage.DispatchID == m.DispatchID {
		return "preview/" + m.DispatchID, nil
	}
	return "", nil
}
func (h *previewHost) EnsureMessage(_ context.Context, m workflow.MessageDelivery) (string, error) {
	h.lastMessage = &m
	return "preview/" + m.DispatchID, nil
}

func (h *previewHost) LookupAgent(_ context.Context, req workflow.AgentExecution) (*workflow.AgentResult, error) {
	if req.DispatchID == h.agentDispatch {
		return h.agentResult, nil
	}
	return nil, nil
}
func (h *previewHost) EnsureAgent(_ context.Context, req workflow.AgentExecution) (*workflow.AgentResult, error) {
	if h.sample == nil {
		return nil, errors.New("agent preview requires a sample result")
	}
	h.agentDispatch = req.DispatchID
	h.agentResult = &workflow.AgentResult{RunID: "preview-run-" + req.DispatchID, TurnID: "preview-turn-" + req.DispatchID, Status: "completed", Outcome: h.sample.Outcome, Outputs: h.sample.Outputs}
	return h.agentResult, nil
}
