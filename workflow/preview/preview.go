// Package preview exercises one selected workflow definition in a disposable database.
package preview

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/viant/fluxor/schema"
	"github.com/viant/fluxor/workflow"
	_ "modernc.org/sqlite"
)

type Choice struct {
	Step    string       `json:"step"`
	Outcome string       `json:"outcome"`
	Files   []SampleFile `json:"files,omitempty"`
}
type AgentSample struct {
	ErrorCode string                     `json:"errorCode,omitempty"`
	Files     []SampleFile               `json:"files,omitempty"`
	Step      string                     `json:"step"`
	Outcome   string                     `json:"outcome"`
	Outputs   map[string]json.RawMessage `json:"outputs,omitempty"`
}
type AgentWait struct {
	Step      string             `json:"step"`
	Performer workflow.Performer `json:"performer"`
	Outcomes  []string           `json:"outcomes"`
	Outputs   map[string]string  `json:"outputs,omitempty"`
}
type SampleFile struct {
	Kind       string `json:"kind,omitempty"`
	URL        string `json:"url,omitempty"`
	Port       string `json:"port"`
	Name       string `json:"name"`
	Revision   string `json:"revision"`
	Content    string `json:"content"`
	Visibility string `json:"visibility,omitempty"`
}

type Scenario struct {
	Files        []SampleFile   `json:"files,omitempty"`
	AgentResults []AgentSample  `json:"agentResults,omitempty"`
	Inputs       map[string]any `json:"inputs,omitempty"`
	Decisions    []Choice       `json:"decisions,omitempty"`
}
type Visit struct {
	ReviewedFiles      []workflow.BoundReference `json:"reviewedFiles,omitempty"`
	MessageAttachments []workflow.BoundReference `json:"messageAttachments,omitempty"`
	AgentAttachments   []workflow.BoundReference `json:"agentAttachments,omitempty"`
	AgentSample        *AgentSample              `json:"agentSample,omitempty"`
	Message            *workflow.Message         `json:"message,omitempty"`
	Step               string                    `json:"step"`
	Kind               string                    `json:"kind"`
	Outcome            string                    `json:"outcome,omitempty"`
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
	host.files = make(map[sampleRevision]workflow.AdmittedAttachment)
	attachments, err := host.registerFiles(author.Subject, scenario.Files)
	if err != nil {
		return nil, err
	}
	run, err := svc.Start(ctx, author, workflow.StartRequest{URI: uri, Key: "preview", Inputs: scenario.Inputs, Attachments: attachments})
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
		if result.Run.Status == "failed" {
			result.Path = append(result.Path, visit)
			return result, nil
		}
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
			visit.AgentAttachments = host.agentAttachments
			if result.Run.Status == "failed" {
				result.Path = append(result.Path, visit)
				return result, nil
			}
			visit.Outcome = sample.Outcome
			if sample.ErrorCode != "" {
				visit.Outcome = step.FailureOutcome
			}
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
			result.Run, err = svc.Get(ctx, author, run.ID)
			if err != nil {
				return nil, err
			}
			if result.Run.Status == "failed" {
				result.Path = append(result.Path, visit)
				return result, nil
			}
			if !delivered || host.lastMessage == nil {
				return nil, errors.New("preview message was not delivered")
			}
			m := host.lastMessage
			visit.Outcome = m.Message.DeliveredOutcome
			visit.Message = &m.Message
			visit.MessageAttachments = m.Attachments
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
		files, err := host.registerFiles(reviewer.Subject, choice.Files)
		if err != nil {
			return nil, fmt.Errorf("preview decision %d at %s: %w", n+1, node, err)
		}
		_, err = svc.Respond(ctx, reviewer, workflow.DecisionRequest{Attachments: files, TaskID: task.ID, ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion, Key: fmt.Sprint(n + 1), Outcome: choice.Outcome})
		if err != nil {
			return nil, err
		}
		visit.ReviewedFiles = task.References
		visit.Outcome = choice.Outcome
		result.Path = append(result.Path, visit)
		node = step.Transitions[choice.Outcome].To
		n++
	}
}

// This host belongs to one private preview database. All test performers and
// role memberships exist only for the duration of this call.
type sampleRevision struct{ target, revision string }

type previewHost struct {
	agentAttachments []workflow.BoundReference
	files            map[sampleRevision]workflow.AdmittedAttachment
	sample           *AgentSample
	agentDispatch    string
	agentResult      *workflow.AgentResult
	revision         workflow.Revision
	performer        workflow.Performer
	lastMessage      *workflow.MessageDelivery
}

func (h *previewHost) registerFiles(owner string, files []SampleFile) ([]workflow.AttachmentInput, error) {
	var refs []workflow.AttachmentInput
	for _, file := range files {
		ref, err := h.registerFile(owner, file)
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

func (h *previewHost) registerFile(owner string, file SampleFile) (workflow.AttachmentInput, error) {
	sample := workflow.AdmittedAttachment{Kind: file.Kind, Owner: owner, PolicyRef: h.revision.PolicyRef}
	switch file.Kind {
	case "", "attachment", "document":
		if file.URL != "" || strings.TrimSpace(file.Name) == "" || strings.TrimSpace(file.Revision) == "" {
			return workflow.AttachmentInput{}, errors.New("managed sample requires a name and revision")
		}
		if sample.Kind == "" {
			sample.Kind = "attachment"
		}
		sample.Target = "preview://files/" + url.PathEscape(file.Name)
		sample.Revision = file.Revision
		sample.Fingerprint = sha256.Sum256([]byte(file.Content))
	case "link":
		if file.URL == "" || file.Name != "" || file.Revision != "" || file.Content != "" {
			return workflow.AttachmentInput{}, errors.New("a link sample carries its URL")
		}
		sample.Target = file.URL
	default:
		return workflow.AttachmentInput{}, fmt.Errorf("unknown sample file kind %q", file.Kind)
	}
	ref := sampleRevision{sample.Target, sample.Revision}
	if prev, ok := h.files[ref]; ok && prev != sample {
		return workflow.AttachmentInput{}, errors.New("conflicting sample file revision")
	}
	h.files[ref] = sample
	return workflow.AttachmentInput{Port: file.Port, Kind: sample.Kind, Target: sample.Target, Revision: sample.Revision, Visibility: file.Visibility}, nil
}

func (h *previewHost) Admit(_ context.Context, _ workflow.Principal, in workflow.StartRequest) (*workflow.Revision, error) {
	if h.revision.URI != in.URI {
		return nil, errors.New("unknown preview workflow")
	}
	return &h.revision, nil
}
func (h *previewHost) AdmitAttachment(_ context.Context, p workflow.Principal, _ *workflow.Revision, input workflow.AttachmentInput) (*workflow.AdmittedAttachment, error) {
	sample, ok := h.files[sampleRevision{input.Target, input.Revision}]
	if !ok || sample.Owner != p.Subject {
		return nil, errors.New("unknown sample file revision")
	}
	return &sample, nil
}
func (*previewHost) AuthorizeRead(context.Context, workflow.Principal, string, string) (workflow.RunAccess, error) {
	return workflow.RunAccess{ReadPrivateAttachments: true}, nil
}
func (h *previewHost) AuthorizeReference(_ context.Context, _ workflow.Principal, a workflow.ReferenceAccess) (bool, error) {
	sample, ok := h.files[sampleRevision{a.Reference.Target, a.Reference.Revision}]
	if !ok || sample.Kind != a.Reference.Kind || sample.PolicyRef != a.ValuePolicy {
		return false, nil
	}
	if sample.Kind == "link" {
		return a.Reference.Fingerprint == "", nil
	}
	return a.Reference.Fingerprint == fmt.Sprintf("%x", sample.Fingerprint), nil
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
	result := &workflow.AgentResult{RunID: "preview-run-" + req.DispatchID, TurnID: "preview-turn-" + req.DispatchID, Status: "completed", Outcome: h.sample.Outcome}
	if h.sample.ErrorCode != "" {
		if h.sample.Outcome != "" || len(h.sample.Outputs) != 0 || len(h.sample.Files) != 0 {
			return nil, errors.New("failed agent sample cannot supply an outcome or outputs")
		}
		result.Status, result.ErrorCode = "failed", h.sample.ErrorCode
	}
	outputs := make(map[string]json.RawMessage, len(h.sample.Outputs)+len(h.sample.Files))
	for port, value := range h.sample.Outputs {
		outputs[port] = value
	}
	for _, file := range h.sample.Files {
		if _, existing := outputs[file.Port]; existing {
			return nil, fmt.Errorf("duplicate sample output %q", file.Port)
		}
		ref, err := h.registerFile(req.Executor.AgentURI, file)
		if err != nil {
			return nil, err
		}
		raw, err := json.Marshal(map[string]string{"target": ref.Target, "revision": ref.Revision, "visibility": ref.Visibility})
		if err != nil {
			return nil, err
		}
		outputs[file.Port] = raw
	}
	h.agentAttachments = req.Attachments
	h.agentDispatch = req.DispatchID
	result.Outputs = outputs
	h.agentResult = result
	return h.agentResult, nil
}

func (h *previewHost) AgentAttachmentSubject(_ context.Context, req workflow.AgentExecution) (string, error) {
	if h.sample == nil {
		return "", workflow.ErrRunDenied
	}
	pin, ok := h.revision.Executors[h.sample.Step]
	if !ok || req.Executor != pin {
		return "", workflow.ErrRunDenied
	}
	return pin.AgentURI, nil
}

func (h *previewHost) AuthorizeAgentInput(_ context.Context, a workflow.AgentInputAccess) (bool, error) {
	return a.Principal.Subject == "author" && a.Principal.Scope.Issuer == "preview" &&
		a.Owner == a.Principal.Subject && a.ValuePolicy == h.revision.PolicyRef && a.ProducerPolicy == h.revision.PolicyRef, nil
}

func (h *previewHost) AdmitAgentAttachment(_ context.Context, req workflow.AgentExecution, input workflow.AttachmentInput) (*workflow.AdmittedAttachment, error) {
	sample, ok := h.files[sampleRevision{input.Target, input.Revision}]
	if !ok || h.agentDispatch != req.DispatchID || sample.Owner != req.Executor.AgentURI {
		return nil, workflow.ErrAttachment
	}
	return &sample, nil
}
