package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/run"
	"github.com/viant/fluxor/internal/workflow/start"
)

var (
	// Hosts return ErrRunDenied when current policy hides a run. Other errors abort the read.
	ErrRunDenied        = errors.New("workflow run access denied")
	ErrRunNotFound      = errors.New("workflow run not found")
	ErrStartConflict    = errors.New("workflow start key already used with a different request")
	ErrRevisionConflict = errors.New("published workflow does not match the requested revision or fingerprint")
)

// Principal is resolved by the authenticated host. It is never part of MCP tool input.
type Principal struct {
	Scope   Scope
	Subject string
}

// Revision is an authorized, immutable cohort document resolved by the host.
type Revision struct {
	Executors   map[string]ExecutorPin
	Provider    string
	URI         string
	Revision    string
	Fingerprint [sha256.Size]byte
	SnapshotRef string
	PolicyRef   string
	Document    []byte
}

// Host resolves published definitions and enforces current run visibility for readback.
type Host interface {
	Admit(context.Context, Principal, StartRequest) (*Revision, error)
	AdmitAttachment(context.Context, Principal, *Revision, AttachmentInput) (*AdmittedAttachment, error)
	AuthorizeRead(context.Context, Principal, string, string) (RunAccess, error) // run ID, policy reference
	AuthorizeReference(context.Context, Principal, ReferenceAccess) (bool, error)
	AssignmentMemberships(context.Context, Principal) ([]Assignee, error)
	AuthorizeTask(context.Context, Principal, TaskAccess) (bool, error)
}

type Service struct {
	db   *Database
	host Host
}

func NewService(db *Database, host Host) (*Service, error) {
	if db == nil || host == nil {
		return nil, fmt.Errorf("workflow database and host are required")
	}
	return &Service{db: db, host: host}, nil
}

// Close releases Datly runtime resources. The caller retains ownership of the SQL pool.
func (s *Service) Close(ctx context.Context) error { return s.db.Close(ctx) }

type StartRequest struct {
	URI                 string            `json:"uri"`
	ExpectedRevision    string            `json:"expectedRevision,omitempty"`
	ExpectedFingerprint string            `json:"expectedFingerprint,omitempty"`
	Key                 string            `json:"key"`
	Inputs              map[string]any    `json:"inputs,omitempty"`
	Attachments         []AttachmentInput `json:"attachments,omitempty"`
}

// Summary excludes private checkpoint bytes and host policy references.
type Summary struct {
	CurrentVisit  *CurrentVisit    `json:"currentVisit,omitempty"`
	BusinessState string           `json:"businessState,omitempty"`
	ID            string           `json:"id"`
	URI           string           `json:"uri"`
	Revision      string           `json:"revision"`
	Fingerprint   string           `json:"fingerprint"`
	Status        string           `json:"status"`
	Version       int              `json:"version"`
	References    []BoundReference `json:"references,omitempty"`
}

// CurrentVisit identifies the reached visit at this run version.
type CurrentVisit struct {
	VisitID     string `json:"visitId"`
	Step        string `json:"step"`
	Visit       int    `json:"visit"`
	Status      string `json:"status"`
	StepVersion int    `json:"stepVersion"`
}

// RunAccess is resolved by the host from the caller's current, scoped roles.
type RunAccess struct{ ReadPrivateAttachments bool }

func (s *Service) read(ctx context.Context, p Principal, id string) (*run.Run, RunAccess, error) {
	if !identifier(p.Subject, 255) || !identifier(id, 64) {
		return nil, RunAccess{}, fmt.Errorf("invalid workflow principal or run ID")
	}
	scopeID, err := p.Scope.id()
	if err != nil {
		return nil, RunAccess{}, err
	}
	in := &run.RunInput{}
	in.SetScopeID(scopeID[:])
	in.SetRunID([]byte(id))
	out, err := s.db.invoke(ctx, "GET", "run", in)
	if err != nil {
		return nil, RunAccess{}, err
	}
	rows := out.(*run.RunOutput).Runs
	if len(rows) == 0 {
		return nil, RunAccess{}, ErrRunNotFound
	}
	if len(rows) != 1 || rows[0].PolicyRef == nil {
		return nil, RunAccess{}, fmt.Errorf("invalid persisted run")
	}
	access, err := s.host.AuthorizeRead(ctx, p, id, *rows[0].PolicyRef)
	if err != nil {
		return nil, RunAccess{}, err
	}
	return rows[0], access, nil
}

func summary(row *run.Run) (*Summary, error) {
	if row.Status == nil || row.StateVersion == nil || row.DefinitionUri == nil {
		return nil, fmt.Errorf("incomplete workflow run")
	}
	return &Summary{BusinessState: string(row.BusinessState), ID: string(row.RunId), URI: *row.DefinitionUri, Revision: string(row.DefinitionRevision), Fingerprint: hex.EncodeToString(row.DefinitionHash), Status: *row.Status, Version: *row.StateVersion}, nil
}

func (s *Service) Get(ctx context.Context, p Principal, id string) (*Summary, error) {
	row, access, err := s.read(ctx, p, id)
	if err != nil {
		return nil, err
	}
	return s.describe(ctx, p, row, access)
}

func (s *Service) describe(ctx context.Context, p Principal, row *run.Run, access RunAccess) (*Summary, error) {
	result, err := summary(row)
	if err != nil {
		return nil, err
	}
	if authority, ok := s.host.(StepHistoryAuthority); ok && len(row.CurrentVisitId) != 0 {
		access := StepHistoryAccess{
			RunID: result.ID, VisitID: string(row.CurrentVisitId), Owner: string(row.CurrentOwner),
			RunPolicy: *row.PolicyRef, StepPolicy: row.CurrentPolicy,
		}
		grant, err := authority.AuthorizeStepHistory(ctx, p, access)
		if err != nil && !errors.Is(err, ErrRunDenied) && !errors.Is(err, ErrRunNotFound) {
			return nil, err
		}
		if err == nil && grant.Visible {
			result.CurrentVisit = &CurrentVisit{VisitID: access.VisitID, Step: string(row.CurrentNodeId),
				Visit: row.CurrentVisitNo, Status: row.CurrentStatus, StepVersion: row.CurrentStepVersion}
		}
	}
	result.References, err = s.references(ctx, p, row.ScopeId, row.RunId, "", access, nil)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Start admits one published revision and atomically persists its first runnable
// visit. Retries identify the original request even after a newer release is active.
func (s *Service) Start(ctx context.Context, p Principal, req StartRequest) (*Summary, error) {
	scopeID, err := p.Scope.id()
	if err != nil {
		return nil, err
	}
	if !identifier(p.Subject, 255) || !identifier(req.Key, 512) || req.URI == "" {
		return nil, fmt.Errorf("workflow start requires a subject, definition URI and idempotency key")
	}
	req.Attachments, err = normalizeAttachments(req.Attachments)
	if err != nil {
		return nil, err
	}
	requestBytes, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	requestHash := sha256.Sum256(requestBytes)
	runDigest := digest(string(scopeID[:]), p.Subject, req.Key)
	id := hex.EncodeToString(runDigest[:])
	replay := func(ifMissing error) (*Summary, error) {
		row, access, err := s.read(ctx, p, id)
		if errors.Is(err, ErrRunNotFound) {
			return nil, ifMissing
		}
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(requestHash[:], row.StartHash) {
			return nil, ErrStartConflict
		}
		return s.describe(ctx, p, row, access)
	}
	existing, err := replay(ErrRunNotFound)
	if !errors.Is(err, ErrRunNotFound) {
		return existing, err
	}
	rev, err := s.host.Admit(ctx, p, req)
	if errors.Is(err, ErrRevisionConflict) {
		return replay(err)
	}
	if err != nil {
		return nil, err
	}
	if rev == nil || rev.URI != req.URI || !identifier(rev.Provider, 255) || !identifier(rev.Revision, 255) || rev.PolicyRef == "" || rev.SnapshotRef == "" {
		return nil, fmt.Errorf("incomplete admitted workflow revision")
	}
	if rev.Fingerprint != sha256.Sum256(rev.Document) {
		return nil, errors.New("admitted workflow document fingerprint mismatch")
	}
	if (req.ExpectedRevision != "" && req.ExpectedRevision != rev.Revision) || (req.ExpectedFingerprint != "" && req.ExpectedFingerprint != hex.EncodeToString(rev.Fingerprint[:])) {
		// A concurrent start may have committed the requested pin during host admission.
		return replay(ErrRevisionConflict)
	}
	def, err := DecodeDefinition(rev.Document)
	if err != nil {
		return nil, err
	}
	if err = validateExecutors(def, rev.Executors); err != nil {
		return nil, err
	}
	// Store the snapshot as bytes to preserve the exact published fingerprint.
	checkpoint, err := json.Marshal(runCheckpoint{Definition: rev.Document, Inputs: req.Inputs, Executors: rev.Executors})
	if err != nil {
		return nil, err
	}
	if _, err = s.db.EnsureScope(ctx, p.Scope); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	row := admissionRow(key.Binary(scopeID[:]), id, p.Subject, req.Key, requestHash, rev, def.Start, checkpoint, now)
	if err = s.attachInputs(ctx, p, rev, row, req.Attachments, now); err != nil {
		return nil, err
	}
	in := &start.StartInput{}
	in.SetStart([]*start.Run{row})
	if _, err = s.db.invoke(ctx, "POST", "start", in); err != nil {
		return replay(fmt.Errorf("persist workflow admission: %w", err))
	}
	return s.Get(ctx, p, id)
}

type runCheckpoint struct {
	Executors  map[string]ExecutorPin `json:"executors,omitempty"`
	Definition []byte                 `json:"definition"`
	Inputs     map[string]any         `json:"inputs,omitempty"`
}

func admissionRow(scopeID key.Binary, id, actor, requestKey string, requestHash [sha256.Size]byte, rev *Revision, node string, checkpoint []byte, now time.Time) *start.Run {
	one := 1
	running, ready, started, resume := "running", "ready", "started", "resume"
	runID := key.Binary(id)
	definitionKey := digest(rev.Provider, rev.URI)
	row := &start.Run{}
	row.SetScopeId(scopeID)
	row.SetRunId(runID)
	row.SetStartedBy([]byte(actor))
	row.SetStartKey([]byte(requestKey))
	row.SetStartHash(requestHash[:])
	row.SetDefinitionProvider([]byte(rev.Provider))
	row.SetDefinitionUri(&rev.URI)
	row.SetDefinitionKey(definitionKey[:])
	row.SetDefinitionRevision([]byte(rev.Revision))
	row.SetDefinitionHash(rev.Fingerprint[:])
	row.SetDefinitionSnapshotRef(&rev.SnapshotRef)
	row.SetPolicyRef(&rev.PolicyRef)
	row.SetCheckpointBytes(checkpoint)
	row.SetStatus(&running)
	row.SetStateVersion(&one)
	row.SetCreatedAt(&now)
	row.SetUpdatedAt(&now)
	visit := &start.StepRun{}
	visit.SetScopeId(scopeID)
	visit.SetRunId(runID)
	visit.SetVisitId(key.Binary(uuid.NewString()))
	visit.SetNodeId([]byte(node))
	if pin, ok := rev.Executors[node]; ok {
		pin.setFirstVisit(visit)
	}
	visit.SetVisitNo(&one)
	visit.SetStepVersion(&one)
	visit.SetStatus(&ready)
	visit.SetOwnerSubject([]byte(actor))
	visit.SetPolicyRef(&rev.PolicyRef)
	visit.SetCreatedAt(&now)
	work := &start.Dispatch{}
	work.SetScopeId(scopeID)
	work.SetRunId(runID)
	work.SetVisitId(visit.VisitId)
	work.SetDispatchId(key.Binary(uuid.NewString()))
	work.SetActionKey([]byte("enter"))
	work.SetDispatchKind(&resume)
	work.SetRequestBytes([]byte("{}"))
	work.SetStatus(&ready)
	// An omitted availability uses the database clock at insert.
	visit.SetWork([]*start.Dispatch{work})
	row.SetVisits([]*start.StepRun{visit})
	event := &start.Event{}
	event.SetScopeId(scopeID)
	event.SetRunId(runID)
	event.SetSequenceNo(&one)
	event.SetEventKind(&started)
	event.SetActorSubject([]byte(actor))
	event.SetPolicyRef(&rev.PolicyRef)
	event.SetRecordedAt(&now)
	row.SetEvents([]*start.Event{event})
	return row
}
