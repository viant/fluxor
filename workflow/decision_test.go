package workflow

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type decisionTestHost struct {
	Host
	document []byte
}

func (h decisionTestHost) Admit(_ context.Context, _ Principal, in StartRequest) (*Revision, error) {
	return &Revision{URI: in.URI, Provider: "studio", Revision: "1", Document: h.document, Fingerprint: sha256.Sum256(h.document), SnapshotRef: "review/1", PolicyRef: "review"}, nil
}
func (decisionTestHost) AuthorizeRead(context.Context, Principal, string, string) (RunAccess, error) {
	return RunAccess{}, nil
}
func (decisionTestHost) AssignmentMemberships(context.Context, Principal) ([]Assignee, error) {
	return nil, nil
}
func (decisionTestHost) AuthorizeTask(context.Context, Principal, TaskAccess) (bool, error) {
	return true, nil
}
func (decisionTestHost) AuthorizeHumanDecision(context.Context, Principal, TaskAccess) (bool, error) {
	return true, nil
}

const decisionTestGraph = `{"schemaVersion":1,"start":"review","tasks":{"review":{"kind":"human","outcomes":["accept","reject"]},"finish":{"kind":"terminal"}},"steps":{"review":{"task":"review","performer":{"kind":"user","ref":"reviewer"},"transitions":{"accept":{"to":"accepted"},"reject":{"to":"rejected"}}},"accepted":{"task":"finish"},"rejected":{"task":"finish"}}}`

func TestDecisionTransaction(t *testing.T) {
	for _, scenario := range []string{"expiry", "event failure", "concurrent reviewers"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "decision.db")+"?_foreign_keys=on&_busy_timeout=10000&_journal_mode=WAL")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.Exec(schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			service, err := NewService(store, decisionTestHost{document: []byte(decisionTestGraph)})
			require.NoError(t, err)
			p := Principal{Subject: "reviewer", Scope: Scope{"authority", "tenant", "account", "workspace"}}
			_, err = service.Start(ctx, p, StartRequest{URI: "workflow://review", Key: "start"})
			require.NoError(t, err)
			ok, err := service.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.True(t, ok)
			page, err := service.ListAssignments(ctx, p, AssignmentRequest{})
			require.NoError(t, err)
			require.Len(t, page.Tasks, 1)
			task := page.Tasks[0]
			decision := DecisionRequest{TaskID: task.ID, Outcome: "accept", Key: "review-1", ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion}
			switch scenario {
			case "expiry":
				_, err = db.Exec("UPDATE workflow_task SET expires_at=CURRENT_TIMESTAMP")
				require.NoError(t, err)
				_, err = service.Respond(ctx, p, decision)
				require.ErrorIs(t, err, ErrDecisionConflict)
			case "event failure":
				_, err = db.Exec("CREATE TRIGGER fault BEFORE INSERT ON workflow_event BEGIN SELECT RAISE(ABORT,'event failed'); END")
				require.NoError(t, err)
				_, err = service.Respond(ctx, p, decision)
				require.ErrorContains(t, err, "event failed")
			case "concurrent reviewers":
				var wg sync.WaitGroup
				var outcomes [2]error
				for i, outcome := range []string{"accept", "reject"} {
					wg.Go(func() { req := decision; req.Outcome = outcome; _, outcomes[i] = service.Respond(ctx, p, req) })
				}
				wg.Wait()
				if outcomes[0] == nil {
					require.ErrorIs(t, outcomes[1], ErrDecisionConflict)
				} else {
					require.True(t, errors.Is(outcomes[0], ErrDecisionConflict), "%v", outcomes[0])
					require.NoError(t, outcomes[1])
				}
			}
			var decisions, visits, events, dispatches int
			var runStatus, taskStatus string
			require.NoError(t, db.QueryRow("SELECT (SELECT COUNT(*) FROM workflow_decision),(SELECT COUNT(*) FROM workflow_step_run),(SELECT COUNT(*) FROM workflow_event),(SELECT COUNT(*) FROM workflow_dispatch),(SELECT status FROM workflow_run),(SELECT status FROM workflow_task)").Scan(&decisions, &visits, &events, &dispatches, &runStatus, &taskStatus))
			if scenario == "concurrent reviewers" {
				require.Equal(t, []int{1, 2, 3, 2}, []int{decisions, visits, events, dispatches})
				require.Equal(t, "running", runStatus)
				require.Equal(t, "completed", taskStatus)
			} else {
				require.Equal(t, []int{0, 1, 2, 1}, []int{decisions, visits, events, dispatches})
				require.Equal(t, "waiting", runStatus)
				require.Equal(t, "pending", taskStatus)
			}
		})
	}
}

type delayedDecisionHost struct {
	decisionTestHost
	checked   chan struct{}
	release   chan struct{}
	delayOnce sync.Once
}

type delayDecision struct{}

func (h *delayedDecisionHost) AuthorizeHumanDecision(ctx context.Context, p Principal, access TaskAccess) (bool, error) {
	if ctx.Value(delayDecision{}) != nil {
		h.delayOnce.Do(func() {
			close(h.checked)
			select {
			case <-h.release:
			case <-ctx.Done():
			}
		})
	}
	return h.decisionTestHost.AuthorizeHumanDecision(ctx, p, access)
}

func TestDecisionReplayAcrossVisitLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "retry.db")+"?_foreign_keys=on")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec(schema.Workflow)
	require.NoError(t, err)
	store, err := NewDatabase(ctx, db)
	require.NoError(t, err)
	defer store.Close(ctx)
	// Both submissions may observe an open task. The second observation of the
	// destination visit count must still return the first submission's receipt.
	document := strings.Replace(decisionTestGraph, `"accepted":{"task":"finish"}`, `"accepted":{"task":"finish","maxVisits":1}`, 1)
	h := &delayedDecisionHost{decisionTestHost: decisionTestHost{document: []byte(document)}, checked: make(chan struct{}), release: make(chan struct{})}
	s, err := NewService(store, h)
	require.NoError(t, err)
	p := Principal{Subject: "reviewer", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
	_, err = s.Start(ctx, p, StartRequest{URI: "workflow://review", Key: "one"})
	require.NoError(t, err)
	_, err = s.WorkNext(ctx, time.Minute)
	require.NoError(t, err)
	page, err := s.ListAssignments(ctx, p, AssignmentRequest{})
	require.NoError(t, err)
	require.Len(t, page.Tasks, 1)
	task := page.Tasks[0]
	req := DecisionRequest{TaskID: task.ID, Key: "answer", Outcome: "accept", ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion}
	type result struct {
		receipt *DecisionReceipt
		err     error
	}
	resumed := make(chan result, 1)
	go func() {
		v, e := s.Respond(context.WithValue(ctx, delayDecision{}, true), p, req)
		resumed <- result{v, e}
	}()
	select {
	case <-h.checked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	receipt, err := s.Respond(ctx, p, req)
	close(h.release)
	require.NoError(t, err)
	got := <-resumed
	require.NoError(t, got.err)
	assert.EqualValues(t, receipt, got.receipt)
}
