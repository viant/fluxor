package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type pinnedTestHost struct {
	decisionTestHost
	pins map[string]ExecutorPin
}

func (h *pinnedTestHost) Admit(ctx context.Context, p Principal, r StartRequest) (*Revision, error) {
	rev, err := h.decisionTestHost.Admit(ctx, p, r)
	if err == nil {
		rev.Executors = h.pins
	}
	return rev, err
}
func TestExecutorPinsAcrossActivation(t *testing.T) {
	for _, tc := range []struct {
		name           string
		first, missing bool
	}{
		{"agent starts run", true, false}, {"agent follows review", false, false}, {"missing agent revision", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "pins.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.Exec(schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			worker := Performer{Kind: "agent", Ref: "agent://reviewer", Playbook: "playbook://review"}
			graph := Definition{SchemaVersion: 1, Start: "draft", Tasks: map[string]Task{"prepare": {Kind: "ai", Outcomes: []string{"ready"}}, "finish": {Kind: "terminal"}}, Steps: map[string]Step{"draft": {Task: "prepare", Performer: &worker, Transitions: map[string]Transition{"ready": {To: "done"}}}, "done": {Task: "finish"}}}
			if !tc.first {
				graph.Start = "approve"
				graph.Tasks["ask"] = Task{Kind: "human", Outcomes: []string{"go"}}
				graph.Steps["approve"] = Step{Task: "ask", Performer: &Performer{Kind: "user", Ref: "author"}, Transitions: map[string]Transition{"go": {To: "draft"}}}
			}
			document, err := json.Marshal(graph)
			require.NoError(t, err)
			expected := ExecutorPin{AgentURI: worker.Ref, AgentRevision: "r1", PlaybookURI: worker.Playbook, PlaybookRevision: "p1", PlaybookHash: strings.Repeat("ab", 32)}
			host := &pinnedTestHost{decisionTestHost: decisionTestHost{document: document}, pins: map[string]ExecutorPin{"draft": expected}}
			if tc.missing {
				host.pins = nil
			}
			svc, err := NewService(store, host)
			require.NoError(t, err)
			p := Principal{Subject: "author", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			req := StartRequest{URI: "workflow://document", Key: "start"}
			_, err = svc.Start(ctx, p, req)
			if tc.missing {
				require.ErrorContains(t, err, "AI step")
				var count int
				require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM workflow_run").Scan(&count))
				assert.EqualValues(t, 0, count)
				return
			}
			require.NoError(t, err)
			updated := expected
			updated.AgentRevision = "r2"
			updated.PlaybookRevision = "p2"
			host.pins["draft"] = updated
			if !tc.first {
				svc, err = NewService(store, host)
				require.NoError(t, err)
				_, err = svc.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				inbox, err := svc.ListAssignments(ctx, p, AssignmentRequest{})
				require.NoError(t, err)
				require.Len(t, inbox.Tasks, 1)
				task := inbox.Tasks[0]
				_, err = svc.Respond(ctx, p, DecisionRequest{TaskID: task.ID, Key: "go", ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion, Outcome: "go"})
				require.NoError(t, err)
			}
			_, err = svc.Start(ctx, p, req)
			require.NoError(t, err)
			var got ExecutorPin
			err = db.QueryRow("SELECT executor_agent_uri,executor_agent_revision,playbook_uri,playbook_revision,LOWER(HEX(playbook_hash)) FROM workflow_step_run WHERE node_id=?", []byte("draft")).Scan(&got.AgentURI, &got.AgentRevision, &got.PlaybookURI, &got.PlaybookRevision, &got.PlaybookHash)
			require.NoError(t, err)
			assert.EqualValues(t, expected, got)
		})
	}
}
