package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type executionTestHost struct {
	pinnedTestHost
	calls        int
	observed     AgentExecution
	remote       *AgentResult
	loseResponse bool
}

func (h *executionTestHost) LookupAgent(_ context.Context, req AgentExecution) (*AgentResult, error) {
	if h.remote != nil && req.DispatchID != h.observed.DispatchID {
		return nil, errors.New("different remote key")
	}
	return h.remote, nil
}
func (h *executionTestHost) EnsureAgent(_ context.Context, req AgentExecution) (*AgentResult, error) {
	h.calls++
	h.observed = req
	h.remote = &AgentResult{Status: "running", RunID: "remote-run", TurnID: "remote-turn"}
	if h.loseResponse {
		return nil, errors.New("response dropped after remote commit")
	}
	return h.remote, nil
}

func testExecutionHost() *executionTestHost {
	const doc = `{"schemaVersion":1,"start":"draft","tasks":{"prepare":{"kind":"ai","outputs":{"review":"object"},"outcomes":["ready"]},"finish":{"kind":"terminal"}},"steps":{"draft":{"task":"prepare","performer":{"kind":"agent","ref":"agent://reviewer","playbook":"playbook://review"},"inputs":{"subject":"title"},"transitions":{"ready":{"to":"done","businessState":"prepared"}}},"done":{"task":"finish"}}}`
	pin := ExecutorPin{AgentURI: "agent://reviewer", AgentRevision: "agent-1", PlaybookURI: "playbook://review", PlaybookRevision: "p1", PlaybookHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	return &executionTestHost{pinnedTestHost: pinnedTestHost{decisionTestHost: decisionTestHost{document: []byte(doc)}, pins: map[string]ExecutorPin{"draft": pin}}}
}

func TestRecoverAgentAttempt(t *testing.T) {
	for _, tc := range []struct {
		name, outcome, payload, remoteStatus, wantStatus, code string
		values                                                 int
	}{
		{"completed", "ready", `{"summary":"ok"}`, "completed", "completed", "", 1},
		{"invalid output", "ready", `"wrong"`, "completed", "failed", "invalid_agent_result", 0},
		{"undeclared outcome", "skip", `{}`, "completed", "failed", "invalid_agent_result", 0},
		{"agent failed", "", "", "failed", "failed", "executor_failed", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "agent.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.Exec(schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			host := testExecutionHost()
			host.loseResponse = true
			service, err := NewService(store, host)
			require.NoError(t, err)
			p := Principal{Subject: "alice", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			run, err := service.Start(ctx, p, StartRequest{URI: "workflow://review", Key: "first", Inputs: map[string]any{"title": "test", "privateUnbound": "invisible"}})
			require.NoError(t, err)
			_, err = service.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			_, err = service.WorkNext(ctx, time.Minute)
			require.ErrorContains(t, err, "response dropped")
			makeDue := func() {
				_, err := db.Exec("UPDATE workflow_dispatch SET lease_until=CURRENT_TIMESTAMP,available_at=CURRENT_TIMESTAMP WHERE dispatch_kind='agent'")
				require.NoError(t, err)
			}
			makeDue()
			service, err = NewService(store, host)
			require.NoError(t, err)
			_, err = service.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			var attempt, remoteRun, remoteTurn, outbox string
			var tasks int
			require.NoError(t, db.QueryRow("SELECT a.status,a.agent_run_id,a.turn_id,d.status,(SELECT COUNT(*) FROM workflow_task) FROM workflow_attempt a JOIN workflow_dispatch d ON d.visit_id=a.visit_id AND d.attempt_no=a.attempt_no").Scan(&attempt, &remoteRun, &remoteTurn, &outbox, &tasks))
			assert.EqualValues(t, []any{"running", "remote-run", "remote-turn", "ready", 0}, []any{attempt, remoteRun, remoteTurn, outbox, tasks})
			assert.EqualValues(t, map[string]json.RawMessage{"subject": json.RawMessage(`"test"`)}, host.observed.Inputs)
			assert.EqualValues(t, host.pins["draft"], host.observed.Executor)
			assert.EqualValues(t, p, host.observed.Principal)
			require.NotEmpty(t, host.observed.DispatchID)
			host.remote.Status, host.remote.Outcome = tc.remoteStatus, tc.outcome
			if tc.remoteStatus == "failed" {
				host.remote.ErrorCode = tc.code
			} else {
				host.remote.Outputs = map[string]json.RawMessage{"review": json.RawMessage(tc.payload)}
			}
			makeDue()
			_, err = service.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			if tc.wantStatus == "completed" {
				_, err = service.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
			}
			final, err := service.Get(ctx, p, run.ID)
			require.NoError(t, err)
			var state, code string
			var values, slots int
			require.NoError(t, db.QueryRow("SELECT status,coalesce(error_code,''),(SELECT COUNT(*) FROM workflow_value),(SELECT COUNT(*) FROM workflow_value_binding) FROM workflow_attempt WHERE finished_at IS NOT NULL").Scan(&state, &code, &values, &slots))
			assert.EqualValues(t, []any{tc.wantStatus, tc.wantStatus, tc.code, tc.values, tc.values, 1}, []any{final.Status, state, code, values, slots, host.calls})
			if tc.values != 0 {
				var payload string
				require.NoError(t, db.QueryRow("SELECT payload_bytes FROM workflow_value WHERE visibility='private' AND value_kind='json'").Scan(&payload))
				assert.JSONEq(t, tc.payload, payload)
			}
		})
	}
}
