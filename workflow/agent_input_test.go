package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type handoffHost struct {
	pinnedTestHost
	grant  bool
	inputs []map[string]json.RawMessage
	access []AgentInputAccess
}

func (h *handoffHost) AuthorizeAgentInput(_ context.Context, a AgentInputAccess) (bool, error) {
	h.access = append(h.access, a)
	return h.grant, nil
}
func (h *handoffHost) LookupAgent(_ context.Context, req AgentExecution) (*AgentResult, error) {
	h.inputs = append(h.inputs, req.Inputs)
	return nil, nil
}
func (*handoffHost) EnsureAgent(_ context.Context, req AgentExecution) (*AgentResult, error) {
	result := &AgentResult{Status: "completed", RunID: "remote-" + req.DispatchID, TurnID: "turn-" + req.DispatchID, Outcome: "ready"}
	if len(req.Outputs) > 0 {
		result.Outputs = map[string]json.RawMessage{"summary": json.RawMessage(`"generated draft"`)}
	}
	return result, nil
}

func TestPinnedAgentInput(t *testing.T) {
	document, err := os.ReadFile("../e2e/regression/cases/010_agent_recovery/definition.json")
	require.NoError(t, err)
	graph, err := DecodeDefinition(document)
	require.NoError(t, err)
	for _, tc := range []struct {
		name         string
		grant, alter bool
		wantErr      string
	}{
		{"allowed original visit", true, false, ""},
		{"access revoked", false, false, "access denied"},
		{"changed payload", true, true, "input changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "handoff.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer pool.Close()
			_, err = pool.Exec(schema.Workflow)
			require.NoError(t, err)
			db, err := NewDatabase(ctx, pool)
			require.NoError(t, err)
			defer db.Close(ctx)
			p := Principal{Subject: "author", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			producer := graph.Steps["draft"].Performer
			pin := ExecutorPin{AgentURI: producer.Ref, AgentRevision: "r1", PlaybookURI: producer.Playbook, PlaybookRevision: "p1", PlaybookHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
			host := &handoffHost{pinnedTestHost: pinnedTestHost{decisionTestHost: decisionTestHost{document: document}, pins: map[string]ExecutorPin{"draft": pin, "review": pin}}, grant: tc.grant}
			svc, err := NewService(db, host)
			require.NoError(t, err)
			run, err := svc.Start(ctx, p, StartRequest{URI: "workflow://handoff", Key: "start", Inputs: map[string]any{"title": "Run input"}})
			require.NoError(t, err)
			for i := 0; i < 3; i++ {
				worked, err := svc.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				require.True(t, worked)
			}
			// The worker must read the queued visit even if newer history becomes visible.
			_, err = pool.Exec(`INSERT INTO workflow_step_run(scope_id,run_id,visit_id,node_id,visit_no,status,step_version,owner_subject,policy_ref,created_at)
                SELECT scope_id,run_id,?,node_id,visit_no+1,status,step_version,owner_subject,policy_ref,created_at
                FROM workflow_step_run WHERE node_id=?`, []byte("later"), []byte("draft"))
			require.NoError(t, err)
			if tc.alter {
				_, err = pool.Exec("UPDATE workflow_value SET payload_bytes=?", []byte(`"replacement"`))
				require.NoError(t, err)
			}
			// Exercise distinct current policies from the value and producer records.
			_, err = pool.Exec("UPDATE workflow_value SET policy_ref='private-draft'")
			require.NoError(t, err)
			svc, err = NewService(db, host)
			require.NoError(t, err)
			_, err = svc.WorkNext(ctx, time.Minute)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			want := []map[string]json.RawMessage{{"subject": json.RawMessage(`"Run input"`)}}
			if tc.wantErr == "" {
				want = append(want, map[string]json.RawMessage{"draft": json.RawMessage(`"generated draft"`)})
			}
			assert.EqualValues(t, want, host.inputs)
			if tc.alter {
				require.Empty(t, host.access)
				return
			}
			if tc.grant {
				require.Len(t, host.access, 2)
				assert.EqualValues(t, host.access[0], host.access[1])
			} else {
				require.Len(t, host.access, 1)
			}
			a := host.access[0]
			assert.EqualValues(t, []any{p, pin, run.ID, "draft", "review", "review", "review", "private-draft", "author"},
				[]any{a.Principal, a.Executor, a.RunID, a.Input, a.RunPolicy, a.ConsumerPolicy, a.ProducerPolicy, a.ValuePolicy, a.Owner})
		})
	}
}

func TestValidateAgentInputSources(t *testing.T) {
	document, err := os.ReadFile("../e2e/regression/cases/010_agent_recovery/definition.json")
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		mutate func(*Definition)
		want   string
	}{
		{"bypass", func(d *Definition) {
			d.Start = "branch"
			d.Tasks["branch"] = Task{Kind: "human", Outcomes: []string{"prepare", "skip"}}
			d.Steps["branch"] = Step{Task: "branch", Performer: &Performer{Kind: "user", Ref: "author"}, Transitions: map[string]Transition{"prepare": {To: "draft"}, "skip": {To: "review"}}}
		}, "can run before source"},
		{"failure bypasses output", func(d *Definition) {
			step := d.Steps["draft"]
			step.FailureOutcome = "ready"
			d.Steps["draft"] = step
		}, "can run before source"},
		{"unknown failure outcome", func(d *Definition) {
			step := d.Steps["draft"]
			step.FailureOutcome = "unknown"
			d.Steps["draft"] = step
		}, "declared AI outcome"},
		{"missing output", func(d *Definition) { delete(d.Tasks["prepare"].Outputs, "summary") }, "invalid output source"},
		{"same input twice", func(d *Definition) {
			step := d.Steps["review"]
			step.Inputs = map[string]string{"draft": "runDraft"}
			d.Steps["review"] = step
		}, "invalid output source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			graph, err := DecodeDefinition(document)
			require.NoError(t, err)
			tc.mutate(graph)
			require.ErrorContains(t, graph.Validate(), tc.want)
		})
	}
}
