package workflow

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type messageTestHost struct {
	decisionTestHost
	receipt      string
	sends        int
	beforeReturn func()
	afterLookup  func()
	lookupErr    error
}

func (h *messageTestHost) LookupMessage(context.Context, MessageDelivery) (string, error) {
	if h.afterLookup != nil {
		h.afterLookup()
	}
	return h.receipt, h.lookupErr
}
func (h *messageTestHost) EnsureMessage(context.Context, MessageDelivery) (string, error) {
	h.sends++
	h.receipt = "conversation/message-1"
	if h.beforeReturn != nil {
		h.beforeReturn()
	}
	return h.receipt, nil
}

const messageTestGraph = `{"schemaVersion":1,"start":"notify","tasks":{"notice":{"kind":"message","outcomes":["sent"]},"finish":{"kind":"terminal"}},"steps":{"notify":{"task":"notice","message":{"recipient":"reader","body":"Review complete"},"transitions":{"sent":{"to":"done","businessState":"notified"}}},"done":{"task":"finish"}}}`

func TestMessageReconciliation(t *testing.T) {
	type snapshot struct {
		Run, Visit, Delivery   string
		Version, Visits, Sends int
	}
	for _, tc := range []struct {
		name string
		want snapshot
	}{
		{"expired during lookup", snapshot{"waiting", "waiting", "leased", 2, 1, 0}},
		{"expired after send", snapshot{"waiting", "waiting", "leased", 2, 1, 1}},
		{"rollback after receipt", snapshot{"waiting", "waiting", "leased", 2, 1, 1}},
		{"unavailable readback", snapshot{"waiting", "waiting", "leased", 2, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "messages.db")+"?_foreign_keys=on&_busy_timeout=5000")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.Exec(schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			host := &messageTestHost{decisionTestHost: decisionTestHost{document: []byte(messageTestGraph)}}
			svc, err := NewService(store, host)
			require.NoError(t, err)
			p := Principal{Scope: Scope{"issuer", "tenant", "account", "workspace"}, Subject: "author"}
			run, err := svc.Start(ctx, p, StartRequest{URI: "workflow://notify", Key: "message"})
			require.NoError(t, err)
			_, err = svc.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			expire := func() {
				_, err := db.Exec("UPDATE workflow_dispatch SET lease_until=CURRENT_TIMESTAMP WHERE dispatch_kind='message'")
				require.NoError(t, err)
			}
			switch tc.name {
			case "expired during lookup":
				host.afterLookup = expire
			case "expired after send":
				host.beforeReturn = expire
			case "rollback after receipt":
				_, err = db.Exec("CREATE TRIGGER message_fault BEFORE INSERT ON workflow_event BEGIN SELECT RAISE(ABORT,'transition interrupted'); END")
				require.NoError(t, err)
			case "unavailable readback":
				host.lookupErr = errors.New("mailbox unavailable")
			}
			ok, err := svc.WorkNext(ctx, time.Minute)
			require.Error(t, err)
			require.False(t, ok)
			var got snapshot
			got.Sends = host.sends
			err = db.QueryRow("SELECT r.status,s.status,d.status,r.state_version,(SELECT count(*) FROM workflow_step_run) FROM workflow_run r JOIN workflow_step_run s ON r.run_id=s.run_id JOIN workflow_dispatch d ON d.visit_id=s.visit_id WHERE d.dispatch_kind='message' AND d.receipt_ref IS NULL").Scan(&got.Run, &got.Visit, &got.Delivery, &got.Version, &got.Visits)
			require.NoError(t, err)
			assert.EqualValues(t, tc.want, got)
			_, err = db.Exec("DROP TRIGGER IF EXISTS message_fault")
			require.NoError(t, err)
			host.afterLookup = nil
			host.lookupErr = nil
			host.beforeReturn = nil
			expire()
			for range 2 {
				ok, err = svc.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				require.True(t, ok)
			}
			done, err := svc.Get(ctx, p, run.ID)
			require.NoError(t, err)
			assert.EqualValues(t, []any{"completed", "notified", 4, 1}, []any{done.Status, done.BusinessState, done.Version, host.sends})
		})
	}
}

type fileMessageHost struct {
	messageTestHost
	received []BoundReference
}

func (h *fileMessageHost) AdmitAttachment(_ context.Context, p Principal, _ *Revision, input AttachmentInput) (*AdmittedAttachment, error) {
	return &AdmittedAttachment{Target: input.Target, Revision: "1", Owner: p.Subject, PolicyRef: "review", Fingerprint: digest(input.Target)}, nil
}
func (*fileMessageHost) AuthorizeReference(context.Context, Principal, ReferenceAccess) (bool, error) {
	return true, nil
}
func (h *fileMessageHost) EnsureMessage(ctx context.Context, m MessageDelivery) (string, error) {
	h.received = m.Attachments
	return h.messageTestHost.EnsureMessage(ctx, m)
}

func TestMessageUsesLatestReviewOutputs(t *testing.T) {
	const document = `{"schemaVersion":1,"start":"review","tasks":{"ask":{"kind":"human","outcomes":["again","send"]},"notice":{"kind":"message","outcomes":["sent"]},"finish":{"kind":"terminal"}},"steps":{"review":{"task":"ask","maxVisits":2,"performer":{"kind":"user","ref":"author"},"transitions":{"again":{"to":"review"},"send":{"to":"notify"}}},"notify":{"task":"notice","message":{"recipient":"reader","body":"Final review","attachments":[{"step":"review","port":"draft"}]},"transitions":{"sent":{"to":"done"}}},"done":{"task":"finish"}}}`
	second := []AttachmentInput{{Port: "draft", Target: "file://second", Visibility: "public"}}
	for _, tc := range []struct {
		name                   string
		second                 []AttachmentInput
		want                   string
		changeRevision, legacy bool
	}{
		{name: "replaced draft", second: second, want: "file://second"},
		{name: "second review omitted draft"},
		{name: "changed revision under queued binding", second: second, want: "file://second", changeRevision: true},
		{name: "existing message with ID-only bindings", second: second, want: "file://second", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "outputs.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.Exec(schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			host := &fileMessageHost{messageTestHost: messageTestHost{decisionTestHost: decisionTestHost{document: []byte(document)}}}
			svc, err := NewService(store, host)
			require.NoError(t, err)
			p := Principal{Subject: "author", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			run, err := svc.Start(ctx, p, StartRequest{URI: "workflow://review", Key: "start"})
			require.NoError(t, err)
			for i, outcome := range []string{"again", "send"} {
				_, err = svc.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				page, err := svc.ListAssignments(ctx, p, AssignmentRequest{})
				require.NoError(t, err)
				require.Len(t, page.Tasks, 1)
				task := page.Tasks[0]
				attachments := tc.second
				if i == 0 {
					attachments = []AttachmentInput{{Port: "draft", Target: "file://first", Visibility: "public"}}
				}
				_, err = svc.Respond(ctx, p, DecisionRequest{TaskID: task.ID, Key: outcome, Outcome: outcome, ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion, Attachments: attachments})
				require.NoError(t, err)
			}
			_, err = svc.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			if tc.want == "" {
				state, err := svc.Get(ctx, p, run.ID)
				require.NoError(t, err)
				more, err := svc.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				assert.EqualValues(t, []any{"failed", false, 0}, []any{state.Status, more, host.sends})
				return
			}
			if tc.legacy {
				_, err = db.Exec("UPDATE workflow_dispatch SET request_bytes=CAST(json_remove(request_bytes, '$.files[0].identity') AS BLOB) WHERE dispatch_kind='message'")
				require.NoError(t, err)
			}
			if tc.changeRevision {
				_, err = db.Exec("UPDATE workflow_value SET target_revision=? WHERE target_ref=?", []byte("2"), tc.want)
				require.NoError(t, err)
				_, err = svc.WorkNext(ctx, time.Minute)
				require.ErrorIs(t, err, ErrAttachment)
				assert.EqualValues(t, 0, host.sends)
				_, err = db.Exec("UPDATE workflow_value SET target_revision=? WHERE target_ref=?", []byte("1"), tc.want)
				require.NoError(t, err)
				_, err = db.Exec("UPDATE workflow_dispatch SET lease_until=CURRENT_TIMESTAMP WHERE dispatch_kind='message'")
				require.NoError(t, err)
			}
			_, err = svc.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.Len(t, host.received, 1)
			assert.EqualValues(t, tc.want, host.received[0].Target)
		})
	}
}
