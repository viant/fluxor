package preview

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSavedRevisionPreview(t *testing.T) {
	document := []byte(`{"schemaVersion":1,"start":"review","tasks":{"ask":{"kind":"human","outcomes":["send"]},"finish":{"kind":"terminal"}},"steps":{"review":{"task":"ask","performer":{"kind":"group","ref":"design"},"transitions":{"send":{"to":"owner"}}},"owner":{"task":"ask","performer":{"kind":"user","ref":"ada"},"transitions":{"send":{"to":"done","businessState":"approved"}}},"done":{"task":"finish"}}}`)
	ctx := context.Background()
	run := func(decisions ...Choice) (*Result, error) {
		return Run(ctx, "workflow://test/design", "working", document, Scenario{Decisions: decisions})
	}
	one, err := run(Choice{Step: "review", Outcome: "send"})
	require.NoError(t, err)
	require.Equal(t, "waiting", one.Run.Status)
	require.Equal(t, "owner", one.Pending.Step)
	finished, err := run(Choice{Step: "review", Outcome: "send"}, Choice{Step: "owner", Outcome: "send"})
	require.NoError(t, err)
	require.Nil(t, finished.Pending)
	require.Equal(t, "approved", finished.Run.BusinessState)
	require.Equal(t, "completed", finished.Run.Status)
	require.Equal(t, []Visit{{Step: "review", Kind: "human", Outcome: "send"}, {Step: "owner", Kind: "human", Outcome: "send"}, {Step: "done", Kind: "terminal"}}, finished.Path)
	_, err = run(Choice{Step: "owner", Outcome: "send"})
	require.ErrorContains(t, err, "current step is")
}

func TestMessagePreview(t *testing.T) {
	const document = `{"schemaVersion":1,"start":"notify","tasks":{"notice":{"kind":"message","outcomes":["delivered"]},"finish":{"kind":"terminal"}},"steps":{"notify":{"task":"notice","message":{"recipient":"reader","body":"Review accepted"},"transitions":{"delivered":{"to":"done","businessState":"notified"}}},"done":{"task":"finish"}}}`
	result, err := Run(context.Background(), "workflow://notify", "saved", []byte(document), Scenario{})
	require.NoError(t, err)
	require.Len(t, result.Path, 2)
	require.EqualValues(t, []string{"completed", "notified", "reader", "Review accepted", "delivered"}, []string{result.Run.Status, result.Run.BusinessState, result.Path[0].Message.Recipient, result.Path[0].Message.Body, result.Path[0].Outcome})
}

func TestAgentSampleUsesRuntimeOutputContract(t *testing.T) {
	doc := []byte(`{"schemaVersion":1,"start":"review","tasks":{"review":{"kind":"ai","outputs":{"summary":"string"},"outcomes":["accept"]},"done":{"kind":"terminal"}},"steps":{"review":{"task":"review","performer":{"kind":"agent","ref":"agent://fixture/review","playbook":"playbook://fixture/draft"},"transitions":{"accept":{"to":"done"}}},"done":{"task":"done"}}}`)
	for _, tc := range []struct {
		name   string
		output string
		want   string
	}{
		{"inspect", "", "waiting"}, {"typed response", `"accepted"`, "completed"}, {"wrong response type", "42", "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scenario := Scenario{}
			if tc.output != "" {
				scenario.AgentResults = []AgentSample{{Step: "review", Outcome: "accept", Outputs: map[string]json.RawMessage{"summary": json.RawMessage(tc.output)}}}
			}
			result, err := Run(context.Background(), "workflow://fixture/review", "working", doc, scenario)
			require.NoError(t, err)
			require.EqualValues(t, tc.want, result.Run.Status)
			if tc.output == "" {
				require.EqualValues(t, "agent://fixture/review", result.PendingAgent.Performer.Ref)
			}
		})
	}
}

func TestPreviewFileRevision(t *testing.T) {
	document := []byte(`{"schemaVersion":1,"start":"check","tasks":{"review":{"kind":"human","outcomes":["accept"]},"end":{"kind":"terminal"}},"steps":{"check":{"task":"review","reviewAttachments":[{"port":"brief"}],"performer":{"kind":"user","ref":"reviewer"},"transitions":{"accept":{"to":"done"}}},"done":{"task":"end"}}}`)
	scenario := Scenario{Files: []SampleFile{
		{Port: "brief", Name: "review.pdf", Revision: "r7", Content: "review-7"},
		{Port: "brief", Kind: "document", Name: "brief", Revision: "r2", Content: "authored document"},
		{Port: "brief", Kind: "link", URL: "https://example.test/source"},
	}}
	result, err := Run(context.Background(), "workflow://test/brief", "working", document, scenario)
	require.NoError(t, err)
	require.NotNil(t, result.Pending)
	require.Len(t, result.Pending.References, 3)
	ref := result.Pending.References[0]
	require.EqualValues(t, []any{"preview://files/review.pdf", "r7", "private", false}, []any{ref.Target, ref.Revision, ref.Visibility, result.Pending.ReviewIncomplete})
	documentRef, link := result.Pending.References[1], result.Pending.References[2]
	require.EqualValues(t, []string{"document", "r2", "link", "https://example.test/source", "", ""}, []string{documentRef.Kind, documentRef.Revision, link.Kind, link.Target, link.Revision, link.Fingerprint})
	scenario.Decisions = []Choice{{Step: "check", Outcome: "accept"}}
	result, err = Run(context.Background(), "workflow://test/brief", "working", document, scenario)
	require.NoError(t, err)
	require.EqualValues(t, "completed", result.Run.Status)
}

func TestReviewAgentDocument(t *testing.T) {
	doc := []byte(`{"schemaVersion":1,"start":"draft","tasks":{"draft":{"kind":"ai","outputs":{"brief":"document","summary":"string"},"outcomes":["ready"]},"review":{"kind":"human","outcomes":["approve"]},"done":{"kind":"terminal"}},"steps":{"draft":{"task":"draft","performer":{"kind":"agent","ref":"agent://editor"},"transitions":{"ready":{"to":"review"}}},"review":{"task":"review","performer":{"kind":"role","ref":"reviewers"},"reviewAttachments":[{"step":"draft","port":"brief"}],"transitions":{"approve":{"to":"done"}}},"done":{"task":"done"}}}`)
	input := SampleFile{Kind: "document", Name: "brief", Revision: "7", Content: "first draft", Port: "brief"}
	sample := AgentSample{Step: "draft", Outcome: "ready", Outputs: map[string]json.RawMessage{"summary": json.RawMessage(`"ready for review"`)}, Files: []SampleFile{input}}
	scenario := Scenario{AgentResults: []AgentSample{sample}}
	run := func() *Result {
		r, err := Run(context.Background(), "workflow://document", "v1", doc, scenario)
		require.NoError(t, err)
		return r
	}
	result := run()
	require.NotNil(t, result.Pending)
	require.False(t, result.Pending.ReviewIncomplete)
	require.Len(t, result.Pending.References, 1)
	ref := result.Pending.References[0]
	require.Equal(t, []string{"document", "preview://files/brief", "7", "private"}, []string{ref.Kind, ref.Target, ref.Revision, ref.Visibility})
	scenario.Decisions = []Choice{{Step: "review", Outcome: "approve"}}
	require.Equal(t, "completed", run().Run.Status)
	// A run input owned by the author cannot be returned under the agent's authority.
	scenario.Files = []SampleFile{input}
	scenario.Decisions = nil
	scenario.AgentResults[0].Files = nil
	scenario.AgentResults[0].Outputs["brief"] = json.RawMessage(`{"target":"preview://files/brief","revision":"7"}`)
	result = run()
	require.Equal(t, "failed", result.Run.Status)
	require.Nil(t, result.Pending)
}

func TestMessagePreviewAtVisitLimit(t *testing.T) {
	document, err := os.ReadFile("../../e2e/regression/cases/020_message_visit_limit/definition.json")
	require.NoError(t, err)
	result, err := Run(t.Context(), "workflow://reminder", "1", document, Scenario{})
	require.NoError(t, err)
	require.Len(t, result.Path, 2)
	require.NotNil(t, result.Path[0].Message)
	require.EqualValues(t, []any{"failed", "repeat", "Review reminder", "notify", "", true}, []any{result.Run.Status, result.Path[0].Outcome, result.Path[0].Message.Body, result.Path[1].Step, result.Path[1].Outcome, result.Path[1].Message == nil})
}

func TestAgentFailureReview(t *testing.T) {
	document, err := os.ReadFile("../../e2e/regression/cases/021_agent_failure_review/definition.json")
	require.NoError(t, err)
	for _, tc := range []struct {
		name          string
		sample        AgentSample
		decisions     []Choice
		status, state string
	}{
		{"executor failure opens review", AgentSample{Step: "classify", ErrorCode: "executor_failed"}, nil, "waiting", "needs_review"},
		{"human completes recovery", AgentSample{Step: "classify", ErrorCode: "executor_failed"}, []Choice{{Step: "review", Outcome: "approve"}}, "completed", "accepted"},
		{"success bypasses review", AgentSample{Step: "classify", Outcome: "ready", Outputs: map[string]json.RawMessage{"summary": json.RawMessage(`"classified"`)}}, nil, "completed", ""},
		{"missing required result", AgentSample{Step: "classify", Outcome: "ready"}, nil, "failed", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := Run(t.Context(), "workflow://test/review", "working", document, Scenario{AgentResults: []AgentSample{tc.sample}, Decisions: tc.decisions})
			require.NoError(t, err)
			assert.EqualValues(t, []string{tc.status, tc.state}, []string{result.Run.Status, result.Run.BusinessState})
		})
	}
}

func TestAgentConsumesEarlierDocumentRevision(t *testing.T) {
	doc := []byte(`{
		"schemaVersion":1,"start":"draft",
		"tasks":{"draft":{"kind":"ai","outputs":{"brief":"document"},"outcomes":["ready"]},"check":{"kind":"ai","outcomes":["accept"]},"finish":{"kind":"terminal"}},
		"steps":{
			"draft":{"task":"draft","performer":{"kind":"agent","ref":"agent://editor"},"transitions":{"ready":{"to":"check"}}},
			"check":{"task":"check","performer":{"kind":"agent","ref":"agent://reviewer"},"inputAttachments":[{"step":"draft","port":"brief"},{"port":"source"}],"transitions":{"accept":{"to":"done"}}},
			"done":{"task":"finish"}
		}
	}`)
	scenario := Scenario{
		Files: []SampleFile{{Port: "source", Kind: "link", URL: "https://example.test/source"}},
		AgentResults: []AgentSample{
			{Step: "draft", Outcome: "ready", Files: []SampleFile{{Port: "brief", Kind: "document", Name: "report", Revision: "7", Content: "draft revision seven"}}},
			{Step: "check", Outcome: "accept"},
		},
	}
	result, err := Run(context.Background(), "workflow://test/document-handoff", "1", doc, scenario)
	require.NoError(t, err)
	require.Equal(t, "completed", result.Run.Status)
	require.Len(t, result.Path, 3)
	require.Empty(t, result.Path[0].AgentAttachments)
	files := result.Path[1].AgentAttachments
	require.Len(t, files, 2)
	require.Equal(t, []string{"brief", "preview://files/report", "7", "private"}, []string{files[0].Port, files[0].Target, files[0].Revision, files[0].Visibility})
	require.NotEmpty(t, files[0].VisitID)
	require.Equal(t, []string{"source", "https://example.test/source", ""}, []string{files[1].Port, files[1].Target, files[1].VisitID})
}

func TestMissingVisitInput(t *testing.T) {
	for _, tc := range []struct {
		name, kind, config string
	}{
		{"AI scalar", "ai", `"performer":{"kind":"agent","ref":"agent://reviewer"},"inputs":{"subject":"missing"}`},
		{"AI file", "ai", `"performer":{"kind":"agent","ref":"agent://reviewer"},"inputAttachments":[{"port":"missing"}]`},
		{"review file", "human", `"performer":{"kind":"user","ref":"reviewer"},"reviewAttachments":[{"port":"missing"}]`},
		{"message file", "message", `"message":{"recipient":"reviewer","body":"Submission","attachments":[{"port":"missing"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := []byte(`{"schemaVersion":1,"start":"submit","tasks":{"submit":{"kind":"` + tc.kind + `","outcomes":["done"]},"finish":{"kind":"terminal"}},"steps":{"submit":{"task":"submit",` + tc.config + `,"transitions":{"done":{"to":"finish"}}},"finish":{"task":"finish"}}}`)
			result, err := Run(t.Context(), "workflow://missing-input", "1", doc, Scenario{})
			require.NoError(t, err)
			require.EqualValues(t, "failed", result.Run.Status)
			require.EqualValues(t, []Visit{{Step: "submit", Kind: tc.kind}}, result.Path)
			require.Nil(t, result.Pending)
			require.Nil(t, result.PendingAgent)
		})
	}
}

func TestHumanFileReworkPreview(t *testing.T) {
	document, err := os.ReadFile("../../e2e/regression/cases/024_document_rework/definition.json")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, revised, wantError string
	}{
		{"amended draft delivered", "8", ""},
		{"conflicting bytes at same revision", "7", "conflicting sample file revision"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scenario := Scenario{
				Files: []SampleFile{
					{Port: "source", Kind: "document", Name: "request", Revision: "2", Content: "draft the notice"},
					{Port: "evidence", Name: "appendix.pdf", Revision: "1", Content: "evidence"},
					{Port: "link", Kind: "link", URL: "https://example.test/reference", Visibility: "public"},
				},
				Decisions: []Choice{
					{Step: "draft", Outcome: "submit", Files: []SampleFile{{Kind: "document", Port: "draft", Name: "brief", Revision: "7", Content: "first draft"}}},
					{Step: "review", Outcome: "revise"},
					{Step: "draft", Outcome: "submit", Files: []SampleFile{{Kind: "document", Port: "draft", Name: "brief", Revision: tc.revised, Content: "amended draft", Visibility: "public"}}},
					{Step: "review", Outcome: "approve"},
				},
			}
			result, err := Run(t.Context(), "workflow://example/rework", "working", document, scenario)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Len(t, result.Path, 6)
			first, second, delivery := result.Path[1], result.Path[3], result.Path[4]
			require.Len(t, first.ReviewedFiles, 2)
			require.Len(t, second.ReviewedFiles, 2)
			require.Len(t, delivery.MessageAttachments, 2)
			assert.EqualValues(t, []string{"completed", "delivered", "7", "8", "public", "https://example.test/reference"},
				[]string{result.Run.Status, result.Run.BusinessState, first.ReviewedFiles[0].Revision, second.ReviewedFiles[0].Revision, delivery.MessageAttachments[0].Visibility, delivery.MessageAttachments[1].Target})
			assert.EqualValues(t, second.ReviewedFiles[0], delivery.MessageAttachments[0])
			assert.NotEqual(t, first.ReviewedFiles[0].Fingerprint, second.ReviewedFiles[0].Fingerprint)
		})
	}
}
