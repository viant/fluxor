package preview

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSavedRevisionPreview(t *testing.T) {
	document := []byte(`{"schemaVersion":1,"start":"review","tasks":{"ask":{"kind":"human","outcomes":["send"]},"finish":{"kind":"terminal"}},"steps":{"review":{"task":"ask","performer":{"kind":"group","ref":"design"},"transitions":{"send":{"to":"owner"}}},"owner":{"task":"ask","performer":{"kind":"user","ref":"ada"},"transitions":{"send":{"to":"done","businessState":"approved"}}},"done":{"task":"finish"}}}`)
	ctx := context.Background()
	run := func(decisions ...Choice) (*Result, error) {
		return Run(ctx, "workflow://test/design", "working", document, Scenario{Decisions: decisions})
	}
	one, err := run(Choice{"review", "send"})
	require.NoError(t, err)
	require.Equal(t, "waiting", one.Run.Status)
	require.Equal(t, "owner", one.Pending.Step)
	finished, err := run(Choice{"review", "send"}, Choice{"owner", "send"})
	require.NoError(t, err)
	require.Nil(t, finished.Pending)
	require.Equal(t, "approved", finished.Run.BusinessState)
	require.Equal(t, "completed", finished.Run.Status)
	require.Equal(t, []Visit{{Step: "review", Kind: "human", Outcome: "send"}, {Step: "owner", Kind: "human", Outcome: "send"}, {Step: "done", Kind: "terminal"}}, finished.Path)
	_, err = run(Choice{"owner", "send"})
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
