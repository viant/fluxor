package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/viant/fluxor/internal/workflow/start"
)

// ExecutorPin identifies the exact agent and optional playbook admitted by the
// host for an AI placement in the workflow's cohort.
type ExecutorPin struct {
	AgentProvider    string `json:"agentProvider,omitempty"`
	AgentHash        string `json:"agentHash,omitempty"`
	PlaybookProvider string `json:"playbookProvider,omitempty"`
	AgentURI         string `json:"agentUri"`
	AgentRevision    string `json:"agentRevision"`
	PlaybookURI      string `json:"playbookUri,omitempty"`
	PlaybookRevision string `json:"playbookRevision,omitempty"`
	PlaybookHash     string `json:"playbookHash,omitempty"`
}

func (pin ExecutorPin) validate(p *Performer) error {
	if p == nil || pin.AgentURI != p.Ref || !identifier(pin.AgentRevision, 255) || pin.PlaybookURI != p.Playbook {
		return errors.New("executor selection differs from the declared performer or lacks a revision")
	}
	if pin.AgentHash != "" {
		hash, err := hex.DecodeString(pin.AgentHash)
		if err != nil || len(hash) != sha256.Size {
			return errors.New("invalid pinned agent fingerprint")
		}
	}
	if p.Playbook == "" {
		if pin.PlaybookHash != "" || pin.PlaybookRevision != "" || pin.PlaybookProvider != "" {
			return errors.New("unexpected playbook revision")
		}
		return nil
	}
	hash, err := hex.DecodeString(pin.PlaybookHash)
	if err != nil || len(hash) != sha256.Size || !identifier(pin.PlaybookRevision, 255) {
		return errors.New("missing or invalid pinned playbook revision")
	}
	return nil
}

func validateExecutors(graph *Definition, pins map[string]ExecutorPin) error {
	count := 0
	for node, step := range graph.Steps {
		if graph.Tasks[step.Task].Kind != "ai" {
			continue
		}
		count++
		if err := pins[node].validate(step.Performer); err != nil {
			return fmt.Errorf("AI step %q: %w", node, err)
		}
	}
	if count != len(pins) {
		return errors.New("admitted executor without a matching AI placement")
	}
	return nil
}

func (pin ExecutorPin) setFirstVisit(visit *start.StepRun) {
	visit.SetExecutorAgentUri(&pin.AgentURI)
	visit.SetExecutorAgentRevision([]byte(pin.AgentRevision))
	if pin.PlaybookURI != "" {
		raw, _ := hex.DecodeString(pin.PlaybookHash) // checked at admission
		visit.SetPlaybookUri(&pin.PlaybookURI)
		visit.SetPlaybookRevision([]byte(pin.PlaybookRevision))
		visit.SetPlaybookHash(raw)
	}
}

func successorExecutor(checkpoint []byte, graph *Definition, node string) (ExecutorPin, error) {
	step := graph.Steps[node]
	if graph.Tasks[step.Task].Kind != "ai" {
		return ExecutorPin{}, nil
	}
	var cp runCheckpoint
	if err := json.Unmarshal(checkpoint, &cp); err != nil {
		return ExecutorPin{}, err
	}
	pin := cp.Executors[node]
	return pin, pin.validate(step.Performer)
}
