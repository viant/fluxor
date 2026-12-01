// Package definition defines the Fluxor workflow document used by authoring and execution.
package definition

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Definition is the published graph. Step IDs identify placements; each step can
// reuse the same task with different bindings, performers and outcome edges.
type Definition struct {
	SchemaVersion int             `json:"schemaVersion"`
	Start         string          `json:"start"`
	Tasks         map[string]Task `json:"tasks"`
	Steps         map[string]Step `json:"steps"`
	Layout        *Layout         `json:"layout,omitempty"`
}

// Layout stores authoring coordinates independently of task and transition identity.
type Layout struct {
	Steps map[string]Position `json:"steps,omitempty"`
}
type Position struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

type Task struct {
	Outputs  map[string]string `json:"outputs,omitempty"`
	Kind     string            `json:"kind"`
	Outcomes []string          `json:"outcomes,omitempty"`
}

type Step struct {
	Task        string                `json:"task"`
	Message     *Message              `json:"message,omitempty"`
	Performer   *Performer            `json:"performer,omitempty"`
	Transitions map[string]Transition `json:"transitions,omitempty"`
	Inputs      map[string]string     `json:"inputs,omitempty"`
	MaxVisits   int                   `json:"maxVisits,omitempty"`
}

// Message identifies the recipient in the run's account and the text to deliver.
// MessagePort selects a run input or the latest completed visit of a step.
type MessagePort struct {
	Step string `json:"step,omitempty"`
	Port string `json:"port"`
}
type Message struct {
	Attachments      []MessagePort `json:"attachments,omitempty"`
	Recipient        string        `json:"recipient"`
	Body             string        `json:"body"`
	DeliveredOutcome string        `json:"deliveredOutcome,omitempty"`
}

type Performer struct {
	Kind     string `json:"kind"`
	Ref      string `json:"ref"`
	Playbook string `json:"playbook,omitempty"`
}

type Transition struct {
	To            string `json:"to"`
	BusinessState string `json:"businessState,omitempty"`
}

// Decode is shared by publication, admission and restart.
func Decode(document []byte) (*Definition, error) {
	var def Definition
	if err := json.Unmarshal(document, &def); err != nil {
		return nil, err
	}
	if err := def.Validate(); err != nil {
		return nil, err
	}
	return &def, nil
}

func (d *Definition) Validate() error {
	if d.SchemaVersion != 1 {
		return fmt.Errorf("unsupported workflow schema version %d", d.SchemaVersion)
	}
	if _, ok := d.Steps[d.Start]; !ok {
		return fmt.Errorf("unknown starting step %q", d.Start)
	}
	for id, task := range d.Tasks {
		if !identifier(id, 255) {
			return fmt.Errorf("invalid task ID %q", id)
		}
		for port, kind := range task.Outputs {
			if task.Kind != "ai" || !identifier(port, 255) {
				return fmt.Errorf("task %q has invalid output port %q", id, port)
			}
			switch kind {
			case "string", "number", "boolean", "object", "array", "json":
			default:
				return fmt.Errorf("task %q has unsupported output type %q", id, kind)
			}
		}
		switch task.Kind {
		case "human", "ai", "message":
			if len(task.Outcomes) == 0 {
				return fmt.Errorf("task %q requires an outcome", id)
			}
		case "terminal":
			if len(task.Outcomes) != 0 {
				return fmt.Errorf("terminal task %q has outcomes", id)
			}
		default:
			return fmt.Errorf("unknown kind %q for task %q", task.Kind, id)
		}
		seen := map[string]bool{}
		for _, outcome := range task.Outcomes {
			if !identifier(outcome, 128) || seen[outcome] {
				return fmt.Errorf("invalid or duplicate outcome %q in task %q", outcome, id)
			}
			seen[outcome] = true
		}
	}
	for id, step := range d.Steps {
		task, ok := d.Tasks[step.Task]
		if !identifier(id, 255) || !ok {
			return fmt.Errorf("invalid step %q or unknown task %q", id, step.Task)
		}
		if step.Message != nil && task.Kind != "message" {
			return fmt.Errorf("step %q cannot deliver a message", id)
		}
		p := step.Performer
		switch task.Kind {
		case "human":
			if p == nil || !identifier(p.Ref, 255) || (p.Kind != "user" && p.Kind != "role" && p.Kind != "group") || p.Playbook != "" {
				return fmt.Errorf("step %q requires a human assignee", id)
			}
		case "message":
			if p != nil || step.Message == nil || !identifier(step.Message.Recipient, 255) || !identifier(step.Message.Body, 65536) {
				return fmt.Errorf("step %q requires a message recipient and body", id)
			}
			ports := map[MessagePort]bool{}
			for _, port := range step.Message.Attachments {
				_, exists := d.Steps[port.Step]
				if !identifier(port.Port, 255) || ports[port] || (port.Step != "" && !exists) {
					return fmt.Errorf("step %q contains an invalid message attachment port", id)
				}
				ports[port] = true
			}
			if step.Message.DeliveredOutcome == "" && len(task.Outcomes) != 1 {
				return fmt.Errorf("step %q requires a delivered outcome", id)
			}
			if step.Message.DeliveredOutcome != "" {
				if _, ok := step.Transitions[step.Message.DeliveredOutcome]; !ok {
					return fmt.Errorf("step %q has an unknown delivered outcome", id)
				}
			}
		case "ai":
			for port, input := range step.Inputs {
				if !identifier(port, 255) || !identifier(input, 255) {
					return fmt.Errorf("step %q has invalid input binding", id)
				}
			}
			if p == nil || p.Kind != "agent" || p.Ref == "" {
				return fmt.Errorf("step %q requires an agent", id)
			}
		default:
			if p != nil {
				return fmt.Errorf("step %q does not take a performer", id)
			}
		}
		if step.MaxVisits < 0 || len(step.Transitions) != len(task.Outcomes) {
			return fmt.Errorf("step %q has invalid visit limit or outcome edges", id)
		}
		for _, outcome := range task.Outcomes {
			edge, ok := step.Transitions[outcome]
			if !ok {
				return fmt.Errorf("missing edge %q from %q", outcome, id)
			}
			if _, ok = d.Steps[edge.To]; !ok || len(edge.BusinessState) > 128 {
				return fmt.Errorf("invalid edge %q from %q", outcome, id)
			}
		}
	}
	// Every route must be able to reach a terminal step. Removing bounded
	// visits must also break every cycle, including cycles with an exit.
	reverse := map[string][]string{}
	exits := []string{}
	for id, step := range d.Steps {
		if d.Tasks[step.Task].Kind == "terminal" {
			exits = append(exits, id)
		}
		for _, edge := range step.Transitions {
			reverse[edge.To] = append(reverse[edge.To], id)
		}
	}
	canFinish := map[string]bool{}
	for len(exits) > 0 {
		id := exits[len(exits)-1]
		exits = exits[:len(exits)-1]
		if !canFinish[id] {
			canFinish[id] = true
			exits = append(exits, reverse[id]...)
		}
	}
	if len(canFinish) != len(d.Steps) {
		return fmt.Errorf("workflow contains steps without a route to a terminal step")
	}
	reached := map[string]bool{}
	var walk func(string)
	walk = func(id string) {
		if reached[id] {
			return
		}
		reached[id] = true
		for _, e := range d.Steps[id].Transitions {
			walk(e.To)
		}
	}
	walk(d.Start)
	if len(reached) != len(d.Steps) {
		return fmt.Errorf("workflow contains unreachable steps")
	}
	state := map[string]uint8{}
	var cycle func(string) bool
	cycle = func(id string) bool {
		if d.Steps[id].MaxVisits > 0 || state[id] == 2 {
			return false
		}
		if state[id] == 1 {
			return true
		}
		state[id] = 1
		for _, e := range d.Steps[id].Transitions {
			if cycle(e.To) {
				return true
			}
		}
		state[id] = 2
		return false
	}
	for id := range d.Steps {
		if cycle(id) {
			return fmt.Errorf("rework cycle through %q needs a visit limit", id)
		}
	}
	return nil
}

func identifier(s string, max int) bool { return len(s) <= max && strings.TrimSpace(s) != "" }
