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
	InputAttachments  []OutputPort          `json:"inputAttachments,omitempty"`
	FailureOutcome    string                `json:"failureOutcome,omitempty"`
	ReviewAttachments []OutputPort          `json:"reviewAttachments,omitempty"`
	Task              string                `json:"task"`
	Message           *Message              `json:"message,omitempty"`
	Performer         *Performer            `json:"performer,omitempty"`
	Transitions       map[string]Transition `json:"transitions,omitempty"`
	Inputs            map[string]string     `json:"inputs,omitempty"`
	InputsFromSteps   map[string]OutputPort `json:"inputsFromSteps,omitempty"`
	TimeoutSeconds    uint32                `json:"timeoutSeconds,omitempty"`
	MaxVisits         int                   `json:"maxVisits,omitempty"`
}

// OutputPort names a port on a producing step. Message attachments can also select run inputs.
type OutputPort struct {
	Step string `json:"step,omitempty"`
	Port string `json:"port"`
}
type MessagePort = OutputPort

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
			case "string", "number", "boolean", "object", "array", "json", "attachment", "document", "link":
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
		if step.FailureOutcome != "" {
			if _, exists := step.Transitions[step.FailureOutcome]; task.Kind != "ai" || !exists {
				return fmt.Errorf("step %q needs a declared AI outcome for agent failure", id)
			}
		}
		if step.TimeoutSeconds > 0 && task.Kind != "human" {
			return fmt.Errorf("step %q declares a review timeout without a human reviewer", id)
		}
		if step.Message != nil && task.Kind != "message" {
			return fmt.Errorf("step %q cannot deliver a message", id)
		}
		if len(step.InputsFromSteps) > 0 && task.Kind != "ai" {
			return fmt.Errorf("step %q binds an agent input without an AI task", id)
		}
		if len(step.InputAttachments) > 0 {
			if task.Kind != "ai" {
				return fmt.Errorf("step %q declares agent attachments without an AI task", id)
			}
			if err := d.validateAttachmentPorts(id, step.InputAttachments, true); err != nil {
				return err
			}
		}
		if len(step.ReviewAttachments) > 0 {
			if task.Kind != "human" {
				return fmt.Errorf("step %q declares review attachments without a human reviewer", id)
			}
			if err := d.validateAttachmentPorts(id, step.ReviewAttachments, true); err != nil {
				return err
			}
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
			if err := d.validateAttachmentPorts(id, step.Message.Attachments, false); err != nil {
				return err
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
			for port, source := range step.InputsFromSteps {
				producer, exists := d.Steps[source.Step]
				kind, declared := d.Tasks[producer.Task].Outputs[source.Port]
				_, duplicate := step.Inputs[port]
				if !identifier(port, 255) || !exists || !declared || IsReferenceKind(kind) || duplicate {
					return fmt.Errorf("step %q has invalid output source for input %q", id, port)
				}
				if source.Step == id || d.reachableWithoutOutput(id, source.Step) {
					return fmt.Errorf("step %q can run before source %q produces input %q", id, source.Step, port)
				}
			}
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

// A required step output must exist on every route into the consuming step.
func (d *Definition) reachableWithoutOutput(target, excluded string) bool {
	pending := []string{d.Start}
	// A failed visit produces no outputs. Follow its recovery edge until a new successful visit is required.
	source := d.Steps[excluded]
	if source.FailureOutcome != "" {
		pending = append(pending, source.Transitions[source.FailureOutcome].To)
	}
	seen := map[string]bool{excluded: true}
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[id] {
			continue
		}
		if id == target {
			return true
		}
		seen[id] = true
		for _, edge := range d.Steps[id].Transitions {
			pending = append(pending, edge.To)
		}
	}
	return false
}

func (d *Definition) validateAttachmentPorts(id string, ports []OutputPort, requiredBefore bool) error {
	seen := map[OutputPort]bool{}
	for _, port := range ports {
		source, exists := d.Steps[port.Step]
		if !identifier(port.Port, 255) || seen[port] || (port.Step != "" && !exists) {
			return fmt.Errorf("step %q contains an invalid attachment port", id)
		}
		if port.Step != "" && d.Tasks[source.Task].Kind == "ai" && !IsReferenceKind(d.Tasks[source.Task].Outputs[port.Port]) {
			return fmt.Errorf("step %q selects an undeclared agent reference port %q", id, port.Port)
		}
		if (requiredBefore || source.FailureOutcome != "") && port.Step != "" && (port.Step == id || d.reachableWithoutOutput(id, port.Step)) {
			return fmt.Errorf("step %q can run before attachment source %q", id, port.Step)
		}
		seen[port] = true
	}
	return nil
}

// IsReferenceKind reports whether an output binds an external artifact.
func IsReferenceKind(kind string) bool {
	return kind == "attachment" || kind == "document" || kind == "link"
}
