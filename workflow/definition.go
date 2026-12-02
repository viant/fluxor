package workflow

import (
	"strings"

	"github.com/viant/fluxor/workflow/definition"
)

type Definition = definition.Definition
type Task = definition.Task
type Step = definition.Step
type OutputPort = definition.OutputPort
type Message = definition.Message
type Performer = definition.Performer
type Transition = definition.Transition

func DecodeDefinition(document []byte) (*Definition, error) { return definition.Decode(document) }

func identifier(s string, max int) bool { return len(s) <= max && strings.TrimSpace(s) != "" }
