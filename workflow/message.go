package workflow

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/google/uuid"
	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/messagefiles"
	"github.com/viant/fluxor/internal/workflow/sendintent"
)

// MessageDelivery identifies one durable delivery in its original account.
// DispatchID stays stable across worker crashes and lease takeovers.
type MessageDelivery struct {
	Files                      []MessageFileID
	Attachments                []BoundReference
	Sender                     Principal
	RunID, VisitID, DispatchID string
	RunPolicy, StepPolicy      string
	Message                    Message
}

// MessageChannel authenticates the sender and recipient within the supplied scope.
// LookupMessage returns the remote receipt, or an empty string only for confirmed
// absence. EnsureMessage must deduplicate by scope and dispatch ID, including
// concurrent calls, and return a receipt for the exact request.
type MessageChannel interface {
	LookupMessage(context.Context, MessageDelivery) (string, error)
	EnsureMessage(context.Context, MessageDelivery) (string, error)
}

type MessageFileID struct {
	BindingID string `json:"bindingId"`
	ValueID   string `json:"valueId"`
}
type messageIntent struct {
	Message Message      `json:"message"`
	Files   []pinnedFile `json:"files,omitempty"`
}

// Pin selected port slots before entering the wait. Reacquiring a lease uses
// the stored IDs even when a newer visit produces new files at the same port.
func (d *Database) messageRequest(ctx context.Context, lease *DispatchLease, message Message, outcomes []string) ([]byte, error) {
	if message.DeliveredOutcome == "" {
		message.DeliveredOutcome = outcomes[0]
	}
	files, err := d.pinFiles(ctx, lease, message.Attachments)
	if err != nil {
		return nil, err
	}
	return json.Marshal(messageIntent{Message: message, Files: files})
}

func (d *Database) filesAtPort(ctx context.Context, lease *DispatchLease, port OutputPort) ([]*messagefiles.File, error) {
	in := &messagefiles.MessagefilesInput{}
	in.SetScopeID(lease.ScopeID)
	in.SetRunID([]byte(lease.RunID))
	in.SetPort([]byte(port.Port))
	in.SetNodeHex(hexText(port.Step))
	out, err := d.invoke(ctx, "GET", "messagefiles", in)
	if err != nil {
		return nil, err
	}
	files := out.(*messagefiles.MessagefilesOutput).Files
	if len(files) == 0 {
		return nil, fmt.Errorf("%w: %w: missing attachment port %s", errMissingInput, ErrAttachment, port.Port)
	}
	return files, nil
}

func queueEffect(data *dml.Data, lease *DispatchLease, kind string, payload []byte) error {
	in := &sendintent.SendintentInput{Kind: kind, ScopeHex: hex.EncodeToString(lease.ScopeID), RunHex: hexText(lease.RunID), VisitHex: hexText(lease.VisitID), DispatchHex: hexText(uuid.NewString()), RequestHex: hex.EncodeToString(payload)}
	return sendintent.NewSendintentHandlerQueueStatement(data, in, &sendintent.SendintentOutput{})
}

func (s *Service) deliverMessage(ctx context.Context, lease *DispatchLease) error {
	visit, err := s.loadEffect(ctx, lease, "message")
	if err != nil {
		return err
	}
	row, graph, step := visit.row, visit.graph, visit.step
	var intent messageIntent
	if err := json.Unmarshal(row.RequestBytes, &intent); err != nil {
		return err
	}
	message := intent.Message
	declared := *step.Message
	if declared.DeliveredOutcome == "" {
		declared.DeliveredOutcome = graph.Tasks[step.Task].Outcomes[0]
	}
	if !reflect.DeepEqual(message, declared) || (len(declared.Attachments) == 0) != (len(intent.Files) == 0) {
		return errors.New("workflow delivery differs from its pinned definition")
	}
	transition, err := s.effectTransition(ctx, visit, message.DeliveredOutcome)
	if errors.Is(err, ErrDecisionInput) {
		// The fixed delivery outcome cannot open another visit. No send has occurred.
		return s.finishEffect(ctx, visit, "", nil, nil)
	}
	if err != nil {
		return err
	}
	channel, ok := s.host.(MessageChannel)
	if !ok {
		return errors.New("workflow message channel unavailable")
	}
	sender := visit.principal()
	delivery := MessageDelivery{Sender: sender, RunID: lease.RunID, VisitID: lease.VisitID, DispatchID: lease.DispatchID, RunPolicy: row.RunPolicy, StepPolicy: *row.PolicyRef, Message: message}
	for _, file := range intent.Files {
		delivery.Files = append(delivery.Files, file.MessageFileID)
	}
	receipt, err := channel.LookupMessage(ctx, delivery)
	if err != nil {
		return fmt.Errorf("reconcile workflow message: %w", err)
	}
	if receipt == "" {
		if len(intent.Files) > 0 {
			delivery.Attachments, err = s.messageAttachments(ctx, sender, lease.RunID, message.Recipient, intent.Files)
			if err != nil {
				return err
			}
		}
		if _, err := s.db.leasedEffectEntry(ctx, lease); err != nil {
			return err
		}
		receipt, err = channel.EnsureMessage(ctx, delivery)
		if err != nil {
			return fmt.Errorf("deliver workflow message: %w", err)
		}
	}
	if !identifier(receipt, 4096) {
		return errors.New("workflow message channel returned an invalid receipt")
	}
	return s.finishEffect(ctx, visit, receipt, transition, nil)
}

// Both the sender and the recipient must currently see every selected binding.
// Missing access to one file prevents the entire delivery.
func (s *Service) messageAttachments(ctx context.Context, sender Principal, runID, recipient string, files []pinnedFile) ([]BoundReference, error) {
	selected := make(map[MessageFileID]bool, len(files))
	for _, file := range files {
		selected[file.MessageFileID] = true
	}
	read := func(p Principal) (map[MessageFileID]BoundReference, error) {
		row, access, err := s.read(ctx, p, runID)
		if err != nil {
			return nil, err
		}
		refs, err := s.references(ctx, p, row.ScopeId, row.RunId, "", access, selected)
		if err != nil {
			return nil, err
		}
		found := make(map[MessageFileID]BoundReference, len(refs))
		for _, ref := range refs {
			found[MessageFileID{BindingID: ref.BindingID, ValueID: ref.ValueID}] = ref
		}
		return found, nil
	}
	from, err := read(sender)
	if err != nil {
		return nil, err
	}
	to, err := read(Principal{Scope: sender.Scope, Subject: recipient})
	if err != nil {
		return nil, err
	}
	result := make([]BoundReference, 0, len(files))
	for _, file := range files {
		a, allowed := from[file.MessageFileID]
		b, visible := to[file.MessageFileID]
		if !allowed || !visible || a != b {
			return nil, errors.New("workflow message attachment unavailable to sender or recipient")
		}
		// Older queued messages stored only the two IDs.
		if file.Identity != "" && file.Identity != fileIdentity(b.Kind, b.Target, b.Revision, b.Fingerprint) {
			return nil, fmt.Errorf("%w: message attachment changed after queueing", ErrAttachment)
		}
		result = append(result, b)
	}
	return result, nil
}
