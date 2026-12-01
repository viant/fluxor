package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/viant/fluxor/workflow"
)

// The remote mailbox has a separate database from the workflow being tested.
// Its send count distinguishes receipt recovery from an idempotent second send.
type mailboxHost struct {
	host
	path        string
	loseReceipt bool
}

func (h mailboxHost) mailbox(ctx context.Context, m workflow.MessageDelivery) (*sql.DB, error) {
	if m.Sender.Scope != (workflow.Scope{Issuer: "fixture", Tenant: "tenant", Account: "account-files", Workspace: "workspace"}) || m.Sender.Subject != "reviewer" || m.Message.Recipient != "observer" || m.RunPolicy != "review-team" || m.StepPolicy != "review-team" {
		return nil, errors.New("mailbox unavailable")
	}
	db, err := sql.Open("sqlite3", h.path+"?_busy_timeout=5000")
	if err != nil {
		return nil, err
	}
	if _, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS message (id INTEGER PRIMARY KEY, dispatch TEXT UNIQUE NOT NULL, recipient TEXT NOT NULL, body TEXT NOT NULL, files TEXT NOT NULL, attachments TEXT NOT NULL, sends INTEGER NOT NULL)"); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
func (h mailboxHost) LookupMessage(ctx context.Context, m workflow.MessageDelivery) (string, error) {
	db, err := h.mailbox(ctx, m)
	if err != nil {
		return "", err
	}
	defer db.Close()
	var id int
	files, err := json.Marshal(m.Files)
	if err != nil {
		return "", err
	}
	err = db.QueryRowContext(ctx, "SELECT id FROM message WHERE dispatch=? AND recipient=? AND body=? AND files=?", m.DispatchID, m.Message.Recipient, m.Message.Body, string(files)).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("mailbox/%d", id), nil
}
func (h mailboxHost) EnsureMessage(ctx context.Context, m workflow.MessageDelivery) (string, error) {
	db, err := h.mailbox(ctx, m)
	if err != nil {
		return "", err
	}
	defer db.Close()
	var id int
	files, err := json.Marshal(m.Files)
	if err != nil {
		return "", err
	}
	attachments, err := json.Marshal(m.Attachments)
	if err != nil {
		return "", err
	}
	err = db.QueryRowContext(ctx, "INSERT INTO message(dispatch,recipient,body,files,attachments,sends) VALUES(?,?,?,?,?,1) ON CONFLICT(dispatch) DO UPDATE SET sends=sends+1 WHERE body=excluded.body AND recipient=excluded.recipient AND files=excluded.files AND attachments=excluded.attachments RETURNING id", m.DispatchID, m.Message.Recipient, m.Message.Body, string(files), string(attachments)).Scan(&id)
	if err != nil {
		return "", err
	}
	if h.loseReceipt {
		return "", errors.New("simulated lost message receipt")
	}
	return fmt.Sprintf("mailbox/%d", id), nil
}
