package fluxor

import (
	"context"
	"database/sql"
	"errors"

	"github.com/viant/fluxor/workflow"
)

// Open connects Fluxor's durable workflow service to an initialized SQLite or
// MySQL database. The caller owns the SQL pool and supplies the host authority
// for published workflow revisions, run visibility and attachment access.
func Open(ctx context.Context, db *sql.DB, host workflow.Host) (*workflow.Service, error) {
	store, err := workflow.NewDatabase(ctx, db)
	if err != nil {
		return nil, err
	}
	service, err := workflow.NewService(store, host)
	if err != nil {
		return nil, errors.Join(err, store.Close(ctx))
	}
	return service, nil
}
