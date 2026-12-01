// Package schema provides the fresh workflow runtime schema for SQLite and MySQL.
package schema

import _ "embed"

// Workflow is the creation script for an empty runtime database.
//
//go:embed workflow.sql
var Workflow string
