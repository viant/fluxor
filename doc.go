// Package fluxor runs durable workflows on SQLite and MySQL.
//
// Initialize a fresh database with schema/workflow.sql and call Open with the
// SQL pool and host authority. The service admits published definitions,
// persists task and agent state, and resumes work after a worker restart.
// A host can expose these commands through the workflow/mcp package.
//
// The action orchestration API is documented under Runtime.
package fluxor
