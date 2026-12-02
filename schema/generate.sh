#!/bin/sh
# Run from any directory. Only the temporary discovery database is initialized.
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
cd "$root"
export GOWORK=off
sqlite3 "$work/schema.db" < schema/workflow.sql
go build -o "$work/fluxor-datly" ./cmd/fluxor-datly
# Datly resolves the destination entity types when compiling a graph POST.
# Generate those types from the same DQL before transcribing each writer.
for task in get:findscope get:run get:runlist get:stephistory get:bindings get:assignments get:scope post:scope get:start post:start get:ready get:duetask put:expiretask get:candidate put:claim get:lease get:entry put:deliver put:enterstep put:enterrun put:opentask put:enterevent get:review get:visitcount put:decide put:closetask put:closestep put:resumerun put:nextvisit put:enqueue put:transitionevent put:outputfile put:outputslot put:sendintent put:effectack put:pollagent put:beginattempt put:recordattempt put:outputjson get:messagefiles get:agentinput get:cancelstate put:cancelrun put:cancelwork put:canceltasks put:cancelvisits put:cancelattempts; do
  set -- -schema -connector workflow -driver sqlite3 -dsn "$work/schema.db"
  # A standalone buffered statement declares its typed inputs directly.
  case "$task" in put:*) set -- ;; esac
  "$work/fluxor-datly" transcribe "${task%:*}" -dir "$root" "$@" \
    "github.com/viant/fluxor/dql/workflow/${task#*:}"
done
