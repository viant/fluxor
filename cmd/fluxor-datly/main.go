// Command fluxor-datly transcribes workflow DQL with its native binary key type linked.
package main

import (
	"context"
	"os"
	"reflect"

	"github.com/viant/datly/cmd/developer"
	"github.com/viant/fluxor/internal/workflow/key"
)

func main() {
	// Keep the concrete SQL key in the runtime type table used by Datly discovery.
	reflect.TypeFor[*key.Binary]().Elem().Name()
	os.Exit(developer.Run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
