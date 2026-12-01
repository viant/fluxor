// Package key provides comparable binary identifiers for Datly's row indexes.
package key

import (
	"database/sql/driver"
	"fmt"
)

// Binary preserves arbitrary identifier bytes in both SQL parameters and Go map keys.
type Binary string

func (b Binary) Value() (driver.Value, error) { return []byte(b), nil }

func (b *Binary) Scan(value any) error {
	switch v := value.(type) {
	case []byte:
		*b = Binary(v)
	case string:
		*b = Binary(v)
	default:
		return fmt.Errorf("cannot scan binary workflow identifier from %T", value)
	}
	return nil
}
