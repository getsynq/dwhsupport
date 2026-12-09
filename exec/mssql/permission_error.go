package mssql

import (
	"strings"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pkg/errors"
)

// Server error numbers for a refused permission.
const (
	errSelectDenied       = 229 // The %s permission was denied on the object '%s'.
	errColumnDenied       = 230 // The %s permission was denied on the column '%s'.
	errDatabaseDenied     = 262 // %s permission denied in database '%s'.
	errPolicyActionDenied = 373 // The %s permission or external policy action '%s' was denied on the object '%s' (Fabric).
)

// IsPermissionError reports whether err indicates the DWH credentials lack the
// privileges required for the attempted operation.
func IsPermissionError(err error) bool {
	if err == nil {
		return false
	}
	var sqlErr mssql.Error
	if errors.As(err, &sqlErr) {
		switch sqlErr.Number {
		case errSelectDenied, errColumnDenied, errDatabaseDenied, errPolicyActionDenied:
			return true
		}
	}
	errStr := err.Error()
	return strings.Contains(errStr, "permission was denied") ||
		strings.Contains(errStr, "permission denied")
}
