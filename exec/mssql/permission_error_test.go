package mssql

import (
	"testing"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
)

func TestIsPermissionError(t *testing.T) {
	refusals := []mssql.Error{
		{Number: 229, Message: "The SELECT permission was denied on the object 'products', database 'db', schema 'sales'."},
		{Number: 230, Message: "The SELECT permission was denied on the column 'price' of the object 'products'."},
		{Number: 262, Message: "CREATE DATABASE permission denied in database 'master'."},
		// Fabric Warehouse and SQL analytics endpoint.
		{Number: 373, Message: "The SELECT permission or external policy action " +
			"'Microsoft.Sql/Sqlservers/Databases/Schemas/Tables/Rows/Select' was denied on the object 'products', " +
			"database 'COALESCE_QUALITY_DWHTESTING', schema 'sales'."},
	}
	for _, e := range refusals {
		assert.Truef(t, IsPermissionError(errors.Wrap(e, "query")), "error %d", e.Number)
	}
	assert.False(t, IsPermissionError(mssql.Error{Number: 208, Message: "Invalid object name 'x'."}))
	assert.False(t, IsPermissionError(mssql.Error{Number: 102, Message: "Incorrect syntax near 'x'."}))
	assert.False(t, IsPermissionError(nil))
}
