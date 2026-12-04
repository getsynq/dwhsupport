package databricks

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNormalizeWarehouseId(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{name: "empty", value: "", want: ""},
		{name: "bare id", value: "588cd55a1db51339", want: "588cd55a1db51339"},
		{name: "bare id with spaces", value: "  588cd55a1db51339 ", want: "588cd55a1db51339"},
		{name: "http path", value: "/sql/1.0/warehouses/588cd55a1db51339", want: "588cd55a1db51339"},
		{name: "http path without leading slash", value: "sql/1.0/warehouses/588cd55a1db51339", want: "588cd55a1db51339"},
		{name: "http path with trailing slash", value: "/sql/1.0/warehouses/588cd55a1db51339/", want: "588cd55a1db51339"},
		{name: "legacy endpoints path", value: "/sql/1.0/endpoints/588cd55a1db51339", want: "588cd55a1db51339"},
		{
			name:  "warehouse page url",
			value: "https://example.cloud.databricks.com/sql/warehouses/588cd55a1db51339?o=1234567890",
			want:  "588cd55a1db51339",
		},
		{
			name:  "warehouse page url with tab",
			value: "https://example.cloud.databricks.com/sql/warehouses/588cd55a1db51339/connectionDetails?o=1",
			want:  "588cd55a1db51339",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, NormalizeWarehouseId(tc.value))
		})
	}
}
