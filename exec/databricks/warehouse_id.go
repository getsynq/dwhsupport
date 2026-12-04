package databricks

import "strings"

// NormalizeWarehouseId returns the id of a SQL warehouse from the value of a
// warehouse id setting. People often paste the HTTP path of the connection
// details (/sql/1.0/warehouses/<id>) or the URL of the warehouse page, and
// Warehouses.GetById answers Not Found for both. The id is the path segment
// after "warehouses" (or "endpoints", the older name). A value without such a
// segment is returned trimmed, as it is.
func NormalizeWarehouseId(value string) string {
	value = strings.TrimSpace(value)
	if !strings.Contains(value, "/") {
		return value
	}
	path := value
	if i := strings.IndexAny(path, "?#"); i >= 0 {
		path = path[:i]
	}
	segments := strings.Split(path, "/")
	for i := 0; i < len(segments)-1; i++ {
		if (segments[i] == "warehouses" || segments[i] == "endpoints") && segments[i+1] != "" {
			return segments[i+1]
		}
	}
	return value
}
