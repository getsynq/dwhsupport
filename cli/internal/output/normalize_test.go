package output

import (
	"testing"
	"time"
)

// Warehouses return timestamps in their session time zone. dwhctl prints every
// timestamp in UTC, so the rows of two warehouses compare as they are.
func TestNormalizePrintsTimestampsInUTC(t *testing.T) {
	pacific := time.FixedZone("PST", -8*3600)
	at := time.Date(2026, 12, 21, 3, 17, 1, 959000000, pacific)
	type row struct {
		CreatedAt  time.Time            `json:"created_at"`
		FinishedAt *time.Time           `json:"finished_at"`
		Nested     map[string]time.Time `json:"nested"`
		Text       string               `json:"text"`
	}

	got, err := Normalize([]row{{CreatedAt: at, FinishedAt: &at, Nested: map[string]time.Time{"a": at}, Text: "not a time"}})
	if err != nil {
		t.Fatal(err)
	}

	const want = "2026-12-21T11:17:01.959Z"
	r := got.([]any)[0].(map[string]any)
	for name, v := range map[string]any{
		"created_at":  r["created_at"],
		"finished_at": r["finished_at"],
		"nested.a":    r["nested"].(map[string]any)["a"],
	} {
		if v != want {
			t.Errorf("%s = %v, want %s", name, v, want)
		}
	}
	if r["text"] != "not a time" {
		t.Errorf("text = %v, want it unchanged", r["text"])
	}
}
