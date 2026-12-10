package pricing

import (
	"encoding/json"
	"testing"
)

func TestSchemaOf(t *testing.T) {
	var v any
	json.Unmarshal([]byte(`{"n":1,"f":1.5,"s":"x","b":true,"z":null,"a":[{"k":"v"}],"e":[]}`), &v)
	got, _ := json.Marshal(SchemaOf(v))
	want := `{"properties":{"a":{"items":{"properties":{"k":{"type":"string"}},"required":["k"],"type":"object"},"type":"array"},"b":{"type":"boolean"},"e":{"type":"array"},"f":{"type":"number"},"n":{"type":"integer"},"s":{"type":"string"},"z":{}},"required":["a","b","e","f","n","s","z"],"type":"object"}`
	if string(got) != want {
		t.Fatalf("schema:\n%s\nwant\n%s", got, want)
	}
}

// Array items are described by every element, so a list whose elements
// differ (the recall check's Safety Gate and CPSC alerts) validates
// against its own schema: required only what all elements carry.
func TestSchemaOfMixedArray(t *testing.T) {
	s := SchemaOf([]any{
		map[string]any{"source": "safety-gate", "level": "Serious risk", "n": 1.0},
		map[string]any{"source": "cpsc", "contact": "phone", "n": 1.5},
	})
	items := s["items"].(map[string]any)
	if req := items["required"].([]string); len(req) != 2 || req[0] != "n" || req[1] != "source" {
		t.Errorf("required %v", req)
	}
	props := items["properties"].(map[string]any)
	if props["level"] == nil || props["contact"] == nil || props["n"].(map[string]any)["type"] != "number" {
		t.Errorf("properties %v", props)
	}
}
