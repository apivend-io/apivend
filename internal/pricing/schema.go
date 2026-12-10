package pricing

import "slices"

// SchemaOf infers a JSON Schema from an example value: types, object
// properties (all present ones required) and array items from all the
// elements (properties of any, required only if in all), so the example
// validates against its own schema. Nesting is cut at 6 levels.
func SchemaOf(v any) map[string]any { return schemaOf(v, 0) }

func schemaOf(v any, depth int) map[string]any {
	if depth >= 6 {
		return map[string]any{}
	}
	switch x := v.(type) {
	case map[string]any:
		props := map[string]any{}
		req := make([]string, 0, len(x))
		for k, e := range x {
			props[k] = schemaOf(e, depth+1)
			req = append(req, k)
		}
		slices.Sort(req)
		s := map[string]any{"type": "object", "properties": props}
		if len(req) > 0 {
			s["required"] = req
		}
		return s
	case []any:
		s := map[string]any{"type": "array"}
		if len(x) > 0 {
			items := schemaOf(x[0], depth+1)
			for _, e := range x[1:] {
				items = merge(items, schemaOf(e, depth+1))
			}
			s["items"] = items
		}
		return s
	case string:
		return map[string]any{"type": "string"}
	case float64:
		if x == float64(int64(x)) {
			return map[string]any{"type": "integer"}
		}
		return map[string]any{"type": "number"}
	case bool:
		return map[string]any{"type": "boolean"}
	default:
		return map[string]any{}
	}
}

// merge widens a to also accept what b describes: for two objects, the
// union of properties and the intersection of required ones; for two
// arrays, merged items; for different types, no constraint.
func merge(a, b map[string]any) map[string]any {
	if a["type"] != b["type"] {
		num := func(t any) bool { return t == "integer" || t == "number" }
		if num(a["type"]) && num(b["type"]) {
			return map[string]any{"type": "number"}
		}
		return map[string]any{}
	}
	switch a["type"] {
	case "object":
		pa, _ := a["properties"].(map[string]any)
		pb, _ := b["properties"].(map[string]any)
		props := map[string]any{}
		for k, v := range pa {
			props[k] = v
		}
		for k, v := range pb {
			if w, ok := props[k]; ok {
				props[k] = merge(w.(map[string]any), v.(map[string]any))
			} else {
				props[k] = v
			}
		}
		ra, _ := a["required"].([]string)
		rb, _ := b["required"].([]string)
		var req []string
		for _, k := range ra {
			if slices.Contains(rb, k) {
				req = append(req, k)
			}
		}
		s := map[string]any{"type": "object", "properties": props}
		if len(req) > 0 {
			s["required"] = req
		}
		return s
	case "array":
		ia, oka := a["items"].(map[string]any)
		ib, okb := b["items"].(map[string]any)
		switch {
		case oka && okb:
			return map[string]any{"type": "array", "items": merge(ia, ib)}
		case oka:
			return a
		}
		return b
	}
	return a
}
