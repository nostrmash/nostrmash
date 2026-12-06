// Package openapitest compares real API JSON with OpenAPI response schemas.
package openapitest

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func Document(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(ModuleRoot(t), "docs", "openapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func ValidateSchema(t *testing.T, doc, schema map[string]any, value any, path string) {
	t.Helper()
	if ref, ok := schema["$ref"].(string); ok {
		schema = schemaByRef(t, doc, ref)
	}
	if value == nil {
		if schema["nullable"] == true {
			return
		}
		t.Fatalf("%s is null", path)
	}
	switch schema["type"] {
	case "object":
		obj, ok := value.(map[string]any)
		if !ok {
			t.Fatalf("%s has type %T, want object", path, value)
		}
		props, _ := schema["properties"].(map[string]any)
		if required, ok := schema["required"].([]any); ok {
			for _, key := range required {
				name, _ := key.(string)
				if _, exists := obj[name]; !exists {
					t.Fatalf("%s is missing %s", path, name)
				}
			}
		}
		additional, limited := schema["additionalProperties"]
		for key, child := range obj {
			prop, ok := props[key].(map[string]any)
			if !ok {
				if limited && additional == false {
					t.Fatalf("%s has undocumented field %s", path, key)
				}
				if addSchema, ok := additional.(map[string]any); ok {
					ValidateSchema(t, doc, addSchema, child, path+"."+key)
				}
				continue
			}
			ValidateSchema(t, doc, prop, child, path+"."+key)
		}
	case "array":
		items, ok := value.([]any)
		if !ok {
			t.Fatalf("%s has type %T, want array", path, value)
		}
		itemSchema, _ := schema["items"].(map[string]any)
		if itemSchema == nil {
			return
		}
		for i, item := range items {
			ValidateSchema(t, doc, itemSchema, item, fmt.Sprintf("%s[%d]", path, i))
		}
	case "string":
		text, ok := value.(string)
		if !ok {
			t.Fatalf("%s has type %T, want string", path, value)
		}
		if schema["format"] == "date-time" {
			if _, err := time.Parse(time.RFC3339Nano, text); err != nil {
				t.Fatalf("%s is not a timestamp: %s", path, text)
			}
		}
		assertEnum(t, schema, text, path)
	case "boolean":
		if _, ok := value.(bool); !ok {
			t.Fatalf("%s has type %T, want boolean", path, value)
		}
	case "integer":
		number, ok := value.(float64)
		if !ok || math.Trunc(number) != number {
			t.Fatalf("%s has type %T, want integer", path, value)
		}
	case "number":
		if _, ok := value.(float64); !ok {
			t.Fatalf("%s has type %T, want number", path, value)
		}
	}
}

func assertEnum(t *testing.T, schema map[string]any, value, path string) {
	t.Helper()
	enum, ok := schema["enum"].([]any)
	if !ok {
		return
	}
	for _, item := range enum {
		if item == value {
			return
		}
	}
	t.Fatalf("%s = %v, not one of %v", path, value, enum)
}

func schemaByRef(t *testing.T, doc map[string]any, ref string) map[string]any {
	t.Helper()
	const prefix = "#/components/schemas/"
	if !strings.HasPrefix(ref, prefix) {
		t.Fatalf("unsupported schema ref %s", ref)
	}
	components, _ := doc["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	schema, _ := schemas[strings.TrimPrefix(ref, prefix)].(map[string]any)
	if schema == nil {
		t.Fatalf("missing schema %s", ref)
	}
	return schema
}

func ModuleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

func ValidateResponse(t *testing.T, doc map[string]any, method, path string, value any) {
	t.Helper()
	paths, _ := doc["paths"].(map[string]any)
	route, _ := paths[path].(map[string]any)
	operation, _ := route[method].(map[string]any)
	responses, _ := operation["responses"].(map[string]any)
	ok, _ := responses["200"].(map[string]any)
	content, _ := ok["content"].(map[string]any)
	media, _ := content["application/json"].(map[string]any)
	schema, _ := media["schema"].(map[string]any)
	if len(schema) == 0 {
		t.Fatalf("%s %s has no JSON success schema", method, path)
	}
	ValidateSchema(t, doc, schema, value, "response")
}
