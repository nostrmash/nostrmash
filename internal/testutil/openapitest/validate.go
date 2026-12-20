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
	if err := validateSchema(doc, schema, value, path); err != nil {
		t.Fatal(err)
	}
}

func validateSchema(doc, schema map[string]any, value any, path string) error {
	if ref, ok := schema["$ref"].(string); ok {
		resolved, err := schemaByRef(doc, ref)
		if err != nil {
			return err
		}
		schema = resolved
	}
	if oneOf, ok := schema["oneOf"].([]any); ok {
		var failures []string
		for i, alt := range oneOf {
			altSchema, ok := alt.(map[string]any)
			if !ok {
				return fmt.Errorf("%s oneOf[%d] is not a schema", path, i)
			}
			if err := validateSchema(doc, altSchema, value, path); err == nil {
				return nil
			} else {
				failures = append(failures, err.Error())
			}
		}
		return fmt.Errorf("%s matched none of the oneOf alternatives: %s", path, strings.Join(failures, "; "))
	}
	if value == nil {
		if schema["nullable"] == true {
			return nil
		}
		return fmt.Errorf("%s is null", path)
	}
	switch schema["type"] {
	case "object":
		obj, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("%s has type %T, want object", path, value)
		}
		props, _ := schema["properties"].(map[string]any)
		if required, ok := schema["required"].([]any); ok {
			for _, key := range required {
				name, _ := key.(string)
				if _, exists := obj[name]; !exists {
					return fmt.Errorf("%s is missing %s", path, name)
				}
			}
		}
		additional, limited := schema["additionalProperties"]
		for key, child := range obj {
			prop, ok := props[key].(map[string]any)
			if !ok {
				if limited && additional == false {
					return fmt.Errorf("%s has undocumented field %s", path, key)
				}
				if addSchema, ok := additional.(map[string]any); ok {
					if err := validateSchema(doc, addSchema, child, path+"."+key); err != nil {
						return err
					}
				}
				continue
			}
			if err := validateSchema(doc, prop, child, path+"."+key); err != nil {
				return err
			}
		}
	case "array":
		items, ok := value.([]any)
		if !ok {
			return fmt.Errorf("%s has type %T, want array", path, value)
		}
		itemSchema, _ := schema["items"].(map[string]any)
		if itemSchema == nil {
			return nil
		}
		for i, item := range items {
			if err := validateSchema(doc, itemSchema, item, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	case "string":
		text, ok := value.(string)
		if !ok {
			return fmt.Errorf("%s has type %T, want string", path, value)
		}
		if schema["format"] == "date-time" {
			if _, err := time.Parse(time.RFC3339Nano, text); err != nil {
				return fmt.Errorf("%s is not a timestamp: %s", path, text)
			}
		}
		if err := assertEnum(schema, text, path); err != nil {
			return err
		}
	case "boolean":
		if _, ok := value.(bool); !ok {
			return fmt.Errorf("%s has type %T, want boolean", path, value)
		}
	case "integer":
		number, ok := value.(float64)
		if !ok || math.Trunc(number) != number {
			return fmt.Errorf("%s has type %T, want integer", path, value)
		}
	case "number":
		if _, ok := value.(float64); !ok {
			return fmt.Errorf("%s has type %T, want number", path, value)
		}
	}
	return nil
}

func assertEnum(schema map[string]any, value, path string) error {
	enum, ok := schema["enum"].([]any)
	if !ok {
		return nil
	}
	for _, item := range enum {
		if item == value {
			return nil
		}
	}
	return fmt.Errorf("%s = %v, not one of %v", path, value, enum)
}

func schemaByRef(doc map[string]any, ref string) (map[string]any, error) {
	const prefix = "#/components/schemas/"
	if !strings.HasPrefix(ref, prefix) {
		return nil, fmt.Errorf("unsupported schema ref %s", ref)
	}
	components, _ := doc["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	schema, _ := schemas[strings.TrimPrefix(ref, prefix)].(map[string]any)
	if schema == nil {
		return nil, fmt.Errorf("missing schema %s", ref)
	}
	return schema, nil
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
	ValidateStatusResponse(t, doc, method, path, "200", value)
}

func ValidateStatusResponse(t *testing.T, doc map[string]any, method, path, status string, value any) {
	t.Helper()
	schema, err := responseSchema(doc, method, path, status)
	if err != nil {
		t.Fatal(err)
	}
	ValidateSchema(t, doc, schema, value, "response")
}

func responseSchema(doc map[string]any, method, path, status string) (map[string]any, error) {
	paths, _ := doc["paths"].(map[string]any)
	route, _ := paths[path].(map[string]any)
	operation, _ := route[method].(map[string]any)
	responses, _ := operation["responses"].(map[string]any)
	entry, _ := responses[status].(map[string]any)
	if ref, ok := entry["$ref"].(string); ok {
		resolved, err := responseByRef(doc, ref)
		if err != nil {
			return nil, err
		}
		entry = resolved
	}
	content, _ := entry["content"].(map[string]any)
	media, _ := content["application/json"].(map[string]any)
	schema, _ := media["schema"].(map[string]any)
	if len(schema) == 0 {
		return nil, fmt.Errorf("%s %s has no JSON schema for status %s", method, path, status)
	}
	return schema, nil
}

func responseByRef(doc map[string]any, ref string) (map[string]any, error) {
	const prefix = "#/components/responses/"
	if !strings.HasPrefix(ref, prefix) {
		return nil, fmt.Errorf("unsupported response ref %s", ref)
	}
	components, _ := doc["components"].(map[string]any)
	responses, _ := components["responses"].(map[string]any)
	response, _ := responses[strings.TrimPrefix(ref, prefix)].(map[string]any)
	if response == nil {
		return nil, fmt.Errorf("missing response %s", ref)
	}
	return response, nil
}
