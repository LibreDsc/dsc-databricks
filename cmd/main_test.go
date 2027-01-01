package main

import (
	"encoding/json"
	"slices"
	"testing"
)

// manifestFields are the top-level fields a resource manifest may have on DSC
// 3.2 and 3.3. Those engines reject a manifest with any other field, and then
// do not list the resource at all.
var manifestFields = []string{
	"$schema", "type", "condition", "deprecationMessage", "kind", "version",
	"description", "tags", "get", "set", "whatIf", "test", "delete", "export",
	"resolve", "validate", "adapter", "exitCodes", "schema", "metadata",
}

func TestManifestsLoadOnStableEngines(t *testing.T) {
	manifests := newManager().Manifests()
	if len(manifests) == 0 {
		t.Fatal("no manifests generated")
	}
	for _, manifest := range manifests {
		data, err := json.Marshal(manifest)
		if err != nil {
			t.Fatalf("%s: %v", manifest.Type, err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatalf("%s: %v", manifest.Type, err)
		}
		for name := range fields {
			if !slices.Contains(manifestFields, name) {
				t.Errorf("%s: manifest field %q is unknown to DSC 3.3", manifest.Type, name)
			}
		}
	}
}
