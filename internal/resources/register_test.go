package resources

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"

	dsc "github.com/LibreDsc/dsc-go-rdk"
)

// testableResources are the resource types that implement a custom Testable;
// every other resource relies on the DSC engine's synthetic test and must NOT
// advertise test in its manifest.
var testableResources = []string{
	"LibreDsc.Databricks/User",
	"LibreDsc.Databricks/AccountUser",
	"LibreDsc.Databricks/Group",
	"LibreDsc.Databricks/AccountGroup",
	"LibreDsc.Databricks/ServicePrincipal",
	"LibreDsc.Databricks/Catalog",
	"LibreDsc.Databricks/StorageCredential",
	"LibreDsc.Databricks/ServiceCredential",
	"LibreDsc.Databricks/Grant",
	"LibreDsc.Databricks/SecretScope",
	"LibreDsc.Databricks/SecretAcl",
	"LibreDsc.Databricks/WorkspaceAssignment",
	"LibreDsc.Databricks/AccountServicePrincipal",
	"LibreDsc.Databricks/GitCredential",
	"LibreDsc.Databricks/IpAccessList",
	"LibreDsc.Databricks/NotificationDestination",
}

// expectedRequired pins the schema required lists so tag changes that would
// alter the public schema contract fail loudly.
var expectedRequired = map[string][]string{
	"LibreDsc.Databricks/User":                    {"user_name"},
	"LibreDsc.Databricks/AccountUser":             {"user_name"},
	"LibreDsc.Databricks/Group":                   {}, // id OR display_name identifies a group; neither is unconditionally required
	"LibreDsc.Databricks/AccountGroup":            {}, // id OR display_name identifies an account group; neither is unconditionally required
	"LibreDsc.Databricks/ServicePrincipal":        {"display_name"},
	"LibreDsc.Databricks/Catalog":                 {"name"},
	"LibreDsc.Databricks/Schema":                  {"catalog_name", "name"},
	"LibreDsc.Databricks/Volume":                  {"catalog_name", "name", "schema_name"},
	"LibreDsc.Databricks/StorageCredential":       {"name"},
	"LibreDsc.Databricks/ServiceCredential":       {"name"},
	"LibreDsc.Databricks/ExternalLocation":        {"name"},
	"LibreDsc.Databricks/Connection":              {"name"},
	"LibreDsc.Databricks/Grant":                   {"full_name", "principal", "securable_type"},
	"LibreDsc.Databricks/Cluster":                 {},
	"LibreDsc.Databricks/ClusterPolicy":           {},
	"LibreDsc.Databricks/Repo":                    {"path"},
	"LibreDsc.Databricks/Secret":                  {"key", "scope"},
	"LibreDsc.Databricks/SecretScope":             {"scope"},
	"LibreDsc.Databricks/SecretAcl":               {"principal", "scope"},
	"LibreDsc.Databricks/SqlWarehouse":            {},
	"LibreDsc.Databricks/SqlWarehousePermission":  {},
	"LibreDsc.Databricks/WorkspaceConf":           {"key"},
	"LibreDsc.Databricks/WorkspaceSetting":        {"setting_name"},
	"LibreDsc.Databricks/AccountSetting":          {"setting_name"},
	"LibreDsc.Databricks/WorkspaceAssignment":     {"workspace_id"},
	"LibreDsc.Databricks/ClusterPolicyPermission": {}, // policy_id OR policy_name, plus one of three principals
	"LibreDsc.Databricks/InstancePool":            {}, // instance_pool_id OR instance_pool_name
	"LibreDsc.Databricks/GlobalInitScript":        {}, // script_id OR name
	"LibreDsc.Databricks/AccountServicePrincipal": {"display_name"},
	"LibreDsc.Databricks/GitCredential":           {}, // credential_id OR git_provider
	"LibreDsc.Databricks/WorkspaceBinding":        {"securable_name", "securable_type", "workspace_id"},
	"LibreDsc.Databricks/NotificationDestination": {}, // id OR display_name
	"LibreDsc.Databricks/IpAccessList":            {}, // list_id OR label
	"LibreDsc.Databricks/Permission":              {"object_type"},
}

// expectedDeprecations pins which resources are deprecated and what the engine
// tells their users. No other resource may carry a message: the engine prints
// it as a warning on every use.
var expectedDeprecations = map[string]string{
	"LibreDsc.Databricks/ClusterPolicyPermission": "Use LibreDsc.Databricks/Permission instead, with object_type 'cluster-policies' and the policy_id as object_id or the policy_name as object_name.",
	"LibreDsc.Databricks/SqlWarehousePermission":  "Use LibreDsc.Databricks/Permission instead, with object_type 'warehouses' and the warehouse_id as object_id or the warehouse_name as object_name.",
}

// schemaDoc is the subset of the generated JSON Schema the tests assert on.
type schemaDoc struct {
	Properties           map[string]json.RawMessage `json:"properties"`
	AdditionalProperties *bool                      `json:"additionalProperties"`
	Required             []string                   `json:"required"`
}

func newTestManager(t *testing.T) *dsc.Manager {
	t.Helper()
	m := dsc.NewManager("dsc-databricks")
	RegisterAll(m)
	return m
}

func TestRegisterAllResourceTypes(t *testing.T) {
	m := newTestManager(t)

	types := m.ResourceTypes()
	if len(types) != len(expectedRequired) {
		t.Errorf("registered %d resource types, want %d: %v", len(types), len(expectedRequired), types)
	}
	for resourceType := range expectedRequired {
		if !slices.Contains(types, resourceType) {
			t.Errorf("resource type %s not registered", resourceType)
		}
	}
}

func TestManifestCapabilities(t *testing.T) {
	m := newTestManager(t)

	for _, manifest := range m.Manifests() {
		t.Run(manifest.Type, func(t *testing.T) {
			if manifest.Version != resourceVersion() {
				t.Errorf("version = %q, want %q", manifest.Version, resourceVersion())
			}
			if manifest.Get == nil {
				t.Errorf("get method missing")
			}
			if manifest.Set == nil {
				t.Fatalf("set method missing")
			}
			if manifest.Set.Return != "stateAndDiff" {
				t.Errorf("set.return = %q, want stateAndDiff", manifest.Set.Return)
			}
			if manifest.Delete == nil {
				t.Errorf("delete method missing")
			}
			if manifest.Export == nil {
				t.Errorf("export method missing")
			}

			// As of dsc-go-rdk v0.2.0 native what-if is advertised via a
			// whatIfArg entry in the set args (the engine appends --what-if to
			// set in what-if mode); the deprecated dedicated whatIf method is
			// no longer emitted. All resources implement WhatIfSettable.
			if manifest.WhatIf != nil {
				t.Errorf("deprecated whatIf method advertised; expected whatIfArg on set")
			}
			setArgs, err := json.Marshal(manifest.Set.Args)
			if err != nil || !strings.Contains(string(setArgs), `"whatIfArg":"--what-if"`) {
				t.Errorf("set args = %s, want whatIfArg --what-if entry", setArgs)
			}

			wantTest := slices.Contains(testableResources, manifest.Type)
			if wantTest && manifest.Test == nil {
				t.Errorf("test method missing but resource implements Testable")
			}
			if !wantTest && manifest.Test != nil {
				t.Errorf("test method advertised but resource relies on synthetic test")
			}
			// The engine recomputes differingProperties itself for a test
			// that returns "state"; a custom Test must return its own list.
			if manifest.Test != nil && manifest.Test.Return != "stateAndDiff" {
				t.Errorf("test.return = %q, want stateAndDiff", manifest.Test.Return)
			}
			assertManifestConventions(t, manifest)
		})
	}
}

// assertManifestConventions checks the manifest invariants every resource
// meets.
func assertManifestConventions(t *testing.T, manifest *dsc.Manifest) {
	t.Helper()

	// The instance travels over stdin, never on the command line.
	inputs := map[string]string{"get": manifest.Get.Input, "set": manifest.Set.Input}
	if manifest.Test != nil {
		inputs["test"] = manifest.Test.Input
	}
	if manifest.Delete != nil {
		inputs["delete"] = manifest.Delete.Input
	}
	if manifest.Export != nil {
		inputs["export"] = manifest.Export.Input
	}
	for method, input := range inputs {
		if input != dsc.InputStdin {
			t.Errorf("%s.input = %q, want %q", method, input, dsc.InputStdin)
		}
	}

	// Every resource implements WhatIfDeletable.
	if manifest.Delete != nil {
		deleteArgs, err := json.Marshal(manifest.Delete.Args)
		if err != nil || !strings.Contains(string(deleteArgs), `"whatIfArg":"--what-if"`) {
			t.Errorf("delete args = %s, want whatIfArg --what-if entry", deleteArgs)
		}
	}

	// Every resource declares who filters export input.
	if manifest.Export != nil && manifest.Export.SupportsFiltering == nil && manifest.Export.Schema == nil {
		t.Errorf("export declares neither supportsFiltering nor a filter schema")
	}

	// Every resource advertises the shared Databricks exit codes.
	for _, rule := range databricksExitCodes() {
		code := strconv.Itoa(int(rule.Code))
		if manifest.ExitCodes[code] != rule.Description {
			t.Errorf("exitCodes[%s] = %q, want %q", code, manifest.ExitCodes[code], rule.Description)
		}
	}
}

func TestManifestDeprecations(t *testing.T) {
	m := newTestManager(t)

	for resourceType := range expectedDeprecations {
		if !slices.Contains(m.ResourceTypes(), resourceType) {
			t.Errorf("deprecated resource type %s not registered", resourceType)
		}
	}
	for _, manifest := range m.Manifests() {
		if want := expectedDeprecations[manifest.Type]; manifest.DeprecationMessage != want {
			t.Errorf("%s: deprecationMessage = %q, want %q", manifest.Type, manifest.DeprecationMessage, want)
		}
	}
}

func TestManifestSchemas(t *testing.T) {
	m := newTestManager(t)

	for _, manifest := range m.Manifests() {
		t.Run(manifest.Type, func(t *testing.T) {
			if manifest.Schema == nil {
				t.Fatalf("schema missing")
			}
			raw, err := json.Marshal(manifest.Schema.Embedded)
			if err != nil {
				t.Fatalf("failed to marshal schema: %v", err)
			}
			var doc schemaDoc
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("failed to unmarshal schema: %v", err)
			}

			// _exist must be a boolean property defaulting to true.
			existRaw, ok := doc.Properties["_exist"]
			if !ok {
				t.Fatalf("_exist property missing")
			}
			var exist struct {
				Default *bool  `json:"default"`
				Type    string `json:"type"`
			}
			if err := json.Unmarshal(existRaw, &exist); err != nil {
				t.Fatalf("failed to unmarshal _exist: %v", err)
			}
			if exist.Type != "boolean" || exist.Default == nil || !*exist.Default {
				t.Errorf("_exist = %s, want boolean with default true", existRaw)
			}

			// Schemas stay permissive: additionalProperties:false must not appear.
			if doc.AdditionalProperties != nil && !*doc.AdditionalProperties {
				t.Errorf("additionalProperties:false must not be emitted")
			}

			want, ok := expectedRequired[manifest.Type]
			if !ok {
				t.Fatalf("no expected required list for %s — add it to expectedRequired", manifest.Type)
			}
			got := slices.Clone(doc.Required)
			slices.Sort(got)
			wantSorted := slices.Clone(want)
			slices.Sort(wantSorted)
			if !slices.Equal(got, wantSorted) {
				t.Errorf("required = %v, want %v", got, wantSorted)
			}
		})
	}
}

func TestUserSchemaEntitlementsEnum(t *testing.T) {
	m := newTestManager(t)

	for _, manifest := range m.Manifests() {
		if manifest.Type != "LibreDsc.Databricks/User" {
			continue
		}
		raw, err := json.Marshal(manifest.Schema.Embedded)
		if err != nil {
			t.Fatalf("failed to marshal schema: %v", err)
		}
		var doc struct {
			Properties struct {
				Entitlements struct {
					Items struct {
						Properties struct {
							Value struct {
								Enum  []string `json:"enum"`
								AnyOf []struct {
									Type string   `json:"type"`
									Enum []string `json:"enum"`
								} `json:"anyOf"`
							} `json:"value"`
						} `json:"properties"`
					} `json:"items"`
				} `json:"entitlements"`
			} `json:"properties"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("failed to unmarshal schema: %v", err)
		}
		// The entitlement values are an open enumeration: the schema also
		// validates what the API returns, so a value Databricks adds later
		// must still validate.
		value := doc.Properties.Entitlements.Items.Properties.Value
		if len(value.Enum) != 0 {
			t.Errorf("entitlements value carries a closed enum %v, want an open one", value.Enum)
		}
		if len(value.AnyOf) != 2 || value.AnyOf[1].Type != "string" {
			t.Fatalf("entitlements value anyOf = %+v, want the known values next to any string", value.AnyOf)
		}
		enum := value.AnyOf[0].Enum
		if !slices.Contains(enum, "workspace-access") || !slices.Contains(enum, "databricks-sql-access") {
			t.Errorf("entitlements value enum = %v, want workspace entitlement values", enum)
		}
		return
	}
	t.Fatalf("User manifest not found")
}
