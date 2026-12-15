package v1alpha1

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"sigs.k8s.io/yaml"
)

// The controller writes status with client.MergeFrom(orig), a JSON merge patch. In steady state
// orig and new both serialize offlinePodsActive as 0, so the patch carries no diff for that key.
// The CRD default is what makes GET return 0 before the first preemption; without it the field is
// absent on a freshly created/recreated allocation. This test guards both CRD copies against
// `controller-gen` regeneration losing the marker (and against the field becoming required,
// which would reject status patches with `offlinePodsActive: Required value`).
var gpuAllocationCRDPaths = []string{
	filepath.Join("..", "..", "config", "crd", "bases", "hetero.ai_gpuallocations.yaml"),
	filepath.Join("..", "..", "..", "deploy", "crd", "hetero.ai_gpuallocations.yaml"),
}

func crdMap(t *testing.T, value interface{}, at string) map[string]interface{} {
	t.Helper()
	m, ok := value.(map[string]interface{})
	if !ok {
		t.Fatalf("%s is not a mapping: %T", at, value)
	}
	return m
}

func crdKey(t *testing.T, m map[string]interface{}, key, at string) interface{} {
	t.Helper()
	value, ok := m[key]
	if !ok {
		t.Fatalf("%s has no %q", at, key)
	}
	return value
}

func TestGPUAllocationCRDDefaultsOfflinePodsActiveToZero(t *testing.T) {
	var generated []byte
	for i, path := range gpuAllocationCRDPaths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if i == 0 {
			generated = raw
		} else if !bytes.Equal(generated, raw) {
			t.Fatalf("CRD copies differ: %s does not match the generated one; host_deploy.sh will refuse to deploy", path)
		}

		var doc map[string]interface{}
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		spec := crdMap(t, crdKey(t, doc, "spec", path), "spec")
		versions, ok := crdKey(t, spec, "versions", "spec").([]interface{})
		if !ok || len(versions) == 0 {
			t.Fatalf("%s: spec.versions is empty or not a list", path)
		}
		version := crdMap(t, versions[0], "spec.versions[0]")
		schema := crdMap(t, crdKey(t, version, "schema", "spec.versions[0]"), "schema")
		root := crdMap(t, crdKey(t, schema, "openAPIV3Schema", "schema"), "openAPIV3Schema")
		properties := crdMap(t, crdKey(t, root, "properties", "openAPIV3Schema"), "properties")
		status := crdMap(t, crdKey(t, properties, "status", "properties"), "status")

		statusProperties := crdMap(t, crdKey(t, status, "properties", "status"), "status.properties")
		field := crdMap(t, crdKey(t, statusProperties, "offlinePodsActive", "status.properties"),
			"status.properties.offlinePodsActive")
		def, ok := field["default"]
		if !ok {
			t.Fatalf("%s: status.offlinePodsActive has no default; re-add the +kubebuilder:default:=0 marker and regenerate the CRDs", path)
		}
		switch v := def.(type) {
		case float64:
			if v != 0 {
				t.Fatalf("%s: default = %v, want 0", path, v)
			}
		case int:
			if v != 0 {
				t.Fatalf("%s: default = %v, want 0", path, v)
			}
		default:
			t.Fatalf("%s: default has unexpected type %T (%v)", path, def, def)
		}

		if required, ok := status["required"]; ok {
			list, ok := required.([]interface{})
			if !ok {
				t.Fatalf("%s: status.required is not a list: %T", path, required)
			}
			for _, item := range list {
				if item == "offlinePodsActive" {
					t.Fatalf("%s: offlinePodsActive became a required status field; zero-valued merge patches would be rejected", path)
				}
			}
		}
	}
}
