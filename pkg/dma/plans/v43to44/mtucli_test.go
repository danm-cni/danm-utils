package v43to44

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func sourceAnnotations(t *testing.T, handle *cluster.Handle, kind apiKind, namespace, name string) map[string]string {
	t.Helper()
	item, err := objectClient(handle, kind, kind.OldResource(), namespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return item.GetAnnotations()
}

func TestParseNetworkTarget(t *testing.T) {
	cases := []struct {
		target    string
		kind      apiKind
		namespace string
		name      string
		problem   string
	}{
		{"DanmNet/app/internal", kindDanmNet, "app", "internal", ""},
		{"tenantnetwork/app/internal", kindTenantNetwork, "app", "internal", ""},
		{"ClusterNetwork/external", kindClusterNetwork, "", "external", ""},
		{"ClusterNetwork//external", kindClusterNetwork, "", "external", ""},
		{"DanmNet/internal", apiKind{}, "", "", "DanmNet/<namespace>/<name>"},
		{"ClusterNetwork/app/external", apiKind{}, "", "", "ClusterNetwork/<name>"},
		{"DanmEp/app/internal", apiKind{}, "", "", "does not name a network"},
	}
	for _, testCase := range cases {
		kind, namespace, name, err := parseNetworkTarget(testCase.target)
		if testCase.problem != "" {
			if err == nil || !strings.Contains(err.Error(), testCase.problem) {
				t.Fatalf("%s: expected a problem mentioning %q, got %v", testCase.target, testCase.problem, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", testCase.target, err)
		}
		if kind != testCase.kind || namespace != testCase.namespace || name != testCase.name {
			t.Fatalf("%s: parsed %s %s/%s", testCase.target, kind.Kind, namespace, name)
		}
	}
}

func TestMtuCommands(t *testing.T) {
	handle := copyHandle(t, cluster.ModeProduction)
	ctx := context.Background()
	createSource(t, handle, kindTenantNetwork, "app", "internal", nil,
		map[string]any{"spec": map[string]any{"NetworkID": "internal", "NetworkType": "ipvlan", "Options": map[string]any{"host_device": "ens4"}}})
	createSource(t, handle, kindClusterNetwork, "", "external", map[string]any{"annotations": map[string]any{MtuTagKey: "jumbo"}},
		map[string]any{"spec": map[string]any{"NetworkID": "external", "NetworkType": "macvlan"}})
	out := &bytes.Buffer{}
	if err := ListMtuTags(ctx, handle, out); err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"AT RISK", "INVALID TAG", "2 networks, 1 at risk of an MTU of 1500, 1 with an invalid tag."} {
		if !strings.Contains(out.String(), fragment) {
			t.Fatalf("the MTU list does not show %q:\n%s", fragment, out.String())
		}
	}

	out.Reset()
	if err := SetMtuTag(ctx, handle, "TenantNetwork/app/internal", "9000", out); err != nil {
		t.Fatal(err)
	}
	if sourceAnnotations(t, handle, kindTenantNetwork, "app", "internal")[MtuTagKey] != "9000" || !strings.Contains(out.String(), "none -> 9000") {
		t.Fatalf("the MTU tag is not set:\n%s", out.String())
	}
	if err := SetMtuTag(ctx, handle, "TenantNetwork/app/internal", "100", out); err == nil || !strings.Contains(err.Error(), "outside of the") {
		t.Fatalf("an out of range MTU is written: %v", err)
	}
	if sourceAnnotations(t, handle, kindTenantNetwork, "app", "internal")[MtuTagKey] != "9000" {
		t.Fatal("a refused MTU replaces the previous tag")
	}

	out.Reset()
	if err := ClearMtuTag(ctx, handle, "ClusterNetwork/external", out); err != nil {
		t.Fatal(err)
	}
	if _, tagged := sourceAnnotations(t, handle, kindClusterNetwork, "", "external")[MtuTagKey]; tagged || !strings.Contains(out.String(), "jumbo -> none") {
		t.Fatalf("the MTU tag is not cleared:\n%s", out.String())
	}
	if err := ClearMtuTag(ctx, handle, "ClusterNetwork/missing", out); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("clearing the tag of a missing network does not fail: %v", err)
	}
}

func TestCniConfCommands(t *testing.T) {
	withCniConfDir(t, map[string]string{"storage.conf": bridgeConfig})
	handle := copyHandle(t, cluster.ModeLightweight)
	ctx := context.Background()
	createNamespace(t, handle, "app")
	serveNadApi(handle)
	createSource(t, handle, kindDanmNet, "app", "storage", nil,
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge"}})
	createSource(t, handle, kindDanmNet, "app", "fast", nil,
		map[string]any{"spec": map[string]any{"NetworkID": "fast", "NetworkType": "ipvlan"}})
	out := &bytes.Buffer{}
	if err := SetCniConfigTag(ctx, handle, "DanmNet/app/fast", "fast-conf", out); err == nil || !strings.Contains(err.Error(), "not a static delegate") {
		t.Fatalf("a dynamic network is tagged: %v", err)
	}
	if err := SetCniConfigTag(ctx, handle, "DanmNet/app/storage", "storage-conf", out); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := ListCniConfigTags(ctx, handle, out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "app/storage-conf") || !strings.Contains(out.String(), "ok") || strings.Contains(out.String(), "app/fast") {
		t.Fatalf("the CNI config list is wrong:\n%s", out.String())
	}
	out.Reset()
	if err := ClearCniConfigTag(ctx, handle, "DanmNet/app/storage", out); err != nil {
		t.Fatal(err)
	}
	if _, tagged := sourceAnnotations(t, handle, kindDanmNet, "app", "storage")[CniConfigTagKey]; tagged {
		t.Fatal("the CNI config tag is not cleared")
	}
}
