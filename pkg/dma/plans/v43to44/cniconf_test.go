package v43to44

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	"github.com/danm-cni/danm-utils/pkg/dma/engine"
	danmtypes "github.com/danm-cni/danm/crd/apis/danm/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const bridgeConfig = `{"cniVersion":"0.4.0","name":"storage","type":"bridge","bridge":"br0"}`

func withCniConfDir(t *testing.T, files map[string]string) {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	previous := CniConfDir
	CniConfDir = dir
	t.Cleanup(func() { CniConfDir = previous })
}

func serveNadApi(handle *cluster.Handle) {
	kube := handle.Kube.(*kubefake.Clientset)
	kube.Resources = append(kube.Resources, &metav1.APIResourceList{
		GroupVersion: nadResource.GroupVersion().String(),
		APIResources: []metav1.APIResource{{Name: nadPlural, Namespaced: true, Kind: nadKind}},
	})
	if handle.Discovery == nil {
		handle.Discovery = kube.Discovery()
	}
}

func createNamespace(t *testing.T, handle *cluster.Handle, name string) {
	t.Helper()
	if _, err := handle.Kube.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func createNad(t *testing.T, handle *cluster.Handle, namespace, name, config string, marked bool) {
	t.Helper()
	nad := nadObject(&cniConfigNad{Ref: danmtypes.CniConfigRef{Namespace: namespace, Name: name}, Config: config})
	if !marked {
		nad.SetAnnotations(nil)
	}
	if _, err := handle.Dynamic.Resource(nadResource).Namespace(namespace).Create(context.Background(), nad, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func readNad(t *testing.T, handle *cluster.Handle, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	nad, err := getNad(context.Background(), handle, danmtypes.CniConfigRef{Namespace: namespace, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return nad
}

func staticNetwork(kind, namespace, name, networkID, tag string) *danmtypes.DanmNet {
	network := &danmtypes.DanmNet{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec:       danmtypes.DanmNetSpec{NetworkID: networkID, NetworkType: "bridge"},
	}
	network.Kind = kind
	if tag != "" {
		network.Annotations = map[string]string{CniConfigTagKey: tag}
	}
	return network
}

func staticSource(kind apiKind, namespace, name, networkID, tag string) map[string]any {
	result := object(kind, namespace, name, map[string]any{"spec": map[string]any{"NetworkID": networkID, "NetworkType": "bridge", "Options": map[string]any{}}})
	if tag != "" {
		result["metadata"].(map[string]any)["annotations"] = map[string]any{CniConfigTagKey: tag}
	}
	return result
}

func TestParseCniConfigTag(t *testing.T) {
	cases := []struct {
		name     string
		network  *danmtypes.DanmNet
		expected danmtypes.CniConfigRef
		problem  string
	}{
		{"DanmNet defaults to its own namespace", staticNetwork("DanmNet", "app", "storage", "storage", "storage-conf"), danmtypes.CniConfigRef{Namespace: "app", Name: "storage-conf"}, ""},
		{"DanmNet may name another namespace", staticNetwork("DanmNet", "app", "storage", "storage", "shared/storage-conf"), danmtypes.CniConfigRef{Namespace: "shared", Name: "storage-conf"}, ""},
		{"TenantNetwork uses its own namespace", staticNetwork("TenantNetwork", "app", "storage", "storage", "storage-conf"), danmtypes.CniConfigRef{Namespace: "app", Name: "storage-conf"}, ""},
		{"TenantNetwork may repeat its own namespace", staticNetwork("TenantNetwork", "app", "storage", "storage", "app/storage-conf"), danmtypes.CniConfigRef{Namespace: "app", Name: "storage-conf"}, ""},
		{"TenantNetwork cannot name another namespace", staticNetwork("TenantNetwork", "app", "storage", "storage", "other/storage-conf"), danmtypes.CniConfigRef{}, "of its own namespace"},
		{"ClusterNetwork names its namespace", staticNetwork("ClusterNetwork", "", "storage", "storage", "shared/storage-conf"), danmtypes.CniConfigRef{Namespace: "shared", Name: "storage-conf"}, ""},
		{"ClusterNetwork must name a namespace", staticNetwork("ClusterNetwork", "", "storage", "storage", "storage-conf"), danmtypes.CniConfigRef{}, "must name the namespace"},
		{"too many parts", staticNetwork("DanmNet", "app", "storage", "storage", "a/b/c"), danmtypes.CniConfigRef{}, "neither"},
		{"invalid name", staticNetwork("DanmNet", "app", "storage", "storage", "Storage_Conf"), danmtypes.CniConfigRef{}, "name is invalid"},
		{"invalid namespace", staticNetwork("DanmNet", "app", "storage", "storage", "Shared/storage-conf"), danmtypes.CniConfigRef{}, "namespace is invalid"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ref, tagged, err := ParseCniConfigTag(testCase.network)
			if !tagged {
				t.Fatal("the tag is not recognised")
			}
			if testCase.problem != "" {
				if err == nil || !strings.Contains(err.Error(), testCase.problem) {
					t.Fatalf("expected a problem mentioning %q, got %v", testCase.problem, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if ref != testCase.expected {
				t.Fatalf("resolved %+v, expected %+v", ref, testCase.expected)
			}
		})
	}
}

func TestParseCniConfigTagRefusesDynamicNetworks(t *testing.T) {
	for _, networkType := range []string{"", "ipvlan", "macvlan", "sriov", "IPVLAN"} {
		network := staticNetwork("DanmNet", "app", "storage", "storage", "storage-conf")
		network.Spec.NetworkType = networkType
		if _, _, err := ParseCniConfigTag(network); err == nil || !strings.Contains(err.Error(), "not a static delegate") {
			t.Fatalf("NetworkType %q is accepted: %v", networkType, err)
		}
	}
	if _, tagged, err := ParseCniConfigTag(staticNetwork("DanmNet", "app", "storage", "storage", "")); tagged || err != nil {
		t.Fatalf("an untagged network reads as tagged=%t, err=%v", tagged, err)
	}
}

func TestPlanCniConfigNads(t *testing.T) {
	withCniConfDir(t, map[string]string{
		"storage.conf":  bridgeConfig,
		"backup.conf":   strings.Replace(bridgeConfig, "br0", "br1", 1),
		"chained.conf":  `{"cniVersion":"0.4.0","name":"chained","plugins":[{"type":"bridge"}]}`,
		"garbage.conf":  "not json",
		"replica.conf":  bridgeConfig,
		"untagged.conf": bridgeConfig,
	})
	networks := []*danmtypes.DanmNet{
		staticNetwork("DanmNet", "app", "storage", "storage", "storage-conf"),
		staticNetwork("DanmNet", "app", "storage2", "storage", "storage-conf"),
		staticNetwork("DanmNet", "app", "replica", "replica", "storage-conf"),
		staticNetwork("DanmNet", "app", "backup", "backup", "storage-conf"),
		staticNetwork("DanmNet", "app", "chained", "chained", "chained-conf"),
		staticNetwork("DanmNet", "app", "garbage", "garbage", "garbage-conf"),
		staticNetwork("DanmNet", "app", "missing", "missing", "missing-conf"),
		staticNetwork("DanmNet", "app", "escape", "../escape", "escape-conf"),
		staticNetwork("DanmNet", "app", "untagged", "untagged", ""),
	}
	nads, problems := planCniConfigNads(networks, CniConfDir)
	if len(nads) != 1 || nads[0].name() != "app/storage-conf" || nads[0].Config != bridgeConfig {
		t.Fatalf("planned %+v, expected app/storage-conf alone", nads)
	}
	if len(nads[0].Networks) != 3 || strings.Join(nads[0].Files, ",") != "storage.conf,replica.conf" {
		t.Fatalf("app/storage-conf holds networks %v and files %v", nads[0].Networks, nads[0].Files)
	}
	expected := []string{"CNI config files differ", "is a conflist", "is not a JSON object", "cannot be read", "names no CNI config file"}
	if len(problems) != len(expected) {
		t.Fatalf("found problems %q, expected %d", problems, len(expected))
	}
	for index, fragment := range expected {
		if !strings.Contains(problems[index], fragment) {
			t.Fatalf("problem %q does not mention %q", problems[index], fragment)
		}
	}
}

func cniConfigFixture(t *testing.T) *fixture {
	withCniConfDir(t, map[string]string{"storage.conf": bridgeConfig})
	fixture := healthyFixture(cluster.ModeLightweight).
		add(kindDanmNet, staticSource(kindDanmNet, "app", "storage", "storage", "storage-conf"))
	fixture.workloads = append(fixture.workloads, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "app"}})
	return fixture
}

func TestPreflightAcceptsCniConfigTag(t *testing.T) {
	handle, out := cniConfigFixture(t).handle(t)
	serveNadApi(handle)
	if err := execute(t, handle); err != nil {
		t.Fatalf("preflight failed on a valid CNI config tag: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "1 networks are tagged to have their CNI config moved") {
		t.Fatalf("the tagged networks are not reported:\n%s", out.String())
	}
}

func TestPreflightFailsOnCniConfigTagProblems(t *testing.T) {
	handle, _ := cniConfigFixture(t).handle(t)
	serveNadApi(handle)
	createNad(t, handle, "app", "storage-conf", bridgeConfig, false)
	expectFailure(t, execute(t, handle), "NetworkAttachmentDefinition app/storage-conf, which already exists")

	fixture := cniConfigFixture(t)
	fixture.workloads = fixture.workloads[:len(fixture.workloads)-1]
	handle, _ = fixture.handle(t)
	serveNadApi(handle)
	expectFailure(t, execute(t, handle), "whose namespace does not exist")

	handle, _ = cniConfigFixture(t).handle(t)
	CniConfDir = t.TempDir()
	serveNadApi(handle)
	expectFailure(t, execute(t, handle), "CNI config file storage.conf of DanmNet app/storage cannot be read")
}

func TestPreflightReusesMarkedNad(t *testing.T) {
	handle, out := cniConfigFixture(t).handle(t)
	serveNadApi(handle)
	createNad(t, handle, "app", "storage-conf", bridgeConfig, true)
	if err := execute(t, handle); err != nil {
		t.Fatalf("preflight refused a NetworkAttachmentDefinition an earlier run created: %v\n%s", err, out.String())
	}
}

func TestPreflightFailsOnSourceCniConfigField(t *testing.T) {
	withCniConfDir(t, nil)
	source := staticSource(kindDanmNet, "app", "storage", "storage", "")
	source["spec"].(map[string]any)["Options"] = map[string]any{"cniConfig": map[string]any{"name": "other"}}
	handle, _ := healthyFixture(cluster.ModeLightweight).add(kindDanmNet, source).handle(t)
	expectFailure(t, execute(t, handle), "DanmNet app/storage carries spec.Options.cniConfig")
}

func TestCopyAppliesCniConfigTag(t *testing.T) {
	handle := copyHandle(t, cluster.ModeProduction)
	ctx := context.Background()
	createSource(t, handle, kindTenantNetwork, "app", "storage",
		map[string]any{"annotations": map[string]any{CniConfigTagKey: "storage-conf", "example.com/key": "value"}},
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge"}})
	createSource(t, handle, kindClusterNetwork, "", "plain", nil,
		map[string]any{"spec": map[string]any{"NetworkID": "plain", "NetworkType": "bridge"}})
	if err := (copyNetworkObjects{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	copied := readCopy(t, handle, kindTenantNetwork, "app", "storage")
	ref, _, _ := unstructured.NestedStringMap(copied.Object, "spec", "Options", "cniConfig")
	if ref["name"] != "storage-conf" || ref["namespace"] != "app" {
		t.Fatalf("the copy references %v instead of app/storage-conf", ref)
	}
	if _, kept := copied.GetAnnotations()[CniConfigTagKey]; kept || copied.GetAnnotations()["example.com/key"] != "value" {
		t.Fatalf("the copy carries the annotations %v", copied.GetAnnotations())
	}
	plain := readCopy(t, handle, kindClusterNetwork, "", "plain")
	if _, found, _ := unstructured.NestedFieldNoCopy(plain.Object, "spec", "Options", "cniConfig"); found {
		t.Fatal("an untagged copy carries a cniConfig")
	}
	if err := (copyNetworkObjects{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(handle.Out.(*bytes.Buffer).String(), "TenantNetwork: 0 copied, 0 corrected, 1 already up to date.") {
		t.Fatal("a tagged copy reads as drifted on a second run")
	}
}

func TestCopyRefusesSourceCniConfigField(t *testing.T) {
	handle := copyHandle(t, cluster.ModeLightweight)
	createSource(t, handle, kindDanmNet, "app", "storage", nil,
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge", "Options": map[string]any{"cniConfig": map[string]any{"name": "other"}}}})
	createSource(t, handle, kindDanmNet, "app", "fine", nil,
		map[string]any{"spec": map[string]any{"NetworkID": "fine", "NetworkType": "bridge"}})
	err := (copyNetworkObjects{}).Execute(context.Background(), handle)
	if err == nil || !strings.Contains(err.Error(), "DanmNet app/storage carries spec.Options.cniConfig") {
		t.Fatalf("a source carrying cniConfig is copied: %v", err)
	}
	readCopy(t, handle, kindDanmNet, "app", "fine")
}

func TestCopyRollbackReleasesWebhookMarkedNads(t *testing.T) {
	handle := copyHandle(t, cluster.ModeLightweight)
	ctx := context.Background()
	createSource(t, handle, kindDanmNet, "app", "storage",
		map[string]any{"annotations": map[string]any{CniConfigTagKey: "storage-conf"}},
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge"}})
	if err := (copyNetworkObjects{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	created := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": NewGroup + "/" + Version, "kind": kindDanmNet.Kind,
		"metadata": map[string]any{"name": "user", "namespace": "app"},
		"spec":     map[string]any{"NetworkID": "user", "NetworkType": "bridge", "Options": map[string]any{"cniConfig": map[string]any{"name": "user-conf"}}},
	}}
	if _, err := objectClient(handle, kindDanmNet, kindDanmNet.NewResource(), "app").Create(ctx, created, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	createNad(t, handle, "app", "user-conf", bridgeConfig, true)
	createNad(t, handle, "app", "storage-conf", bridgeConfig, true)
	if err := (copyNetworkObjects{}).Rollback(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if _, marked := readNad(t, handle, "app", "user-conf").GetAnnotations()[CniConfigOnlyKey]; marked {
		t.Fatal("the NetworkAttachmentDefinition the webhook marked keeps its annotation")
	}
	if _, marked := readNad(t, handle, "app", "storage-conf").GetAnnotations()[CniConfigOnlyKey]; !marked {
		t.Fatal("the NetworkAttachmentDefinition of a tagged network lost its annotation")
	}
	if detectCopyStep(t, handle) != engine.StateNotStarted {
		t.Fatal("the copies are not deleted")
	}
}

func TestInstallCniBinariesCreatesTaggedNads(t *testing.T) {
	withCniConfDir(t, map[string]string{"storage.conf": bridgeConfig})
	handle := cniHandle(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "app"}})
	handle.Options.NoCanary = true
	serveNadApi(handle)
	ctx := context.Background()
	createSource(t, handle, kindTenantNetwork, "app", "storage",
		map[string]any{"annotations": map[string]any{CniConfigTagKey: "storage-conf"}},
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge"}})
	if err := (installCniBinaries{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	nad := readNad(t, handle, "app", "storage-conf")
	if nad == nil {
		t.Fatal("the NetworkAttachmentDefinition of the tagged network is not created")
	}
	config, _, _ := unstructured.NestedString(nad.Object, "spec", "config")
	if config != bridgeConfig || nad.GetAnnotations()[CniConfigOnlyKey] != "true" {
		t.Fatalf("the NetworkAttachmentDefinition holds %q with annotations %v", config, nad.GetAnnotations())
	}
	if detectCniStep(t, handle) != engine.StateDone {
		t.Fatal("step 12 does not read as done after it ran")
	}
	if err := (installCniBinaries{}).Execute(ctx, handle); err != nil {
		t.Fatalf("a second run refuses the NetworkAttachmentDefinition it created: %v", err)
	}
	if err := handle.Dynamic.Resource(nadResource).Namespace("app").Delete(ctx, "storage-conf", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if detectCniStep(t, handle) != engine.StatePartial {
		t.Fatal("step 12 reads as done without its NetworkAttachmentDefinition")
	}
	createNad(t, handle, "app", "storage-conf", bridgeConfig, true)
	if err := (installCniBinaries{}).Rollback(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if readNad(t, handle, "app", "storage-conf") != nil {
		t.Fatal("rollback leaves the NetworkAttachmentDefinition of the tagged network behind")
	}
}

func TestInstallCniBinariesRefusesForeignNad(t *testing.T) {
	withCniConfDir(t, map[string]string{"storage.conf": bridgeConfig})
	handle := cniHandle(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "app"}})
	handle.Options.NoCanary = true
	serveNadApi(handle)
	copiers := 0
	handle.Kube.(*kubefake.Clientset).PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		if _, isDaemonSet := action.(k8stesting.CreateAction).GetObject().(*appsv1.DaemonSet); isDaemonSet {
			copiers++
		}
		return false, nil, nil
	})
	createSource(t, handle, kindTenantNetwork, "app", "storage",
		map[string]any{"annotations": map[string]any{CniConfigTagKey: "storage-conf"}},
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge"}})
	createNad(t, handle, "app", "storage-conf", bridgeConfig, false)
	err := (installCniBinaries{}).Execute(context.Background(), handle)
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("step 12 takes over a NetworkAttachmentDefinition in use: %v", err)
	}
	if copiers != 0 {
		t.Fatal("the CNI binaries are copied although the NetworkAttachmentDefinitions are not in place")
	}
}
