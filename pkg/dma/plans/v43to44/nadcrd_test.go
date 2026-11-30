package v43to44

import (
	"context"
	"strings"
	"testing"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	"github.com/danm-cni/danm-utils/pkg/dma/engine"
	"github.com/danm-cni/danm-utils/pkg/dma/state"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func nadCrdHandle(t *testing.T, tagged bool) *cluster.Handle {
	t.Helper()
	fixture := &crdFixture{mode: cluster.ModeLightweight}
	tag := ""
	if tagged {
		tag = "storage-conf"
	}
	fixture.objects = append(fixture.objects, &unstructured.Unstructured{Object: staticSource(kindDanmNet, "app", "storage", "storage", tag)})
	handle, _ := fixture.handle(t)
	handle.Discovery = handle.Kube.Discovery()
	if _, err := handle.State.Mutate(context.Background(), PlanID, func(record *state.PlanRecord) error {
		record.UpsertStep(state.StepRecord{ID: 2, Name: "install-new-crds", Status: state.StatusRunning})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	handle.BeginStep(PlanID, 2)
	return handle
}

func nadCrdExists(t *testing.T, handle *cluster.Handle) bool {
	t.Helper()
	_, err := handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Get(context.Background(), NadCrdName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}

func TestEmbeddedNadCrd(t *testing.T) {
	crd, err := nadCrd()
	if err != nil {
		t.Fatal(err)
	}
	if crd.Spec.Group != NadGroup || crd.Spec.Names.Plural != nadPlural || crd.Spec.Names.Kind != nadKind || crd.Spec.Scope != "Namespaced" {
		t.Fatalf("the embedded CRD describes %s %s %s %s", crd.Spec.Group, crd.Spec.Names.Plural, crd.Spec.Names.Kind, crd.Spec.Scope)
	}
	if len(crd.Spec.Versions) != 1 || crd.Spec.Versions[0].Name != "v1" || !crd.Spec.Versions[0].Served || !crd.Spec.Versions[0].Storage {
		t.Fatalf("the embedded CRD does not serve and store v1: %+v", crd.Spec.Versions)
	}
}

func TestInstallNewCrdsInstallsNadCrdForTaggedNetworks(t *testing.T) {
	handle := nadCrdHandle(t, true)
	ctx := context.Background()
	if err := (installNewCrds{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if !nadCrdExists(t, handle) {
		t.Fatal("the NetworkAttachmentDefinition CRD is not installed for a tagged network")
	}
	if detectCrds(t, handle) != engine.StateDone {
		t.Fatal("step 2 does not read as done after installing the NetworkAttachmentDefinition CRD")
	}
	if err := handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Delete(ctx, NadCrdName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if detectCrds(t, handle) != engine.StatePartial {
		t.Fatal("step 2 reads as done without the NetworkAttachmentDefinition CRD it installed")
	}
	if err := (installNewCrds{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if err := (installNewCrds{}).Rollback(ctx, handle); err != nil {
		t.Fatal(err)
	}
	if nadCrdExists(t, handle) {
		t.Fatal("rollback leaves the NetworkAttachmentDefinition CRD it installed behind")
	}
}

func TestInstallNewCrdsLeavesNadApiAloneWhenNotNeeded(t *testing.T) {
	handle := nadCrdHandle(t, false)
	if err := (installNewCrds{}).Execute(context.Background(), handle); err != nil {
		t.Fatal(err)
	}
	if nadCrdExists(t, handle) {
		t.Fatal("the NetworkAttachmentDefinition CRD is installed without a tagged network")
	}

	handle = nadCrdHandle(t, true)
	serveNadApi(handle)
	if err := (installNewCrds{}).Execute(context.Background(), handle); err != nil {
		t.Fatal(err)
	}
	if nadCrdExists(t, handle) {
		t.Fatal("the NetworkAttachmentDefinition CRD is installed although the API is served")
	}
	if err := (installNewCrds{}).Rollback(context.Background(), handle); err != nil {
		t.Fatal(err)
	}
}

func TestInstallNewCrdsRollbackKeepsPopulatedNadCrd(t *testing.T) {
	handle := nadCrdHandle(t, true)
	ctx := context.Background()
	if err := (installNewCrds{}).Execute(ctx, handle); err != nil {
		t.Fatal(err)
	}
	createNad(t, handle, "app", "user-conf", bridgeConfig, false)
	err := (installNewCrds{}).Rollback(ctx, handle)
	if err == nil || !strings.Contains(err.Error(), "holds NetworkAttachmentDefinitions") {
		t.Fatalf("rollback deletes a NetworkAttachmentDefinition CRD holding objects: %v", err)
	}
	if !nadCrdExists(t, handle) || len(newGroupCrds(t, handle)) == 0 {
		t.Fatal("a refused rollback deleted CRDs")
	}
}

func TestPreflightPlansNadCrdInstallation(t *testing.T) {
	handle, out := cniConfigFixture(t).handle(t)
	if err := execute(t, handle); err != nil {
		t.Fatalf("preflight fails on a cluster without the NetworkAttachmentDefinition API: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "step 2 installs CRD "+NadCrdName) {
		t.Fatalf("preflight does not announce the NetworkAttachmentDefinition CRD:\n%s", out.String())
	}
}

func TestInstallCniBinariesRequiresNadApi(t *testing.T) {
	withCniConfDir(t, map[string]string{"storage.conf": bridgeConfig})
	handle := cniHandle(t)
	handle.Discovery = handle.Kube.Discovery()
	createNamespace(t, handle, "app")
	createSource(t, handle, kindTenantNetwork, "app", "storage",
		map[string]any{"annotations": map[string]any{CniConfigTagKey: "storage-conf"}},
		map[string]any{"spec": map[string]any{"NetworkID": "storage", "NetworkType": "bridge"}})
	err := (installCniBinaries{}).Execute(context.Background(), handle)
	if err == nil || !strings.Contains(err.Error(), "roll back to step 2") {
		t.Fatalf("step 12 runs without the NetworkAttachmentDefinition API: %v", err)
	}
}
