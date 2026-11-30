package v43to44

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	danmtypes "github.com/danm-cni/danm/crd/apis/danm/v1"
	"github.com/danm-cni/danm/pkg/netcontrol"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/retry"
)

const (
	CniConfigTagKey    = "dma.danm.io/cni-config"
	CniConfigOnlyKey   = netcontrol.NadCniConfigAnnotation
	NadGroup           = "k8s.cni.cncf.io"
	nadPlural          = "network-attachment-definitions"
	nadKind            = "NetworkAttachmentDefinition"
	cniConfigNadsKey   = "cni-config-nads"
	cniConfigExtension = ".conf"
)

var CniConfDir = "/host/cni/net.d"

var nadResource = schema.GroupVersionResource{Group: NadGroup, Version: "v1", Resource: nadPlural}

type cniConfigNad struct {
	Ref      danmtypes.CniConfigRef `json:"ref"`
	Config   string                 `json:"-"`
	Networks []string               `json:"networks"`
	Files    []string               `json:"files"`
}

func (nad *cniConfigNad) name() string {
	return objectName(nad.Ref.Namespace, nad.Ref.Name)
}

func isStaticDelegate(network *danmtypes.DanmNet) bool {
	switch strings.ToLower(network.Spec.NetworkType) {
	case "", "ipvlan", "macvlan", "sriov":
		return false
	}
	return true
}

func networkLabel(network *danmtypes.DanmNet) string {
	return network.Kind + " " + objectName(network.Namespace, network.Name)
}

func ParseCniConfigTag(network *danmtypes.DanmNet) (danmtypes.CniConfigRef, bool, error) {
	value, tagged := network.Annotations[CniConfigTagKey]
	if !tagged {
		return danmtypes.CniConfigRef{}, false, nil
	}
	invalid := func(reason string) error {
		return fmt.Errorf("%s has a %s annotation of %q, %s", networkLabel(network), CniConfigTagKey, value, reason)
	}
	ref := danmtypes.CniConfigRef{}
	parts := strings.Split(strings.TrimSpace(value), "/")
	switch len(parts) {
	case 1:
		ref.Name = parts[0]
	case 2:
		ref.Namespace, ref.Name = parts[0], parts[1]
		if errs := validation.IsDNS1123Label(ref.Namespace); len(errs) > 0 {
			return ref, true, invalid("whose namespace is invalid: " + strings.Join(errs, ", "))
		}
	default:
		return ref, true, invalid("which is neither <name> nor <namespace>/<name>")
	}
	if errs := validation.IsDNS1123Subdomain(ref.Name); len(errs) > 0 {
		return ref, true, invalid("whose name is invalid: " + strings.Join(errs, ", "))
	}
	if !isStaticDelegate(network) {
		return ref, true, invalid(fmt.Sprintf("but its NetworkType %q is not a static delegate, which DANM %s configures from a NetworkAttachmentDefinition only", network.Spec.NetworkType, TargetRelease))
	}
	switch network.Kind {
	case kindTenantNetwork.Kind:
		if ref.Namespace != "" && ref.Namespace != network.Namespace {
			return ref, true, invalid("but a TenantNetwork can only use a NetworkAttachmentDefinition of its own namespace " + network.Namespace)
		}
		ref.Namespace = network.Namespace
	case kindClusterNetwork.Kind:
		if ref.Namespace == "" {
			return ref, true, invalid("but a ClusterNetwork must name the namespace of its NetworkAttachmentDefinition, as <namespace>/<name>")
		}
	default:
		if ref.Namespace == "" {
			ref.Namespace = network.Namespace
		}
	}
	return ref, true, nil
}

func sourceCniConfigProblem(kind apiKind, item *unstructured.Unstructured) string {
	if _, found, _ := unstructured.NestedFieldNoCopy(item.Object, "spec", "Options", "cniConfig"); !found {
		return ""
	}
	return cniConfigFieldProblem(kind.Kind + " " + objectName(item.GetNamespace(), item.GetName()))
}

func cniConfigFieldProblem(label string) string {
	return fmt.Sprintf("%s carries spec.Options.cniConfig, which DANM %s ignores but DANM %s would act on; remove it from the %s object, and tag the network with %s if a NetworkAttachmentDefinition is wanted",
		label, SourceRelease, TargetRelease, OldGroup, CniConfigTagKey)
}

func cniConfigFile(network *danmtypes.DanmNet) (string, error) {
	id := network.Spec.NetworkID
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) {
		return "", fmt.Errorf("%s has the NetworkID %q, which names no CNI config file", networkLabel(network), id)
	}
	return id + cniConfigExtension, nil
}

func readCniConfigFile(dir string, network *danmtypes.DanmNet) (string, string, error) {
	file, err := cniConfigFile(network)
	if err != nil {
		return "", "", err
	}
	raw, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		return file, "", fmt.Errorf("the CNI config file %s of %s cannot be read from %s: %w", file, networkLabel(network), dir, err)
	}
	var config map[string]any
	if err := json.Unmarshal(raw, &config); err != nil {
		return file, "", fmt.Errorf("the CNI config file %s of %s is not a JSON object: %w", file, networkLabel(network), err)
	}
	if _, isConfList := config["plugins"]; isConfList {
		return file, "", fmt.Errorf("the CNI config file %s of %s is a conflist, which DANM %s refuses from a NetworkAttachmentDefinition", file, networkLabel(network), TargetRelease)
	}
	return file, string(raw), nil
}

func planCniConfigNads(networks []*danmtypes.DanmNet, dir string) ([]*cniConfigNad, []string) {
	planned := map[danmtypes.CniConfigRef]*cniConfigNad{}
	problems := []string{}
	for _, network := range networks {
		ref, tagged, err := ParseCniConfigTag(network)
		if !tagged {
			continue
		}
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		file, config, err := readCniConfigFile(dir, network)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		nad, found := planned[ref]
		if !found {
			nad = &cniConfigNad{Ref: ref, Config: config}
			planned[ref] = nad
		} else if nad.Config != config {
			problems = append(problems, fmt.Sprintf("%s and %s both name NetworkAttachmentDefinition %s, but their CNI config files differ",
				networkLabel(network), strings.Join(nad.Networks, ", "), nad.name()))
			continue
		}
		nad.Networks = append(nad.Networks, networkLabel(network))
		if !containsString(nad.Files, file) {
			nad.Files = append(nad.Files, file)
		}
	}
	nads := make([]*cniConfigNad, 0, len(planned))
	for _, nad := range planned {
		nads = append(nads, nad)
	}
	sort.Slice(nads, func(left, right int) bool { return nads[left].name() < nads[right].name() })
	return nads, problems
}

func containsString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func nadApiServed(handle *cluster.Handle) (bool, error) {
	resources, err := handle.Discovery.ServerResourcesForGroupVersion(nadResource.GroupVersion().String())
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cannot discover the %s API: %w", nadResource.GroupVersion(), err)
	}
	for _, resource := range resources.APIResources {
		if resource.Name == nadPlural {
			return true, nil
		}
	}
	return false, nil
}

func verifyNadTargets(ctx context.Context, handle *cluster.Handle, nads []*cniConfigNad, installable bool) ([]string, bool, error) {
	if len(nads) == 0 {
		return nil, true, nil
	}
	served, err := nadApiServed(handle)
	if err != nil {
		return nil, false, err
	}
	if !served && !installable {
		return []string{fmt.Sprintf("networks are tagged with %s, but the cluster does not serve %s %ss to hold their CNI config; step 2 installs CRD %s only for networks tagged before it ran, "+
			"so roll back to step 2 and run it again", CniConfigTagKey, nadResource.GroupVersion(), nadKind, NadCrdName)}, false, nil
	}
	problems := []string{}
	namespaces := map[string]bool{}
	for _, nad := range nads {
		if _, checked := namespaces[nad.Ref.Namespace]; !checked {
			_, err := handle.Kube.CoreV1().Namespaces().Get(ctx, nad.Ref.Namespace, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				return nil, served, fmt.Errorf("cannot read namespace %s: %w", nad.Ref.Namespace, err)
			}
			namespaces[nad.Ref.Namespace] = err == nil
		}
		if !namespaces[nad.Ref.Namespace] {
			problems = append(problems, fmt.Sprintf("%s names NetworkAttachmentDefinition %s, whose namespace does not exist", strings.Join(nad.Networks, ", "), nad.name()))
			continue
		}
		if !served {
			continue
		}
		existing, err := getNad(ctx, handle, nad.Ref)
		if err != nil {
			return nil, served, err
		}
		if existing != nil && !nadReusable(existing, nad) {
			problems = append(problems, fmt.Sprintf("%s names NetworkAttachmentDefinition %s, which already exists with another config or without the %s annotation; "+
				"annotating a NetworkAttachmentDefinition in use would make netwatcher remove its host interfaces, so choose another name", strings.Join(nad.Networks, ", "), nad.name(), CniConfigOnlyKey))
		}
	}
	return problems, served, nil
}

func anyCniConfigTag(networks []*danmtypes.DanmNet) bool {
	for _, network := range networks {
		if _, tagged := network.Annotations[CniConfigTagKey]; tagged {
			return true
		}
	}
	return false
}

func getNad(ctx context.Context, handle *cluster.Handle, ref danmtypes.CniConfigRef) (*unstructured.Unstructured, error) {
	existing, err := handle.Dynamic.Resource(nadResource).Namespace(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cannot read NetworkAttachmentDefinition %s: %w", objectName(ref.Namespace, ref.Name), err)
	}
	return existing, nil
}

func nadReusable(existing *unstructured.Unstructured, nad *cniConfigNad) bool {
	if _, marked := existing.GetAnnotations()[CniConfigOnlyKey]; !marked {
		return false
	}
	config, _, _ := unstructured.NestedString(existing.Object, "spec", "config")
	return config == nad.Config
}

func nadObject(nad *cniConfigNad) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"config": nad.Config},
	}}
	object.SetAPIVersion(nadResource.GroupVersion().String())
	object.SetKind(nadKind)
	object.SetNamespace(nad.Ref.Namespace)
	object.SetName(nad.Ref.Name)
	object.SetAnnotations(map[string]string{CniConfigOnlyKey: "true"})
	return object
}

func sourceNetworks(ctx context.Context, handle *cluster.Handle) ([]*danmtypes.DanmNet, error) {
	networks := []*danmtypes.DanmNet{}
	for _, kind := range networkKinds(handle.Mode) {
		if kind == kindTenantConfig {
			continue
		}
		err := eachObject(ctx, handle, kind.OldResource(), func(item *unstructured.Unstructured) error {
			network := &danmtypes.DanmNet{}
			if err := decodeObjectInto(kind, item, network); err != nil {
				return err
			}
			network.Kind = kind.Kind
			networks = append(networks, network)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return networks, nil
}

func ensureCniConfigNads(ctx context.Context, handle *cluster.Handle) error {
	networks, err := sourceNetworks(ctx, handle)
	if err != nil {
		return err
	}
	nads, problems := planCniConfigNads(networks, CniConfDir)
	targetProblems, _, err := verifyNadTargets(ctx, handle, nads, false)
	if err != nil {
		return err
	}
	problems = append(problems, targetProblems...)
	if len(problems) > 0 {
		return fmt.Errorf("the CNI config of the tagged networks cannot be moved into NetworkAttachmentDefinitions, %d problems:\n  - %s", len(problems), strings.Join(problems, "\n  - "))
	}
	if len(nads) == 0 {
		return nil
	}
	encoded, err := json.Marshal(nads)
	if err != nil {
		return fmt.Errorf("cannot serialise the NetworkAttachmentDefinitions of the tagged networks: %w", err)
	}
	if err := handle.SaveSnapshot(ctx, cniConfigNadsKey, string(encoded)); err != nil {
		return err
	}
	created := 0
	for _, nad := range nads {
		existing, err := getNad(ctx, handle, nad.Ref)
		if err != nil {
			return err
		}
		if existing != nil {
			continue
		}
		if _, err := handle.Dynamic.Resource(nadResource).Namespace(nad.Ref.Namespace).Create(ctx, nadObject(nad), metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("cannot create NetworkAttachmentDefinition %s: %w", nad.name(), err)
		}
		created++
	}
	handle.Printf("The CNI config of %d tagged networks is held by %d NetworkAttachmentDefinitions, %d of them created now.", countNetworks(nads), len(nads), created)
	return nil
}

func countNetworks(nads []*cniConfigNad) int {
	count := 0
	for _, nad := range nads {
		count += len(nad.Networks)
	}
	return count
}

func recordedCniConfigNads(ctx context.Context, handle *cluster.Handle) ([]*cniConfigNad, error) {
	raw, found, err := handle.LoadStepSnapshot(ctx, PlanID, installCniBinaries{}.Meta().ID, cniConfigNadsKey)
	if err != nil || !found {
		return nil, err
	}
	nads := []*cniConfigNad{}
	if err := json.Unmarshal([]byte(raw), &nads); err != nil {
		return nil, fmt.Errorf("the recorded NetworkAttachmentDefinitions of step 12 are malformed: %w", err)
	}
	return nads, nil
}

func cniConfigNadsPresent(ctx context.Context, handle *cluster.Handle) (bool, error) {
	nads, err := recordedCniConfigNads(ctx, handle)
	if err != nil {
		return false, err
	}
	for _, nad := range nads {
		existing, err := getNad(ctx, handle, nad.Ref)
		if err != nil {
			return false, err
		}
		if existing == nil {
			return false, nil
		}
		if _, marked := existing.GetAnnotations()[CniConfigOnlyKey]; !marked {
			return false, nil
		}
	}
	return true, nil
}

func deleteCniConfigNads(ctx context.Context, handle *cluster.Handle) error {
	nads, err := recordedCniConfigNads(ctx, handle)
	if err != nil {
		return err
	}
	deleted := 0
	for _, nad := range nads {
		err := handle.Dynamic.Resource(nadResource).Namespace(nad.Ref.Namespace).Delete(ctx, nad.Ref.Name, metav1.DeleteOptions{})
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("cannot delete NetworkAttachmentDefinition %s: %w", nad.name(), err)
		}
		deleted++
	}
	if len(nads) > 0 {
		handle.Printf("%d NetworkAttachmentDefinitions of the tagged networks are deleted, their networks are configured from the node files again.", deleted)
	}
	return nil
}

func reportCniConfigFiles(ctx context.Context, handle *cluster.Handle) error {
	nads, err := recordedCniConfigNads(ctx, handle)
	if err != nil || len(nads) == 0 {
		return err
	}
	files := []string{}
	for _, nad := range nads {
		for _, file := range nad.Files {
			if !containsString(files, file) {
				files = append(files, file)
			}
		}
	}
	sort.Strings(files)
	handle.Printf("DANM %s reads the CNI config of the tagged networks from their NetworkAttachmentDefinitions, these files of the CNI config directory of every node can be removed: %s",
		TargetRelease, strings.Join(files, ", "))
	return nil
}

func resolvedCniConfigRef(network *danmtypes.DanmNet) (danmtypes.CniConfigRef, bool) {
	ref := network.Spec.Options.CniConfig
	if ref == (danmtypes.CniConfigRef{}) || ref.Name == "" {
		return ref, false
	}
	switch network.Kind {
	case kindTenantNetwork.Kind:
		ref.Namespace = network.Namespace
	case kindClusterNetwork.Kind:
		if ref.Namespace == "" {
			return ref, false
		}
	default:
		if ref.Namespace == "" {
			ref.Namespace = network.Namespace
		}
	}
	return ref, true
}

func releaseCniConfigNads(ctx context.Context, handle *cluster.Handle) error {
	tagged := map[danmtypes.CniConfigRef]bool{}
	sources, err := sourceNetworks(ctx, handle)
	if err != nil {
		return err
	}
	for _, network := range sources {
		if ref, isTagged, err := ParseCniConfigTag(network); isTagged && err == nil {
			tagged[ref] = true
		}
	}
	refs := map[danmtypes.CniConfigRef]bool{}
	for _, kind := range networkKinds(handle.Mode) {
		if kind == kindTenantConfig {
			continue
		}
		err := eachObject(ctx, handle, kind.NewResource(), func(item *unstructured.Unstructured) error {
			network := &danmtypes.DanmNet{}
			if err := decodeObjectInto(kind, item, network); err != nil {
				return err
			}
			network.Kind = kind.Kind
			if ref, referenced := resolvedCniConfigRef(network); referenced && !tagged[ref] {
				refs[ref] = true
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	released := 0
	for ref := range refs {
		changed, err := releaseNad(ctx, handle, ref)
		if err != nil {
			return err
		}
		if changed {
			released++
		}
	}
	if released > 0 {
		handle.Printf("%d NetworkAttachmentDefinitions referenced by %s networks lost their %s annotation.", released, NewGroup, CniConfigOnlyKey)
	}
	return nil
}

func releaseNad(ctx context.Context, handle *cluster.Handle, ref danmtypes.CniConfigRef) (bool, error) {
	changed := false
	client := handle.Dynamic.Resource(nadResource).Namespace(ref.Namespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := getNad(ctx, handle, ref)
		if err != nil || existing == nil {
			return err
		}
		annotations := existing.GetAnnotations()
		if _, marked := annotations[CniConfigOnlyKey]; !marked {
			return nil
		}
		delete(annotations, CniConfigOnlyKey)
		existing.SetAnnotations(annotations)
		if _, err := client.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
			return err
		}
		changed = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("cannot remove the %s annotation of NetworkAttachmentDefinition %s: %w", CniConfigOnlyKey, objectName(ref.Namespace, ref.Name), err)
	}
	return changed, nil
}
