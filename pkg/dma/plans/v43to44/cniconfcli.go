package v43to44

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	danmtypes "github.com/danm-cni/danm/crd/apis/danm/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

var taggableKinds = []apiKind{kindDanmNet, kindTenantNetwork, kindClusterNetwork}

func ListCniConfigTags(ctx context.Context, handle *cluster.Handle, out io.Writer) error {
	networks := []*danmtypes.DanmNet{}
	for _, kind := range taggableKinds {
		err := eachObject(ctx, handle, kind.OldResource(), func(item *unstructured.Unstructured) error {
			network := &danmtypes.DanmNet{}
			if err := decodeObjectInto(kind, item, network); err != nil {
				return err
			}
			network.Kind = kind.Kind
			_, tagged := network.Annotations[CniConfigTagKey]
			if tagged || isStaticDelegate(network) {
				networks = append(networks, network)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if len(networks) == 0 {
		fmt.Fprintf(out, "No static delegate network exists in the %s group.\n", OldGroup)
		return nil
	}
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "KIND\tNAME\tTYPE\tNETWORKID\tFILE\tTAG\tNAD\tVERDICT")
	for _, network := range networks {
		file, err := cniConfigFile(network)
		if err != nil {
			file = ""
		}
		tag, nad, verdict := "-", "-", "-"
		if value, tagged := network.Annotations[CniConfigTagKey]; tagged {
			tag = value
			verdict = cniConfigVerdict(network)
			if ref, _, err := ParseCniConfigTag(network); err == nil {
				nad = objectName(ref.Namespace, ref.Name)
			}
		}
		fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", network.Kind, objectName(network.Namespace, network.Name),
			orDash(network.Spec.NetworkType), orDash(network.Spec.NetworkID), orDash(file), tag, nad, verdict)
	}
	writer.Flush()
	nads, problems := planCniConfigNads(networks, CniConfDir)
	targetProblems, served, err := verifyNadTargets(ctx, handle, nads, true)
	if err != nil {
		return err
	}
	if !served {
		fmt.Fprintf(out, "The cluster does not serve %s %ss, step 2 installs CRD %s for the tagged networks.\n", nadResource.GroupVersion(), nadKind, NadCrdName)
	}
	for _, problem := range append(problems, targetProblems...) {
		fmt.Fprintf(out, "PROBLEM: %s\n", problem)
	}
	return nil
}

func cniConfigVerdict(network *danmtypes.DanmNet) string {
	if _, _, err := ParseCniConfigTag(network); err != nil {
		return "INVALID TAG"
	}
	if _, _, err := readCniConfigFile(CniConfDir, network); err != nil {
		return "FILE PROBLEM"
	}
	return "ok"
}

func SetCniConfigTag(ctx context.Context, handle *cluster.Handle, target, value string, out io.Writer) error {
	kind, network, err := taggedNetwork(ctx, handle, target)
	if err != nil {
		return err
	}
	before := network.Annotations[CniConfigTagKey]
	if network.Annotations == nil {
		network.Annotations = map[string]string{}
	}
	network.Annotations[CniConfigTagKey] = value
	if _, _, err := ParseCniConfigTag(network); err != nil {
		return err
	}
	if err := patchNetworkAnnotation(ctx, handle, kind, network, CniConfigTagKey, &value); err != nil {
		return err
	}
	fmt.Fprintf(out, "%s: %s %s -> %s\n", networkLabel(network), CniConfigTagKey, orNone(before), value)
	return nil
}

func ClearCniConfigTag(ctx context.Context, handle *cluster.Handle, target string, out io.Writer) error {
	kind, network, err := taggedNetwork(ctx, handle, target)
	if err != nil {
		return err
	}
	before, tagged := network.Annotations[CniConfigTagKey]
	if !tagged {
		fmt.Fprintf(out, "%s carries no %s annotation.\n", networkLabel(network), CniConfigTagKey)
		return nil
	}
	if err := patchNetworkAnnotation(ctx, handle, kind, network, CniConfigTagKey, nil); err != nil {
		return err
	}
	fmt.Fprintf(out, "%s: %s %s -> none\n", networkLabel(network), CniConfigTagKey, before)
	return nil
}

func taggedNetwork(ctx context.Context, handle *cluster.Handle, target string) (apiKind, *danmtypes.DanmNet, error) {
	kind, namespace, name, err := parseNetworkTarget(target)
	if err != nil {
		return kind, nil, err
	}
	item, err := objectClient(handle, kind, kind.OldResource(), namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return kind, nil, fmt.Errorf("%s %s does not exist in the %s group", kind.Kind, objectName(namespace, name), OldGroup)
	}
	if err != nil {
		return kind, nil, fmt.Errorf("cannot read %s %s: %w", kind.Kind, objectName(namespace, name), err)
	}
	network := &danmtypes.DanmNet{}
	if err := decodeObjectInto(kind, item, network); err != nil {
		return kind, nil, err
	}
	network.Kind = kind.Kind
	return kind, network, nil
}

func parseNetworkTarget(target string) (apiKind, string, string, error) {
	parts := strings.Split(target, "/")
	for _, kind := range taggableKinds {
		if len(parts) == 0 || !strings.EqualFold(parts[0], kind.Kind) {
			continue
		}
		switch {
		case kind.Namespaced && len(parts) == 3 && parts[1] != "" && parts[2] != "":
			return kind, parts[1], parts[2], nil
		case !kind.Namespaced && len(parts) == 2 && parts[1] != "":
			return kind, "", parts[1], nil
		case !kind.Namespaced && len(parts) == 3 && parts[1] == "" && parts[2] != "":
			return kind, "", parts[2], nil
		}
		return kind, "", "", fmt.Errorf("%q does not name a %s, which is written %s", target, kind.Kind, networkTargetSyntax(kind))
	}
	return apiKind{}, "", "", fmt.Errorf("%q does not name a network, which is written DanmNet/<namespace>/<name>, TenantNetwork/<namespace>/<name> or ClusterNetwork/<name>", target)
}

func networkTargetSyntax(kind apiKind) string {
	if kind.Namespaced {
		return kind.Kind + "/<namespace>/<name>"
	}
	return kind.Kind + "/<name>"
}

func patchNetworkAnnotation(ctx context.Context, handle *cluster.Handle, kind apiKind, network *danmtypes.DanmNet, key string, value *string) error {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]any{key: value}}})
	if err != nil {
		return fmt.Errorf("cannot build the annotation patch: %w", err)
	}
	if _, err := objectClient(handle, kind, kind.OldResource(), network.Namespace).Patch(ctx, network.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("cannot annotate %s: %w", networkLabel(network), err)
	}
	return nil
}
