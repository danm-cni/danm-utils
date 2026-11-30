package v43to44

import (
	"context"
	"fmt"
	"io"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	danmtypes "github.com/danm-cni/danm/crd/apis/danm/v1"
	"github.com/danm-cni/danm/pkg/mtu"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func ListMtuTags(ctx context.Context, handle *cluster.Handle, out io.Writer) error {
	networks := []*danmtypes.DanmNet{}
	for _, kind := range taggableKinds {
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
			return err
		}
	}
	if len(networks) == 0 {
		fmt.Fprintf(out, "No network exists in the %s group.\n", OldGroup)
		return nil
	}
	risks := classifyMtu(networks)
	writeMtuTable(out, risks)
	atRisk, invalid := 0, 0
	for _, risk := range risks {
		switch {
		case risk.Err != nil:
			invalid++
			fmt.Fprintf(out, "PROBLEM: %s\n", risk.Err.Error())
		case risk.AtRisk():
			atRisk++
		}
	}
	fmt.Fprintf(out, "%d networks, %d at risk of an MTU of %d, %d with an invalid tag.\n", len(networks), atRisk, mtu.DefaultMtu, invalid)
	return nil
}

func SetMtuTag(ctx context.Context, handle *cluster.Handle, target, value string, out io.Writer) error {
	kind, network, err := taggedNetwork(ctx, handle, target)
	if err != nil {
		return err
	}
	before := network.Annotations[MtuTagKey]
	if network.Annotations == nil {
		network.Annotations = map[string]string{}
	}
	network.Annotations[MtuTagKey] = value
	if _, _, err := ParseMtuTag(network); err != nil {
		return err
	}
	if err := patchNetworkAnnotation(ctx, handle, kind, network, MtuTagKey, &value); err != nil {
		return err
	}
	fmt.Fprintf(out, "%s: %s %s -> %s\n", networkLabel(network), MtuTagKey, orNone(before), value)
	return nil
}

func ClearMtuTag(ctx context.Context, handle *cluster.Handle, target string, out io.Writer) error {
	kind, network, err := taggedNetwork(ctx, handle, target)
	if err != nil {
		return err
	}
	before, tagged := network.Annotations[MtuTagKey]
	if !tagged {
		fmt.Fprintf(out, "%s carries no %s annotation.\n", networkLabel(network), MtuTagKey)
		return nil
	}
	if err := patchNetworkAnnotation(ctx, handle, kind, network, MtuTagKey, nil); err != nil {
		return err
	}
	fmt.Fprintf(out, "%s: %s %s -> none\n", networkLabel(network), MtuTagKey, before)
	return nil
}
