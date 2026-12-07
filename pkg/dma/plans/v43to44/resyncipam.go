package v43to44

import (
	"context"
	"net"
	"strings"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	danmtypes "github.com/danm-cni/danm/crd/apis/danm/v1"
	"github.com/danm-cni/danm/pkg/bitarray"
	"github.com/danm-cni/danm/pkg/ipam"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// liveHolders is what step 13 knows about who holds an address or a VNI when it carries the
// allocation state over. Step 12 makes the danm.io group live: from then on the 4.4 CNI
// allocates and frees addresses there only, and the old group's allocation state is no longer
// the whole truth. A plain copy of the old bitmasks would free every address the 4.4 CNI handed
// out since step 12, and the next Pod would be given an address which is still in use.
type liveHolders struct {
	// native holds the addresses of the DanmEps the 4.4 CNI wrote, per network. They have no
	// old-group original, so the old bitmasks know nothing of them.
	native map[networkKey][]string
	// held holds every IP an endpoint of a live Pod holds, per network.
	held map[networkKey]map[string]bool
	// dead holds the addresses of the old-group DanmEps whose Pod is gone, per network. The
	// 4.4 CNI deleted their copies on CNI DEL and freed their addresses in the danm.io group,
	// but never touched the old group, so the old bitmasks still claim them.
	dead map[networkKey][]string
	// deadEndpoints names the old-group DanmEps whose Pod is gone.
	deadEndpoints map[string]bool
	// nativeVnis holds the VNIs of the danm.io TenantNetworks without an old-group original,
	// per host device and VNI type, which the 4.4 webhook reserved in the danm.io TenantConfig.
	nativeVnis map[vniKey][]int
}

type vniKey struct {
	Device  string
	VniType string
}

// collectLiveHolders lists the Pods before the old-group DanmEps. After step 12 no old-group
// DanmEp is created any more, so the Pod of every DanmEp listed afterwards was already there
// when the Pods were listed; a Pod deleted in between reads as live, which keeps its address.
func collectLiveHolders(ctx context.Context, handle *cluster.Handle) (*liveHolders, error) {
	holders := &liveHolders{
		native:        map[networkKey][]string{},
		held:          map[networkKey]map[string]bool{},
		dead:          map[networkKey][]string{},
		deadEndpoints: map[string]bool{},
		nativeVnis:    map[vniKey][]int{},
	}
	pods := map[string]types.UID{}
	err := eachPod(ctx, handle, func(pod *corev1.Pod) error {
		pods[objectName(pod.Namespace, pod.Name)] = pod.UID
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachObject(ctx, handle, kindDanmEp.OldResource(), func(item *unstructured.Unstructured) error {
		endpoint := &danmtypes.DanmEp{}
		if err := decodeObjectInto(kindDanmEp, item, endpoint); err != nil {
			return err
		}
		key := networkOfEp(endpoint)
		if podAlive(pods, endpoint) {
			holders.hold(key, endpoint)
			return nil
		}
		holders.deadEndpoints[objectName(item.GetNamespace(), item.GetName())] = true
		holders.dead[key] = append(holders.dead[key], endpointAddresses(endpoint)...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachObject(ctx, handle, kindDanmEp.NewResource(), func(item *unstructured.Unstructured) error {
		if item.GetAnnotations()[EpCopiedMarkerKey] != "" {
			return nil
		}
		endpoint := &danmtypes.DanmEp{}
		if err := decodeObjectInto(kindDanmEp, item, endpoint); err != nil {
			return err
		}
		key := networkOfEp(endpoint)
		holders.hold(key, endpoint)
		holders.native[key] = append(holders.native[key], endpointAddresses(endpoint)...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if handle.Mode != cluster.ModeProduction {
		return holders, nil
	}
	sources := map[string]bool{}
	err = eachObject(ctx, handle, kindTenantNetwork.OldResource(), func(item *unstructured.Unstructured) error {
		sources[objectName(item.GetNamespace(), item.GetName())] = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachObject(ctx, handle, kindTenantNetwork.NewResource(), func(item *unstructured.Unstructured) error {
		if sources[objectName(item.GetNamespace(), item.GetName())] {
			return nil
		}
		network := &danmtypes.DanmNet{}
		if err := decodeObjectInto(kindTenantNetwork, item, network); err != nil {
			return err
		}
		switch {
		case network.Spec.Options.Vxlan != 0:
			key := vniKey{Device: networkDevice(network), VniType: vniTypeVxlan}
			holders.nativeVnis[key] = append(holders.nativeVnis[key], network.Spec.Options.Vxlan)
		case network.Spec.Options.Vlan != 0:
			key := vniKey{Device: networkDevice(network), VniType: vniTypeVlan}
			holders.nativeVnis[key] = append(holders.nativeVnis[key], network.Spec.Options.Vlan)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return holders, nil
}

func (holders *liveHolders) hold(key networkKey, endpoint *danmtypes.DanmEp) {
	if holders.held[key] == nil {
		holders.held[key] = map[string]bool{}
	}
	for _, address := range endpointAddresses(endpoint) {
		if ip := addressIp(address); ip != nil {
			holders.held[key][ip.String()] = true
		}
	}
}

// podAlive tells whether the Pod a DanmEp was created for still exists. A DanmEp naming no Pod
// cannot be judged, and is taken as live, which keeps its address.
func podAlive(pods map[string]types.UID, endpoint *danmtypes.DanmEp) bool {
	if endpoint.Spec.Pod == "" {
		return true
	}
	uid, found := pods[objectName(endpoint.Namespace, endpoint.Spec.Pod)]
	if !found {
		return false
	}
	return endpoint.Spec.PodUID == "" || endpoint.Spec.PodUID == uid
}

func endpointAddresses(endpoint *danmtypes.DanmEp) []string {
	addresses := []string{}
	for _, address := range []string{endpoint.Spec.Iface.Address, endpoint.Spec.Iface.AddressIPv6} {
		if addressIp(address) != nil {
			addresses = append(addresses, address)
		}
	}
	return addresses
}

func addressIp(address string) net.IP {
	return net.ParseIP(strings.Split(address, "/")[0])
}

// adjustNetwork turns the allocation state of an old-group network into the state the danm.io
// copy has to hold: the addresses of Pods which are gone are freed unless a live endpoint holds
// them too, and the addresses the 4.4 CNI handed out are kept.
func (holders *liveHolders) adjustNetwork(network *danmtypes.DanmNet) {
	key := keyOfNetwork(network)
	options := &network.Spec.Options
	options.Alloc = adjustedAlloc(options.Alloc, options.Cidr, false, holders.dead[key], holders.native[key], holders.held[key])
	options.Alloc6 = adjustedAlloc(options.Alloc6, options.Pool6.Cidr, true, holders.dead[key], holders.native[key], holders.held[key])
}

// adjustedAlloc frees the released addresses no live endpoint holds and sets the kept ones,
// both of the given family, in an allocation bitmask indexed from the given CIDR, the way the
// DANM IPAM indexes it. An address outside the CIDR or the bitmask is not DANM's to track.
func adjustedAlloc(alloc, cidr string, v6 bool, released, kept []string, held map[string]bool) string {
	if alloc == "" || cidr == "" || (len(released) == 0 && len(kept) == 0) {
		return alloc
	}
	_, subnet, err := net.ParseCIDR(cidr)
	if err != nil {
		return alloc
	}
	bits := bitarray.NewBitArrayFromBase64(alloc)
	changed := false
	index := func(address string) (uint32, bool) {
		ip := addressIp(address)
		if ip == nil || (ip.To4() == nil) != v6 || !subnet.Contains(ip) {
			return 0, false
		}
		position := ipam.GetIndexOfIp(ip, subnet)
		return position, position < bits.Len()
	}
	for _, address := range released {
		position, tracked := index(address)
		if !tracked || held[addressIp(address).String()] || !bits.Get(position) {
			continue
		}
		bits.Reset(position)
		changed = true
	}
	for _, address := range kept {
		position, tracked := index(address)
		if !tracked || bits.Get(position) {
			continue
		}
		bits.Set(position)
		changed = true
	}
	if !changed {
		return alloc
	}
	return bits.Encode()
}

// adjustTenantConfig keeps the VNIs the 4.4 webhook reserved for TenantNetworks which exist in
// the danm.io group only, on the host device entry of their VNI type, as the webhook's own
// confman matches them.
func (holders *liveHolders) adjustTenantConfig(handle *cluster.Handle, tenantConfig *danmtypes.TenantConfig) {
	for index, device := range tenantConfig.HostDevices {
		vnis := holders.nativeVnis[vniKey{Device: device.Name, VniType: device.VniType}]
		if device.Alloc == "" || len(vnis) == 0 {
			continue
		}
		bits := bitarray.NewBitArrayFromBase64(device.Alloc)
		changed := false
		for _, vni := range vnis {
			if vni < 0 || uint32(vni) >= bits.Len() {
				handle.Warnf("VNI %d of a TenantNetwork created in the %s group lies outside the %s allocation of host device %s of TenantConfig %s, and is not carried over",
					vni, NewGroup, device.VniType, device.Name, tenantConfig.Name)
				continue
			}
			if !bits.Get(uint32(vni)) {
				bits.Set(uint32(vni))
				changed = true
			}
		}
		if changed {
			tenantConfig.HostDevices[index].Alloc = bits.Encode()
		}
	}
}
