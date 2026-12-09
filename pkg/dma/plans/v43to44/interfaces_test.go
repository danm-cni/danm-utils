package v43to44

import (
	"encoding/json"
	"strings"
	"testing"

	danmtypes "github.com/danm-cni/danm/crd/apis/danm/v1"
	"github.com/danm-cni/danm/pkg/datastructs"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func reservedIp(namespace, name, networkType, network string, addresses ...string) *danmtypes.ReservedIP {
	rip := &danmtypes.ReservedIP{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec:       danmtypes.ReservedIPSpec{Network: danmtypes.RipNetworkSelector{Name: network, Type: networkType}},
	}
	for _, address := range addresses {
		rip.Spec.Ips = append(rip.Spec.Ips, danmtypes.RipIP{Address: address})
	}
	return rip
}

func TestNewInterfaces(t *testing.T) {
	rips := []*danmtypes.ReservedIP{
		reservedIp("app", "db", "TenantNetwork", "internal", "10.0.0.5", "fd00::5"),
		reservedIp("app", "lb", "ClusterNetwork", "external", "10.1.0.7"),
		reservedIp("other", "db", "TenantNetwork", "internal", "10.0.0.9"),
		reservedIp("app", "twin-a", "TenantNetwork", "shared", "10.2.0.1"),
		reservedIp("app", "twin-b", "TenantNetwork", "shared", "10.2.0.1"),
	}
	testCases := []struct {
		name     string
		old      string
		expected string
		note     string
	}{
		{name: "no ReservedIP involved", old: `[{"tenantNetwork":"internal","ip":"10.0.0.6/24"},{"network":"flannel"}]`,
			expected: `[{"tenantNetwork":"internal","ip":"10.0.0.6/24"},{"network":"flannel"}]`},
		{name: "formatting is kept on a plain copy", old: "[ {\"tenantNetwork\" : \"internal\", \"ip\": \"dynamic\"} ]",
			expected: "[ {\"tenantNetwork\" : \"internal\", \"ip\": \"dynamic\"} ]"},
		{name: "literal address with prefix", old: `[{"tenantNetwork":"internal","ip":"10.0.0.5/24","proutes":{"10.9.0.0/16":"10.0.0.1"}}]`,
			expected: `[{"tenantNetwork":"internal","ip":"db","proutes":{"10.9.0.0/16":"10.0.0.1"}}]`},
		{name: "literal IPv6 address", old: `[{"tenantNetwork":"internal","ip":"none","ip6":"fd00:0::5/64"}]`,
			expected: `[{"tenantNetwork":"internal","ip":"none","ip6":"db"}]`},
		{name: "dynamic request of a Pod holding the address", old: `[{"tenantNetwork":"internal","ip":"dynamic","ip6":"dynamic"}]`,
			expected: `[{"tenantNetwork":"internal","ip":"dynamic","ip6":"dynamic"}]`},
		{name: "ClusterNetwork entry", old: `[{"clusterNetwork":"external","ip":"10.1.0.7"}]`,
			expected: `[{"clusterNetwork":"external","ip":"lb"}]`},
		{name: "network of the wrong kind", old: `[{"tenantNetwork":"external","ip":"10.1.0.7"}]`,
			expected: `[{"tenantNetwork":"external","ip":"10.1.0.7"}]`},
		{name: "DanmNet entry", old: `[{"network":"internal","ip":"10.0.0.5"}]`,
			expected: `[{"network":"internal","ip":"10.0.0.5"}]`},
		{name: "ambiguous match", old: `[{"tenantNetwork":"shared","ip":"10.2.0.1"}]`,
			expected: `[{"tenantNetwork":"shared","ip":"10.2.0.1"}]`, note: "twin-a, twin-b"},
		{name: "not a list", old: `{"network":"internal"}`, expected: `{"network":"internal"}`},
		{name: "not JSON", old: `internal`, expected: `internal`},
		{name: "unknown fields are dropped", old: `[{"zeta":1,"tenantNetwork":"internal","ip":"10.0.0.5","alpha":{"b":2,"a":1}}]`,
			expected: `[{"tenantNetwork":"internal","ip":"db"}]`, note: "interface 1 of a Pod of namespace app: dropped zeta, alpha"},
		{name: "fork keys are dropped from the entry carrying them", old: `[{"network":"flannel"},{"tenantNetwork":"internal","ip":"10.0.0.6/24","mtu":1400,"nodeLocal":false,"vastServer":true}]`,
			expected: `[{"network":"flannel"},{"tenantNetwork":"internal","ip":"10.0.0.6/24"}]`, note: "interface 2 of a Pod of namespace app: dropped mtu, nodeLocal, vastServer"},
		{name: "known keys in any case and untagged fields are kept verbatim", old: `[{"TenantNetwork":"internal","IP":"10.0.0.6/24","Device":"eth9","sequenceid":2,"DefaultIfaceName":"eth0","proutes6":{}}]`,
			expected: `[{"TenantNetwork":"internal","IP":"10.0.0.6/24","Device":"eth9","sequenceid":2,"DefaultIfaceName":"eth0","proutes6":{}}]`},
	}
	for _, testCase := range testCases {
		value, notes := NewInterfaces(testCase.old, "app", rips)
		if value != testCase.expected {
			t.Errorf("%s: got %s, expected %s", testCase.name, value, testCase.expected)
		}
		if testCase.note != "" && (len(notes) != 1 || !strings.Contains(notes[0], testCase.note)) {
			t.Errorf("%s: notes %v do not mention %s", testCase.name, notes, testCase.note)
		}
		if testCase.note == "" && len(notes) != 0 {
			t.Errorf("%s: unexpected notes %v", testCase.name, notes)
		}
	}
}

func TestNewInterfacesDecodeAsTheCniDoes(t *testing.T) {
	old := `[{"tenantNetwork":"internal","ip":"10.0.0.5/24","mtu":1400,"nodeLocal":true,"vastServer":false},{"clusterNetwork":"external","ip":"dynamic","proutes":{"10.9.0.0/16":"10.1.0.1"},"x":"y"}]`
	value, _ := NewInterfaces(old, "app", []*danmtypes.ReservedIP{reservedIp("app", "db", "TenantNetwork", "internal", "10.0.0.5")})
	decoder := json.NewDecoder(strings.NewReader(value))
	decoder.DisallowUnknownFields()
	interfaces := []datastructs.Interface{}
	if err := decoder.Decode(&interfaces); err != nil {
		t.Fatalf("the DANM %s CNI would refuse %s: %v", TargetRelease, value, err)
	}
	if len(interfaces) != 2 || interfaces[0].Ip != "db" || interfaces[1].Proutes["10.9.0.0/16"] != "10.1.0.1" {
		t.Errorf("decoded %+v from %s", interfaces, value)
	}
}

func TestNewInterfacesWithoutReservedIps(t *testing.T) {
	old := `[{"tenantNetwork":"internal","ip":"10.0.0.5/24"}]`
	if value, _ := NewInterfaces(old, "app", nil); value != old {
		t.Fatalf("got %s without any ReservedIP", value)
	}
}
