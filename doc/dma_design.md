# DANM Migration Assistant (`dma`) - Design

## 1. Purpose

`dma` is a command line utility, deployed as a Kubernetes Pod with privileged access to its local
cluster's API server, which orchestrates the in-place migration of a DANM installation from one
major release to another, without interrupting the network service of already running Pods.

A migration is expressed as a **plan**: an ordered, pre-baked list of **steps** between two specific
DANM CNI project release versions. The operator lists the steps of a plan, then executes or rolls
back individual steps one at a time, each behind an explicit typed confirmation. The last phase of
every plan is always cleanup.

The first implemented plan migrates DANM 4.3 to 4.4. At the time of writing 4.4 is unreleased, so
the HEAD of the DANM project's `master` branch is treated as 4.4.

The framework is deliberately generic: adding a future plan means adding one package, with no
changes to the engine.

## 2. Why the tool is needed: the 4.3 to 4.4 delta

Verified by diffing `v4.3.0` against `master` in the DANM repository.

### 2.1 API group rename

The API group was renamed from `danm.k8s.io` to `danm.io` (`crd/apis/danm/register.go`). The
version stays `v1`. Because the group is part of a CRD's resource name, every CRD is a different
object after the rename:

| 4.3 | 4.4 |
| --- | --- |
| `danmnets.danm.k8s.io` | `danmnets.danm.io` |
| `danmeps.danm.k8s.io` | `danmeps.danm.io` |
| `tenantnetworks.danm.k8s.io` | `tenantnetworks.danm.io` |
| `clusternetworks.danm.k8s.io` | `clusternetworks.danm.io` |
| `tenantconfigs.danm.k8s.io` | `tenantconfigs.danm.io` |
| - | `reservedips.danm.io` (new) |

There is no Kubernetes-native conversion path between two different API groups. Objects must be
read from the old group and written to the new one.

### 2.2 CRD manifest modernisation

4.3 CRDs are `apiextensions.k8s.io/v1beta1` with a single `version:` field and a non-structural
`validation:` schema. 4.4 CRDs are `apiextensions.k8s.io/v1` with a `versions:` list and
structural schemas.

**This is a data-loss trap.** `v1beta1` CRDs without a structural schema do not prune unknown
fields, so a 4.3 cluster may be storing fields that the 4.4 schema does not know about. On create
against the new CRD those fields are silently dropped. Preflight must dry-run every source object
against the target schema and fail on any field that would be pruned, unless the operator accepts the
loss explicitly with `--accept-pruned-fields` (section 5.9).

### 2.3 Type changes

- New kind `ReservedIP` plus `ReservedIPList`, registered in `crd/apis/danm/v1/register.go`.
- New `DanmNet.Status` with `ReservedIPs []NetRipStatus`.
- New field `DanmNetSpec.Options.Mtu`.
- New field `DanmNetSpec.Options.CniConfig` (`cniConfig`, tagged `omitzero`), a `CniConfigRef` with
  `name` and `namespace` members. When set on a static delegate network, the CNI config is read from
  the `spec.config` of the referenced `NetworkAttachmentDefinition` instead of the
  `<NetworkID>.conf` file of the node's CNI config directory; `NetworkID` keeps naming the host
  interfaces. The NAD must hold a single plugin config, not a conflist. `namespace` defaults to the
  network's own namespace for a `DanmNet`, is always overwritten with the network's own namespace for
  a `TenantNetwork`, and is mandatory for a `ClusterNetwork` (the ClusterNetwork CRD requires it). 4.3
  has no counterpart, so a copied network carries none.
- `DanmNetSpec.Options` and `DanmNetOption.Pool` lost their `omitempty` tag.
- `IpPool.Start`, `.End`, `.LastIp` had their JSON tag fixed from the misspelled `omitEmpty`
  (which never actually omitted anything) to `omitempty`.
- `DanmEpIface` gained `Mtu int`.
- `DanmEpSpec` gained `RipRefs RipReferences` (`reservedIpRefs`, with `v4` and `v6` string
  members), recording the ReservedIP objects an interface's addresses were taken from. A 4.3
  `DanmEp` has no counterpart, so a copied `DanmEp` carries it empty.
- `DanmEp` labels are no longer a plain copy of the Pod's labels. They are computed by
  `datastructs.EpLabels`: the Pod's labels, minus any `danm.io/reserved-ip-v4` and
  `danm.io/reserved-ip-v6` keys the Pod carries itself, plus those two keys set from
  `Spec.RipRefs` when non-empty. CNI ADD writes them, and `svcwatcher` re-applies them whenever the
  Pod's labels change. 4.4 lists `DanmEp`s with a label selector on these keys to decide whether a
  shared ReservedIP address is still in use when freeing it (`pkg/danmep/danmep.go`,
  `isAddressShared`). This replaced an earlier design based on CRD `selectableFields`, which would
  have raised 4.4's minimum Kubernetes version to 1.30; 4.4 has no Kubernetes version requirement
  beyond the `v1` APIs that 4.3 already needs.
- The ReservedIP webhook rejects a ReservedIP whose name, or whose `spec.network.name`, is not a
  valid label value (at most 63 characters, alphanumerics, `-`, `_` and `.`).
- The ReservedIP CRD caps `spec.network.name` at `maxLength: 63`.
- ReservedIP objects are labelled `danm.io/network-name` and `danm.io/network-type` by the webhook,
  so the objects of one network can be selected, and deleted, with a single call.

### 2.4 TenantConfig VNI bitmask

4.3 sized every `HostDevices[i].Alloc` bitmask at `MaxAllowedVni + 1` = 5001 bits regardless of
`vniType`, and its admission refused any `vniRange` above 5000 for both VLAN and VxLAN
(`pkg/admit/confadmit.go:110` and `pkg/admit/validators.go:233` at `v4.3.0`). The bitmask is stored
as `(len+7)/8` bytes, 626 bytes, and `NewBitArrayFromBase64` derives the length from the byte
count, so a 4.3 mask decodes as 5008 bits. Bit 0 is always set by `NewBitArray` as a sentinel.

4.4 sizes the bitmask per type (`getMaxAllowedVni` in `pkg/admit/utils.go`):

| `vniType` | 4.3 limit | 4.4 limit | 4.4 bitmask |
| --- | --- | --- | --- |
| `vxlan` | 5000 | 100000 (`MaxAllowedVniVxlan`) | 100001 bits |
| `vlan` | 5000 | 4094 (`MaxAllowedVniVlan`) | 4095 bits |

The TenantConfig webhook has no fast path for automated updates: every UPDATE re-validates the
`vniRange` of every `HostDevices` entry against its type's limit. That includes the updates
`confman` makes from inside the network webhook when a TenantNetwork reserves or frees a VNI
(`pkg/confman/confman.go:147`). A single VLAN entry carried over from 4.3 with a `vniRange` above
4094 therefore makes every subsequent UPDATE of the TenantConfig fail, which in turn fails every
VLAN or VxLAN TenantNetwork CREATE and DELETE that touches it.

### 2.5 Webhook changes

- `admissionregistration.k8s.io/v1beta1` becomes `v1`. `admissionReviewVersions` stays
  `["v1beta1"]`.
- The `MutatingWebhookConfiguration` carries four hooks, all scoped to `danm.io`:

  | Hook | Path | Operations | Resources | `sideEffects` |
  | --- | --- | --- | --- | --- |
  | `danm-netvalidation.danm.io` | `/netvalidation` | CREATE, UPDATE | danmnets, clusternetworks, tenantnetworks | `NoneOnDryRun` |
  | `danm-configvalidation.danm.io` | `/confvalidation` | CREATE, UPDATE | tenantconfigs | `None` |
  | `danm-netdeletion.danm.io` | `/netdeletion` | DELETE | danmnets, clusternetworks, tenantnetworks | `NoneOnDryRun` |
  | `reservedipvalidation.danm.io` | `/reservedip` | CREATE, UPDATE, DELETE | reservedips | `NoneOnDryRun` |

- `UPDATE` operations are re-enabled. 4.3 deployments usually run without the UPDATE hook.
- Network UPDATEs that only touch IPAM state are fast-tracked without validation or mutation
  (`isItAnAutomatedUpdate`, `pkg/admit/netadmit.go:246`): `Alloc` or `Alloc6` must have changed, and
  the `Spec` must be otherwise identical once `Alloc`, `Alloc6`, `Pool.LastIp`, `Pool6.LastIp`,
  `Pool6.Cidr`, `Pool6.Start` and `Pool6.End` are blanked. Only `Spec` is compared, and writes to the
  `/status` subresource never reach the webhook.
- A new validator, `validateMtuChange` (`pkg/admit/netvalidators.go:239`), refuses to lower the MTU
  of a network that has Pods connected to it.
- On DELETE of a TenantNetwork, the netdeletion hook frees its VNI in the TenantConfig, and on DELETE
  of any network it deletes the ReservedIPs labelled with that network.
- A new validator, `validateCniConfig` (`pkg/admit/netvalidators.go`), accepts `Options.cniConfig`
  only on static delegates, requires the referenced NAD to exist, and refuses to add, change or remove
  it while Pods are connected to the network. It runs after the automated-update fast path, which is
  unchanged.
- The network hooks now write to NADs, which is why `danm-netvalidation.danm.io` became
  `NoneOnDryRun`. Outside dry runs, a network CREATE or UPDATE referencing a NAD through `cniConfig`
  annotates that NAD with `danm.io/cni-config-only: "true"`; an UPDATE dropping or changing the
  reference, and a DELETE, remove the annotation from the previously referenced NAD unless another
  `DanmNet`, `TenantNetwork` or `ClusterNetwork` still references it (`pkg/admit/nadref.go`). The
  hooks only touch NADs for networks which carry a `cniConfig`.
- The webhook's ClusterRole gains `tenantnetworks`, `tenantnetworks/status`, `clusternetworks`,
  `clusternetworks/status`, `reservedips` and `danmnets`, since the NAD reference check lists all
  three network kinds in either mode, and `k8s.cni.cncf.io` `network-attachment-definitions` with
  `get` and `update`.

### 2.6 Pod and Service annotation keys

This is the change most likely to break a production cluster, and it is not visible in the CRDs
at all.

The Pod annotation carrying DANM interface definitions is built from the group name:
`danmIfDefinitionSyntax = datastructs.DanmApiPath + "/interfaces"` (`pkg/metacni/metacni.go:38`). It therefore
changes from `danm.k8s.io/interfaces` to `danm.io/interfaces`. The lookup is a
`strings.Contains(key, danmIfDefinitionSyntax)` scan over the Pod's annotations, and
`"danm.k8s.io/interfaces"` does **not** contain `"danm.io/interfaces"`. After cutover, every
existing workload template silently loses its DANM networks and falls back to the default network.

Service annotations consumed by `svcwatcher` change the same way
(`pkg/svccontrol/utils.go:15-19`): `danm.k8s.io/{selector,network,tenantNetwork,clusterNetwork}`
become `danm.io/*`.

### 2.7 CNI node-local state

`integration/cni_config/00-danm.conf` is **byte-identical** between `v4.3.0` and `master`. There is
nothing to migrate in the CNI configuration directory, and `dma` must not touch it.

The per-network static delegate config files in that directory need no migration either. 4.4 still
reads `<NetworkID>.conf` from it for every static delegate network without `Options.cniConfig`
(section 2.3). A network the operator tags is moved onto a NAD holding its config (section 4.5);
`dma` reads its file for that, and never writes the directory.

The only CNI-side change is `integration/cni_config/danm_rbac.yaml`: the `caas:danm` ClusterRole
moves to the new group and gains `reservedips`, `tenantnetworks/status`, `clusternetworks/status`,
`reservedips/status`, and `get` on `k8s.cni.cncf.io` `network-attachment-definitions`, with which
the CNI binary reads the config of a network referencing a NAD. This is a cluster object, not a node
file.

### 2.8 Go import path

`github.com/nokia/danm` became `github.com/danm-cni/danm`. Relevant only to how `dma` itself is
built, not to the migration.

### 2.9 Component runtime changes

- **svcwatcher** now runs leader election on a `coordination.k8s.io` Lease, and its RBAC gains
  `leases` get, create and update. Only the leader writes Endpoints, and it re-syncs all of them
  periodically (`reconcileAllEndpoints`). 4.3 has no leader election, so every replica writes. The
  4.4 binary only defines `--kubeconfig` and `--version` through the standard `flag` package, so the
  `--logtostderr` argument of the 4.3 DaemonSet makes it exit with
  `flag provided but not defined: -logtostderr`.
- **netwatcher** templates gain `priorityClassName: system-node-critical` and
  `terminationGracePeriodSeconds: 15`. `dma` writes both onto an existing `netwatcher` as well, with
  the broad `NoSchedule` and `NoExecute` tolerations a node agent needs. Discovery now polls `ServerResourcesForGroupVersion` for up
  to one minute at start-up, and refuses to start when only one of `TenantNetwork` and
  `ClusterNetwork` is served. 4.4 netwatcher records the parent device of NADs it patched in the
  `danm.io/parent-device` and `danm.io/patched-master` annotations. NADs patched by 4.3 carry
  neither, and are resolved by the host link lookup fallback in `resolveNadParentDevice`, so there
  is nothing to migrate. 4.4 netwatcher also ignores every NAD annotated
  `danm.io/cni-config-only` (section 2.5) and removes the host interfaces it created for it, since
  such a NAD only holds the config of a DANM network. 4.3 netwatcher does not know the annotation,
  and no NAD carries it before the 4.4 webhook of step 10 is live.
- **cleaner** from this repository uses the `danm.io` client, `danmep.DeleteDanmep` and
  `ipam.GarbageCollectIps` since commits `223d8b4` and `033a48d`, so it only works against 4.4. It
  also runs leader election on a Lease, and relies on the `DanmEp` ReservedIP labels of section 2.3
  to free shared ReservedIP addresses.

## 3. Lightweight versus production mode

DANM installs one of two mutually exclusive network management API sets:

- **lightweight**: `DanmEp`, `DanmNet`
- **production**: `DanmEp`, `TenantNetwork`, `ClusterNetwork`, `TenantConfig`, and in 4.4 also
  `ReservedIP`

`DanmEp` is present in both. `netwatcher` discovers which APIs exist only during start-up
(`pkg/netcontrol/netcontrol.go`, `discoverResources`), and never repeats discovery later in its
life cycle. DANM commit `9e059d8` ("Treat presence of production APIs as atomic") exists because a
partially discovered production API set left `netwatcher` silently serving only half the networks.
In 4.4 the same condition makes `netwatcher` refuse to start, so a partial set now crash-loops it
instead.

`dma` honours this invariant:

- Preflight detects the mode from the CRDs actually present in the source cluster, and treats the
  simultaneous presence of `DanmNet` and `TenantNetwork`/`ClusterNetwork` as a fatal, non-migratable
  condition.
- The detected mode is recorded in state and every later step reads it from there, so the mode
  cannot drift mid-plan.
- Production CRD installation is atomic: all five are applied and every one must reach
  `Established` before the step reports success; any failure rolls the whole set back rather than
  leaving a partial API set discoverable.
- A `--mode` flag exists only to override detection. Overriding to a mode that contradicts the
  detected source objects additionally requires `--force`.

## 4. Network tagging

The operator steers how individual networks are migrated with annotations on the old-group network
objects: the MTU tag (sections 4.1 to 4.4) and the CNI config tag (sections 4.5 to 4.8). Step 6
reads both and strips them from the copy.

### 4.1 The problem

4.3 resolved interface MTU differently per network type:

- **IPVLAN (DANM native)** took the MTU directly from the parent device:
  `MTU: iface.Attrs().MTU` (`pkg/danmep/ep.go:66` at `v4.3.0`).
- **MACVLAN (delegated via cnidel)** hardcoded `macvlanConfig.MTU = 1500`
  (`pkg/cnidel/cniconfs.go:64` at `v4.3.0`).
- **Other delegated CNIs** were never given an MTU at all.

4.4 resolves MTU centrally through `pkg/mtu`: `GetMtuForNet` returns `Spec.Options.Mtu`, or
`DefaultMtu` (1500) when it is unset. The delegate's raw config is only patched with `mtu` when
`Options.Mtu > 0` (`pkg/cnidel/cniconfs.go:37`).

Consequences for a migrated network with `Mtu` left unset:

| Network type | 4.3 effective MTU | 4.4 unset | Risk |
| --- | --- | --- | --- |
| IPVLAN | parent device MTU | 1500 | **Silent drop on any jumbo-frame fabric** |
| MACVLAN | 1500 | 1500 | none |
| Other delegates | delegate default | delegate default | none |

### 4.2 Why `dma` cannot auto-detect the value

`DanmEpIface.Mtu` is new in 4.4, so 4.3 `DanmEp` objects carry no record of the MTU actually in
use. A Pod-resident tool also cannot read per-node device MTUs. The operator, who knows the fabric,
is the only sound source of truth. `dma` identifies the at-risk set; it does not guess.

### 4.3 Tagging mechanism

The operator tags the **old-group** network object with the annotation:

```
dma.danm.io/mtu: "9000"
```

The annotation lives on the object being migrated because it survives Pod restarts, is reviewable
with plain `kubectl get danmnet -o yaml`, is RBAC-scoped exactly like the network it describes, and
is read by the copy step with no second lookup. The key cannot collide with DANM's own parsing:
`metacni`'s `strings.Contains(key, "danm.io/interfaces")` does not match it, and `svccontrol`
compares annotation keys exactly.

Subcommands:

```
dma mtu list                             inventory and risk table
dma mtu set   <kind>/<ns>/<name> 9000    write the annotation
dma mtu clear <kind>/<ns>/<name>         remove it
```

`dma mtu list` prints kind, namespace, name, `NetworkType`, `host_device`/`device_pool`, `vxlan`,
the 4.3 effective-MTU class, the current tag, the resulting 4.4 `Mtu`, and a risk verdict. These
are ordinary annotation edits, so they are reversible and need no typed token, but each prints a
before and after.

### 4.4 Where it takes effect

Step 6 reads the tag, validates it and sets `Spec.Options.Mtu` on the new-group object. A valid tag
is an integer from 1280 to 9000, the bounds the 4.4 CRD schema puts on `mtu`, less the
`VxlanOverhead` or `VxlanOverheadV6` of a VxLAN network (`pkg/mtu/mtu.go`), since the device
carrying it has to fit the payload and the outer headers within the same ceiling. The bounds are
the schema's, so a tag `dma` accepts is one the API server accepts, and an out-of-range tag is
rejected by preflight instead of by the API server in the middle of step 6. An absent tag leaves `Mtu` unset, which resolves to
1500. An unparseable or out-of-range tag fails the step loudly rather than creating a quietly broken
network. The `dma.danm.io/mtu` annotation itself is stripped from the copy, since the value now
lives in the spec and a stale duplicate invites drift.

Preflight **fails** when an IPVLAN network carries no tag, overridable with `--accept-default-mtu`
to explicitly choose 1500 everywhere. A warning would be scrolled past and rediscovered later as a
fabric-wide MTU regression. The failure is cheap to clear with `dma mtu set`.

Tagging must happen before step 6 runs. 4.4's `validateMtuChange`
(`pkg/admit/netvalidators.go:239`) refuses to lower the MTU of a network that has Pods connected, so a
wrong value baked in at step 6 cannot simply be corrected downward afterwards; it needs a rollback
of step 6, a re-tag, and a re-run.

### 4.5 CNI config: the problem

A static delegate network, one whose `NetworkType` is none of `ipvlan`, `macvlan`, `sriov` or empty,
is configured in 4.3 by the file `<NetworkID>.conf` in the CNI config directory of every node, the
`cniDir` of `00-danm.conf`, `/etc/cni/net.d` by default. 4.4 can read it from a NAD instead, through
`Options.cniConfig` (section 2.3), which frees `NetworkID` from naming a file.

Converting a network after the migration is impractical: the 4.4 webhook refuses to add `cniConfig`
to a network with Pods connected, so a live network would have to be drained first. The copies of
step 6 are written while no webhook covers `danm.io`, which makes the migration the one window in
which the reference can be added to a network in use without disturbing its Pods. `dma` does so for
the networks the operator tags.

### 4.6 CNI config: tagging mechanism

The operator tags the **old-group** network object with the name of the NAD to create:

```
dma.danm.io/cni-config: "<name>"
dma.danm.io/cni-config: "<namespace>/<name>"
```

- The name must be a valid object name, the namespace a valid namespace name.
- `DanmNet`: the namespace defaults to the network's own.
- `TenantNetwork`: the namespace must be omitted or be the network's own. 4.4 would substitute it
  silently; `dma` fails instead, so a tag naming another tenant's namespace is never quietly
  reinterpreted.
- `ClusterNetwork`: the namespace is mandatory.
- Only static delegate networks may be tagged.
- Several networks may name the same NAD. Their configs must then be identical, which in practice
  means they share a `NetworkID`.

Subcommands, mirroring the MTU ones:

```
dma cniconf list                                       inventory and verdicts
dma cniconf set   <kind>/<ns>/<name> [<namespace>/]<name>   write the annotation
dma cniconf clear <kind>/<ns>/<name>                   remove it
```

`dma cniconf list` prints every static delegate network with its kind, namespace, name,
`NetworkType`, `NetworkID`, the file it is configured from, the current tag, the resolved NAD
reference, and a verdict on the tag, which includes the file checks of section 4.7 run against the
`dma` Pod's mount. `set`
validates the tag against the rules above before writing it. Like the MTU edits, these are
reversible annotation edits, need no typed token, and print a before and after.

### 4.7 CNI config: reading the node files

The config exists only as a file on the nodes. The `dma` Pod mounts the CNI config directory of its
own node read-only at `/host/cni/net.d` (section 8), and reads `<NetworkID>.conf` of each tagged
network from there and nothing else; `00-danm.conf` and the kubeconfig it names are never read.

`dma` assumes uniform hosts: the static delegate configs are the same on every node, so the file on
the node `dma` runs on, a control plane node, is the config of the network cluster-wide. It does not
verify this on the other nodes. A network whose config legitimately differs per node must not be
tagged, since one NAD cannot hold per-node configs.

The host directory is the DANM default `/etc/cni/net.d`. An installation whose `cniDir` differs
changes the `hostPath` of the volume in the `dma` manifest; the mount point inside the container is
fixed.

A tagged network fails when:

- its file is missing, or the mount itself is
- the file is not a JSON object, or is a conflist with `plugins`, which 4.4 refuses from a NAD
- another network naming the same NAD has a file with different content

### 4.8 CNI config: where it takes effect

- **Step 1** validates every tag: the rules of section 4.6, the target namespace existing, and no
  conflicting NAD (below). It reads the files of the tagged networks and applies the checks of
  section 4.7. Findings fail the step; there is no override, the remedy is fixing or clearing the
  tag. When the cluster does not serve the NAD API (`k8s.cni.cncf.io/v1`
  `network-attachment-definitions`), it reports that step 2 installs it, and records that in its
  report.
- **Step 2** installs the NAD CRD when any network is tagged and the NAD API is not served, see
  step 2.
- **Step 6** sets `Spec.Options.CniConfig` of the copy to the resolved reference and strips the
  annotation. The NAD does not exist yet, which is harmless: no webhook covers `danm.io`, and nothing
  reads the reference until the 4.4 CNI. The 4.3 CNI keeps reading the file.
- **Step 12** reads the files again, applies the same checks, and creates the NADs before the canary,
  failing before anything is written on any finding. `spec.config` is the file's content byte for
  byte, and `dma` sets `danm.io/cni-config-only: "true"` on the NAD itself, as the 4.4 webhook would
  have when the network was created with the reference. 4.4 applies the same patches to the config
  whichever its source (`getStaticCniConfig`: name, master, IPAM, MTU), so the delegate receives
  exactly what it received from the file.

The NADs are created no earlier than step 12 because of 4.3 netwatcher. If it discovered the NAD API
at start-up, it handles every NAD as a network: it creates VLAN and VxLAN host interfaces from the
`master`, `vlan` and `vxlan` fields of the config and rewrites `master` in it, and it does not know
the `danm.io/cni-config-only` annotation. Step 11 replaces it with 4.4 netwatcher, which ignores
annotated NADs. They are created no later than step 12 either, since its canary is the first 4.4 CNI
ADD.

An existing NAD of the tagged name is reused only when it carries `danm.io/cni-config-only` and the
same config, which is what an earlier run of step 12 leaves. Any other NAD of that name fails steps 1
and 12: an unannotated NAD is a network netwatcher or Multus manages, and annotating it would make
4.4 netwatcher remove its host interfaces.

The node files are left in place. 4.4 no longer reads them for tagged networks, the rollback of step
12 relies on them, and removing them after the plan is the operator's call; step 14 lists them.

Tagging must happen before step 6 runs. A tag added later is not applied: step 13 reports it as
non-IPAM drift, and 4.4 refuses to add `cniConfig` to a network with Pods connected. Changing a tag
after step 6 needs a rollback of step 6, a re-tag, and a re-run, as for the MTU.

## 5. Architecture

### 5.1 Repository layout

```
cmd/dma/dma.go                thin main over pkg/dma/cli
pkg/dma/cli/                  cobra command tree, importable by binaries adding plans of their own
pkg/dma/engine/               Plan and Step interfaces, registry, runner, confirmation
pkg/dma/state/                ConfigMap-backed state store
pkg/dma/cluster/              shared clients and resolvers
pkg/dma/plans/v43to44/        the first plan, one file per step
integration/manifests/dma/    Pod, ServiceAccount, ClusterRole, ClusterRoleBinding
scm/build/Dockerfile          new `dma` target, carries /payload/4.4/{danm,fakeipam}
build_dma.sh
```

`pkg/dma/cli` runs every plan linked into the binary. A binary carrying plans of its own, such as
a vendor fork's companion plan, is a main package importing its plan packages and calling
`cli.Main`. Built as `/usr/local/bin/dma` on top of the `dma` image, it replaces the
upstream binary, which the shim, CNI copier and canary start from the assistant's own image. Such
a plan sets `PlanMeta.ConfigName`, since a workload configured in `dma-config` for a component the
upstream plan does not declare fails the upstream plan; `--config-configmap` overrides it.


This mirrors the existing `cmd/<name>` plus `pkg/<name>` convention used by `cleaner` and
`policer`.

### 5.2 Core interfaces

```go
type Phase int

const (
    PhasePreflight Phase = iota
    PhaseDeploy
    PhaseConvert
    PhaseCutover
    PhaseCleanup
)

type StepState int // StateNotStarted, StatePartial, StateDone

type StepMeta struct {
    ID          int
    Name        string
    Description string
    Phase       Phase
    Reversible  bool
}

type Step interface {
    Meta() StepMeta
    Detect(context.Context, *cluster.Handle) (StepState, error)
    Execute(context.Context, *cluster.Handle) error
    Rollback(context.Context, *cluster.Handle) error
}

type PlanMeta struct {
    ID            string   // "4.3-to-4.4"
    From, To      string
    Description   string
    Components    []string // image-bearing workloads this plan rolls
    BinaryPayload string   // "4.4" -> /payload/4.4/{danm,fakeipam}
    ConfigName    string   // configuration ConfigMap, empty means dma-config
}

type Plan interface {
    Meta() PlanMeta
    Steps() []Step
}
```

Two optional interfaces let a plan talk to the operator without failing anything:

```go
// Warner is implemented by a step that must warn before its confirmation.
type Warner interface {
    Warnings(context.Context, *cluster.Handle) ([]string, error)
}

// Advisor is implemented by a plan that has standing warnings for `dma plan` and `dma status`.
type Advisor interface {
    Advisories(rows []StepRow) []string
}
```

The runner prints a step's `Warnings` above its confirmation prompt, and on a dry run. A plan's
`Advisories` receive the detected and recorded state of every step and decide for themselves which
warnings currently apply; the 4.3-to-4.4 plan uses this for the warning of step 6.

Plans self-register into a registry in their `init()`. Registry validation runs at process start
and rejects a plan whose steps are not ordered by phase, whose step IDs are not contiguous from 1,
or whose final phase is not `PhaseCleanup`.

`cluster.Handle` carries the Kubernetes clientset, the apiextensions clientset, a dynamic client,
old-group and new-group DANM clients, the state store, the resolved image configuration, the
resolved binary payload, the detected mode, and the logger.

### 5.3 State

State lives in the `kube-system/dma-state` ConfigMap, one key per plan ID. The value is a JSON
document holding the detected mode, the resolved image references, the resolved workload references
of section 5.8, whether pruned fields were accepted (section 5.9), and one record per step: state,
`startedAt`, `finishedAt`, the identity that ran it, any error text, the warnings it raised, and the
workload snapshots it took. A `lastExecutedStep` pointer enforces LIFO rollback.

Steps reach their own record through the `cluster.Handle`, which the runner points at the plan and
step being run: `SaveSnapshot` and `LoadSnapshot` for the workloads a step patches in place, and
`Warnf` for findings which must reach the operator without failing the step. Warnings are printed
as they are raised and stored with the step, capped so that a step reporting a large inventory
cannot overflow the ConfigMap, and `dma status` shows them until the step runs again. Snapshots are
kept across a failed execution, so that a retry never replaces the original with a half-patched
form, and are dropped once the step is rolled back.

`Detect` exists in addition to stored state because stored state records intent while the detector
records reality. The detector wins on conflict, so a step interrupted halfway can never read as
done.

### 5.4 Backups

Per-object backups are deliberately **not** taken. The convert steps copy rather than move: the
old-group objects remain untouched and authoritative until step 14, so they are their own backup.

Workload specs that are patched in place (the `webhook`, `netwatcher`, `svcwatcher` and `cleaner`
workloads of section 5.8, the webhook configurations) **are** snapshotted into the state ConfigMap before
patching, because those are genuine in-place mutations. They are small and bounded.

Node-local CNI binaries are backed up on the node itself, next to the original, by the copier
(see step 12).

### 5.5 Confirmation

Every `execute` and `rollback` requires the operator to type an exact token:

- normal steps: the step name
- irreversible steps (cleanup): the plan ID

A typed token rather than `y/N` because muscle memory defeats `y/N` precisely where it matters most.
Input that is not a TTY and does not supply the token is a hard error, so a scripted run can never
half-execute.

### 5.6 Image configuration

```go
type ComponentImage struct {
    Image      string            // full URL, including digest pins
    PullPolicy corev1.PullPolicy
}

type ImageConfig struct {
    RegistryPrefix string                    // "my-reg.example.com/ns/", trailing slash
    Tag            string                    // default "latest"
    PullSecret     string                    // name of an existing Secret
    PullPolicy     corev1.PullPolicy         // default IfNotPresent
    Overrides      map[string]ComponentImage // component name -> full URL
}
```

Resolution per component: `Overrides[name].Image` when set, otherwise
`RegistryPrefix + defaultName + ":" + Tag`. A full URL override always wins, which allows
digest-pinned references.

Precedence: CLI flag, then the `kube-system/dma-config` ConfigMap, then plan defaults. The
ConfigMap carries the bulk because that is what a Pod-deployed tool can realistically be fed, and
it mirrors the existing `danm-installer-config` pattern. Flags exist for one-off overrides without
editing cluster state.

The components for the 4.3-to-4.4 plan are `webhook`, `netwatcher`, `svcwatcher` and `cleaner`.
`cleaner` is built from this repository; the others come from the DANM project. The
`danm-cni-plugins` image is not used; see step 12.

The engine resolves every declared component during preflight, before anything is modified, and
fails there on an unresolvable reference or a named pull secret that does not exist. Resolved
references are written into the state record at execute time, so `dma status` and `dma rollback`
report exactly what was applied rather than what the config says now.

### 5.7 Binary payload

The `dma` image builds `danm` and `fakeipam` from the `github.com/danm-cni/danm` version pinned in
`danm-utils`' `go.mod`, placing them under `/payload/<version>/`. A plan names the payload it needs
via `PlanMeta.BinaryPayload`. Future plans add their own payload directory to the image.

Preflight verifies that the declared payload directory exists and its contents are executable, and
compares each node's `status.nodeInfo.architecture` against the payload architecture, failing on
mismatch rather than letting it surface as a crash-looping copier. Mixed-architecture clusters need
a multi-architecture `dma` image or a per-architecture `--binary-image`.

`--binary-image` overrides the copier to use an externally built image instead of the `dma` image.

### 5.8 Workload configuration

DANM components are not deployed uniformly: their namespace, name and controller kind differ between
installations. Every workload a plan inspects or patches is therefore addressed by a reference the
operator can tailor, never by a hardcoded name.

```go
type WorkloadKind string // "DaemonSet" or "Deployment"

type WorkloadRef struct {
    Kind      WorkloadKind
    Namespace string
    Name      string
}

type WorkloadConfig struct {
    Overrides map[string]WorkloadRef // component name -> reference
}

type ComponentWorkload struct {
    Component string
    Default   WorkloadRef
    Required  bool
}
```

A plan declares its components in `PlanMeta.Workloads []ComponentWorkload`. The runner resolves them
together with the images before any step runs, so a malformed reference or an undeclared component
fails every command, including `dma plan`.

A reference is written `<Kind>/<namespace>/<name>`, for example `DaemonSet/danm/netwatcher`. Only
`DaemonSet` and `Deployment` are accepted, for every component; anything else is a configuration
error reported before any step runs.

Resolution per component: `Overrides[name]` when set, otherwise the plan's default reference for the
component. Precedence mirrors images (section 5.6): the repeatable
`--workload <component>=<Kind>/<namespace>/<name>` flag, then a `workload_<component>` key in the
`dma-config` ConfigMap, then the plan default. Naming a component the plan does not declare is an
error, so a typo cannot silently fall back to the default.

```
# dma-config
workload_netwatcher: DaemonSet/danm/netwatcher
workload_webhook: Deployment/danm/danm-webhook
```

Whether a component is required stays fixed by the plan and cannot be configured. A required
component whose resolved workload does not exist fails preflight; an optional one is reported and
skipped by every later step, unless its reference was configured rather than defaulted, which step 11
reads as a request to deploy it. There is no way to declare a required component absent.

Step 1 records for every component whether its reference came from the configuration or from the plan
default, since that is what tells a later step an absent optional component was asked for.

The plan defaults for the 4.3-to-4.4 plan are the names of the DANM and danm-utils manifests:

| Component | Default reference | Required |
| --- | --- | --- |
| `webhook` | `Deployment/kube-system/danm-webhook-deployment` | yes |
| `netwatcher` | `DaemonSet/kube-system/netwatcher` | yes |
| `svcwatcher` | `DaemonSet/kube-system/svcwatcher` | no |
| `cleaner` | `DaemonSet/kube-system/danm-cleaner` | no |

Step 1 resolves every component, checks the health of each workload found, and records the resolved
references in the plan's state record together with whether each workload exists. Every later step
and every rollback reads the references from state, never from the configuration, so editing
`dma-config` or passing a different flag mid-plan cannot redirect a patch or a restore to a different
object. Changing a reference means rolling back to step 1 and running it again. `dma plan` and
`dma status` print the recorded references once step 1 is done, and the resolved ones before.

Per-kind behaviour of the steps that patch workloads is spelled out where it differs: the health
check of step 1, the all-at-once roll of `svcwatcher` in step 11.

### 5.9 Accepting pruned fields

The prune check of step 1 (section 2.2) is fatal by default: a field the 4.4 schema does not know
is silently dropped when the object is created in the new group, and `dma` cannot tell whether
some other tool relies on it. The usual remedy is to remove the field from the old-group object and
run step 1 again.

When the operator knows the fields are dead, `--accept-pruned-fields` lets the migration drop them
instead:

- Step 1 raises every finding as a warning rather than a failure. The warnings name each object and
  the paths of its pruned fields, capped like any other warning, and every one is printed.
- Step 1 records the acceptance in the plan's state record, next to the mode, together with the
  number of objects affected. Later steps read the acceptance from state, never from the flag, so it
  cannot change mid-plan. Changing the decision means rolling back to step 1 and running it again
  with or without the flag.
- The acceptance covers every kind the plan copies, `DanmEp`s included, and every object, including
  objects created or changed in the old group after step 1. It is all or nothing; there is no
  per-object or per-field acceptance.
- `--force` does not imply it, and it does not relax any other check.

Steps 6, 7 and 13 run the same prune check on every object they write, since old-group objects can
change after step 1:

- Without a recorded acceptance, an object whose copy would lose fields fails the step without its
  copy being written. The step is resumable once the field is removed from the source.
- With a recorded acceptance, the fields are pruned from the copy by `dma` itself and reported as
  warnings, so that what is written is exactly what the API server stores.

Pruning is part of the step 6 transformation, so the match check of steps 6 and 7 and the drift
detection of step 13 compare pruned forms, and a dropped field never reads as a mismatch or as
drift.

The old-group objects keep the dropped fields until step 14 deletes them, so they remain the backup
until then. While an acceptance is recorded, the confirmation prompt of step 14 repeats that the
fields of the affected objects are lost for good once it runs.

## 6. CLI

```
dma plans                                    list registered plans
dma plan --from 4.3 --to 4.4                 print the step table for a plan
dma status                                   state of the in-progress plan
dma execute  --plan 4.3-to-4.4 --step 6
dma execute  --plan 4.3-to-4.4 --step 1 --workload netwatcher=DaemonSet/danm/netwatcher
dma rollback --plan 4.3-to-4.4 --step 6
dma mtu list
dma mtu set   <kind>/<ns>/<name> <value>
dma mtu clear <kind>/<ns>/<name>
dma cniconf list
dma cniconf set   <kind>/<ns>/<name> [<namespace>/]<name>
dma cniconf clear <kind>/<ns>/<name>
dma shim status
dma shim remove
```

Built with `spf13/cobra`. `spf13/pflag` is already an indirect dependency of the repository.

`dma plan` resolves against the live cluster, so its output shows the detected mode, which
mode-dependent steps will actually run, the resolved image URL for each image-bearing step, and the
current `Detect` state of every step. The operator reviews the list that will really execute.

While step 6 is `Done` and step 14 is not, `dma plan` and `dma status` repeat the warning of step 6
that changes to the old API group are no longer carried over.

`dma rollback` is strict LIFO: only the most recently executed step may be rolled back, and only if
it is reversible. Unwinding further means repeating the command. `--force` does not relax this.

`--accept-default-mtu` and `--accept-pruned-fields` each turn one fatal finding of step 1 into a
warning; see sections 4.4 and 5.9. Neither is relaxed by `--force`.

`--force` relaxes only the predecessor check of `dma execute`, and never for an irreversible step:
cleanup always requires every earlier step to be `Done`.

`--cni-subject` names the identity the CNI binary authenticates as, for step 3.

`dma shim status` and `dma shim remove` manage the annotation shim after the plan is complete; see
step 4.

## 7. Plan: 4.3 to 4.4

| # | Phase | Step | Reversible |
| --- | --- | --- | --- |
| 1 | Preflight | `verify-source-cluster` | n/a |
| 2 | Deploy | `install-new-crds` | yes |
| 3 | Deploy | `install-new-rbac` | yes |
| 4 | Deploy | `install-annotation-shim` | yes |
| 5 | Convert | `annotate-existing-pods` | yes |
| 6 | Convert | `copy-network-objects` | yes |
| 7 | Convert | `copy-danmeps` | yes |
| 8 | Convert | `dual-annotate-services` | yes |
| 9 | Convert | `replicate-reserved-ips` | yes |
| 10 | Cutover | `deploy-new-webhook` | yes |
| 11 | Cutover | `roll-control-plane` | yes |
| 12 | Cutover | `install-cni-binaries` | yes |
| 13 | Cutover | `resync-and-verify` | yes |
| 14 | Cleanup | `remove-old-api` | **no** |

### Step 1: `verify-source-cluster`

Read-only. Asserts that the old-group CRDs are present and at the 4.3 shape; that
`netwatcher`, `svcwatcher` (if deployed), `cleaner` (if deployed) and the webhook are healthy.
Detects and records the deployment mode, failing if both `DanmNet` and the production kinds exist.
Inventories and counts every object per kind. Dry-runs every source object against the target
structural schema and fails on any field that would be pruned unless `--accept-pruned-fields` is
given (section 5.9). Classifies every network for MTU
risk and fails on an untagged IPVLAN network unless `--accept-default-mtu` is given. Resolves all
component images, the pull secret, and the binary payload, and checks node architectures.

In production mode it also fails on any `TenantConfig` `HostDevices` entry of `vniType: vlan` whose
`vniRange` reaches above 4094 (section 2.4). The report names the entry and its range, every VNI
above 4094 currently set in its `alloc` bitmask, and the TenantNetworks holding those VNIs. The
operator clears it on the 4.3 side: TenantNetworks holding a VNI above 4094 are moved first, then
the `vniRange` is trimmed. `dma` only reports; it does not fix.

It fails on any source network carrying `spec.Options.cniConfig`. The field means nothing to 4.3,
but its non-structural `v1beta1` CRDs store it, the 4.4 schema knows it so the pruning check passes
it, and step 6 would carry it over. The copy would then switch the network to a NAD-held config
behind the back of the running Pods, written while no webhook covers `danm.io`: the NAD is never
checked to exist, never annotated, and a TenantNetwork's reference keeps whatever namespace it names,
which 4.4 would read from another tenant's namespace. There is no override; the operator removes the
field from the old-group object, where 4.3 ignores it anyway, and tags the network with
`dma.danm.io/cni-config` instead if a NAD is wanted.

It validates the CNI config tags, reading the node files of the tagged networks, as described in
section 4.8.

It validates the ReservedIP replication tags already present on `DanmEp`s with the checks of
step 9, and in lightweight mode fails on any such tag. It warns, as step 9 does, about a tagged
`DanmEp` whose Pod asks for the tagged address dynamically.

Implementation notes:

- Every check runs even after an earlier one failed, so the operator sees all problems at once. An
  error talking to the API server stops the step; a finding about the cluster does not.
- The pruning dry-run cannot be done by the API server, since the `danm.io` CRDs are not installed
  yet. It runs locally: each source object is pruned with the apiextensions pruning algorithm
  against the structural schema of the embedded 4.4 CRD of its kind and mode (A.3). With
  `--accept-pruned-fields` the findings are raised as warnings instead, and the acceptance is
  recorded in state (section 5.9).
- Mode detection: `DanmNet` marks lightweight, any of `TenantNetwork`, `ClusterNetwork` and
  `TenantConfig` marks production, and every CRD of the detected mode must then be present, at
  group `danm.k8s.io`, the expected kind and scope, with `v1` served and stored. When both sets are
  installed, `--mode` together with `--force` migrates the named one and leaves the other in place.
- Health: each component's workload is resolved as in section 5.8. The `webhook` and `netwatcher`
  workloads must exist; `svcwatcher` and `cleaner` are optional. A workload is healthy when its
  latest generation is observed and every desired Pod is updated and ready: for a DaemonSet,
  `updatedNumberScheduled` and `numberReady` equal `desiredNumberScheduled` with none unavailable;
  for a Deployment, `updatedReplicas` and `availableReplicas` equal `spec.replicas` with none
  unavailable. The resolved references and their presence are recorded in state with the mode.
- An MTU tag must be an integer between 1280 and 9000 minus the VxLAN overhead of section 4.4,
  which are the bounds of the 4.4 schema. An invalid tag fails preflight on any network type, not
  only IPVLAN.
- A ReservedIP name must be both a valid label value, as the 4.4 webhook demands, and a valid object
  name.
- The VLAN limit of 4094 is mirrored as a constant: DANM's `pkg/admit` depends on far more than `dma`
  needs.
- With `--binary-image` the payload and node architecture checks are skipped, as the binaries are not
  in the `dma` image.
- On success the step stores a report (mode, inventory counts, MTU-at-risk count, ReservedIP count,
  payload architecture) in its state record, and records the mode in the plan record. `Detect` reads
  the step as `Done` only when both are present, since the runner itself records a `--mode` value
  before a step runs. Rollback forgets the mode, so the next run detects it again.

### Step 2: `install-new-crds`

Applies the `danm.io` CRDs for the detected mode:

- lightweight: `danmeps`, `danmnets`
- production: `danmeps`, `tenantnetworks`, `clusternetworks`, `tenantconfigs`, `reservedips`

Purely additive; the `danm.k8s.io` group is untouched and remains authoritative. The production set
is applied atomically and gated on every CRD reaching `Established`; any failure rolls the whole set
back rather than exposing a partial API set to `netwatcher` discovery. The step also asserts it is
not about to create the opposite mode's set in the new group.

Rollback deletes the new CRDs, which is safe while they hold no objects.

**NAD CRD.** When any old-group network carries the CNI config tag (section 4.6) and the cluster does
not serve the NAD API, the step also installs the `network-attachment-definitions.k8s.cni.cncf.io`
CRD, the Network Plumbing Working Group definition, once the `danm.io` set is established. It goes
in here rather than at step 12, where the NADs are created, because the 4.4 webhook of step 10 reads
NADs to validate `cniConfig`, and 4.4 netwatcher of step 11 discovers the NAD API only at start-up.
4.3 netwatcher, which also discovers only at start-up, does not notice it, and no NAD exists before
step 12 anyway. A cluster which already serves the NAD API, typically through Multus, is left alone.

The decision is taken from the tags present when the step runs. A network tagged after step 2, in a
cluster without the NAD API, fails step 12, which then asks for step 2 to be rolled back and run
again.

Rollback deletes the NAD CRD only when this step installed it, and only while it holds no NAD;
otherwise nothing is deleted.

Implementation notes:

- The mode is the one recorded by step 1, or `--mode` when step 2 is forced ahead of step 1; with
  neither the step fails.
- `dma` does not track who created an object. A target CRD which already exists is taken as it is,
  whoever installed it. The step refuses to proceed while any CRD of the other mode exists in the new
  group, checked before anything is created.
- `Detect`: no target CRD is `NotStarted`, the full target set with every member `Established` is
  `Done`, anything else is `Partial`. A retry after a partial run creates only the missing members.
- The set is gated on every member reaching `Established` within 30 seconds; a member whose
  `NamesAccepted` condition turns false fails immediately. On any failure while creating or waiting,
  every `danm.io` CRD of the plan is deleted again, in either mode.
- Rollback, and the revert on failure, delete every existing `danm.io` CRD of the plan, and only after
  confirming that none of them holds an object; otherwise nothing is deleted. They wait until the deleted CRDs are gone,
  so that the step can run again at once.
- The NAD CRD is embedded under `pkg/dma/plans/v43to44/manifests/nad/` and is not part of the atomic
  `danm.io` set. Whether it is needed is decided by listing the old-group networks for the tag and
  asking discovery for `k8s.cni.cncf.io/v1`. Before creating it, the step records that it installs it
  in its state record, which is what rollback, the revert on failure and `Detect` read; an existing
  CRD of that name is taken as it is. It is gated on `Established` like the rest, and a failure
  reverts the `danm.io` set as well.
- `Detect` additionally reads the step as `Partial` when it recorded the NAD CRD and that CRD is not
  established.
- Rollback and the revert check the NAD CRD for objects before anything is deleted, and delete it
  after the `danm.io` CRDs are gone.

### Step 3: `install-new-rbac`

Adds ClusterRoles and ClusterRoleBindings for the new group alongside the existing ones, covering
`caas:danm` (including `reservedips`, the new `/status` subresources and `get` on
`network-attachment-definitions`), `caas:danm-webhook` (including `danmnets`, `tenantnetworks`,
`clusternetworks`, their `/status` subresources, `reservedips`, and `get` and `update` on
`network-attachment-definitions`),
`netwatcher`, `svcwatcher` (including `coordination.k8s.io` `leases` get, create and update) and
`caas:danm-cleaner`. Both groups are authorised for the duration of the migration.

This must precede step 11, whose components need these roles to start, and step 12: the new CNI
binary reads the new group, and without the role it would fail CNI ADD on an authorisation denial.

The existing 4.3 roles and bindings are not touched. Each new ClusterRole carries the complete rule
set of its 4.4 manifest (A.3), not only the `danm.io` rules. All of them belong to the `danm` group
of role names, one per component, and carry the target release as a suffix so that they cannot
clash with any role of an existing installation: `danm:cni-4.4` (from `caas:danm`),
`danm:webhook-4.4` (from `caas:danm-webhook`), `danm:netwatcher-4.4` (from `system:netwatcher`),
`danm:svcwatcher-4.4` (from `system:svcwatcher`) and `danm:cleaner-4.4` (from `caas:danm-cleaner`).
Each has one ClusterRoleBinding of the same name. A role or binding of one of these names which
already exists is updated to the expected rules and subjects, whoever created it. The
`danm:<component>-4.4` names stay after the plan completes and are the RBAC of the 4.4 installation
once step 14 has removed the 4.3 roles.

The subjects bound are the identities which actually run DANM, never the manifest defaults:

- **Components.** The ServiceAccount of each component workload recorded by step 1 (section 5.8):
  `spec.template.spec.serviceAccountName` in the workload's namespace, `default` when unset. An
  optional component that is not deployed gets neither role nor binding.
- **CNI.** The CNI binary does not run as a Pod; it authenticates with the kubeconfig named by its
  CNI configuration file on each node, which `dma` does not read. Its identity is configured instead,
  as `cni_subject` in `dma-config` or with `--cni-subject`, in the form
  `ServiceAccount/<namespace>/<name>` or `User/<name>`; the flag wins over the ConfigMap. There is no
  default: without either, the step fails before any RBAC object is written. It becomes the subject
  of `danm:cni-4.4`.

The subjects bound are recorded in the step's state record, and `Detect` reads the step as `Done`
when every expected role and binding exists and holds the 4.4 rules and the recorded subjects; as `NotStarted` when none exists; otherwise as `Partial`. A retry recreates or
corrects only what differs.

Rollback deletes every `danm:<component>-4.4` role and binding of the plan. It is LIFO behind
steps 4 to 13, so no 4.4 component depends on them any more when it runs.

Implementation notes:

- The subjects are computed, and stored as the `subjects` snapshot of the step, before any RBAC object
  is written, so that `Detect` can judge a partial run.
- An existing role of one of the names loses any `aggregationRule`, since aggregation would replace
  its rules. An existing binding referring to another role is deleted and created again, as `roleRef`
  is immutable.

### Step 4: `install-annotation-shim`

Deploys a small mutating admission webhook, shipped in the `dma` image, that on Pod CREATE sets
`danm.io/interfaces` from `danm.k8s.io/interfaces` as described below, and adds the marker
annotation `dma.danm.io/interfaces-copied: "shim"`.

**New value.** The new key's value is a byte-for-byte copy of the old one. Networks, static
addresses, `dynamic`, `none`, routes and every other field 4.4 knows stay as they are, since 4.4
reads all of them the same way as 4.3; a static address stays a static address. The old key is
never changed, so the 4.3 CNI keeps requesting exactly what it did.

There are two exceptions. A key of an entry which 4.4's `datastructs.Interface` does not decode is
dropped, with a note naming it: the 4.4 CNI decodes the annotation with `DisallowUnknownFields` and
fails CNI ADD on any such key, while 4.3 builds, a DANM fork's own keys among them, may have
accepted it. The keys are read from the struct, and matched case-insensitively as `encoding/json`
does. The other is the ReservedIP rewrite of step 9, which can only take effect once step 9 has
created ReservedIPs; until then, and always in lightweight mode, nothing exists for it to match and
the shim's output is the plain copy, less any unknown key. The shim applies the rewrite from the start, so that the Pods it
admits after step 9 need no further action. The copy and the rewrite are one function in the plan
package, shared by the shim, step 5, step 9 and step 13.

The shim reads the ReservedIPs from an informer, and its
ServiceAccount gets `get`, `list` and `watch` on `reservedips.danm.io`. When its cache is not
synced, it falls back to a verbatim copy rather than rejecting the Pod; step 13 corrects such Pods.

This is what buys zero service interruption. No workload template is edited, so no Deployment or
StatefulSet is rolled, and a Pod created at any point in the migration window carries both keys.
The 4.3 CNI matches the old key, the 4.4 CNI matches the new one, and neither key substring-matches
the other, so exactly one matches on each side.

Rewriting workload templates instead would have forced a rolling restart of every DANM-attached
workload, which is precisely the interruption this tool exists to avoid. Template cleanup becomes
the user's own chore, at their own pace, after the migration. The DANM components `dma` rolls
itself are the exception, see steps 11 and 14.

The shim only acts on Pod CREATE, so it does not cover Pods that already exist; step 5 does. It
leaves a Pod that already carries `danm.io/interfaces` untouched, so a converted template is never
overridden.

**The shim outlives the plan.** Step 14 does not remove it. Until a workload's template carries
`danm.io/interfaces`, the shim is what gives its new Pods the key the 4.4 CNI reads, and with it the
ReservedIP rewrite of step 9. Removing it earlier would silently put every new Pod of
an unconverted workload on the default network.

- `dma shim status` lists every Pod template that still carries `danm.k8s.io/interfaces` without
  `danm.io/interfaces`: Deployments, StatefulSets, DaemonSets, CronJobs, and ReplicaSets and Jobs
  without an owner. For each, it also prints the value the shim would give its Pods
  today, which is what the operator should put on the template.
- `dma shim remove` deletes the shim's webhook configuration, Deployment and RBAC. It refuses to
  run before step 14 is `Done`, since rollback of step 4 is the way to remove it during the plan,
  and while `dma shim status` lists any template. It requires `remove-annotation-shim` as its typed
  token, and `--force` does not relax it. Mirror Pods are not covered by the check; their static
  manifests were already reported by step 5.

Rollback removes the webhook configuration and its Deployment.

**Objects.** All in the namespace of `dma`'s own state, `kube-system` by default:

| Object | Name |
| --- | --- |
| ServiceAccount, Service, Deployment | `dma-shim` |
| Secret, type `kubernetes.io/tls` | `dma-shim-tls` |
| ClusterRole and ClusterRoleBinding | `danm:dma-shim`, `get`, `list`, `watch` on `reservedips.danm.io` |
| MutatingWebhookConfiguration | `dma-shim`, one webhook `interfaces-shim.dma.danm.io` |

The ClusterRole is created in production mode only; lightweight mode has no ReservedIPs.

**Webhook configuration.** Pods, `CREATE` only, `admissionregistration.k8s.io/v1`,
`admissionReviewVersions: [v1]`, `sideEffects: None`, `reinvocationPolicy: Never`,
`timeoutSeconds: 5`, no namespace or object selector, since annotations cannot be selected on.
`failurePolicy: Ignore`: the shim must never be the reason a Pod cannot be created anywhere in the
cluster. A Pod admitted while the shim is down misses the new key; during the plan step 5 or step 13
catches it, after the plan `dma shim status` does not, so the Deployment runs two replicas with
preferred anti-affinity across nodes.

**TLS.** `dma` generates a self-signed ECDSA P-256 CA and a serving certificate for
`dma-shim.<namespace>.svc`, both valid for ten years because the shim outlives the plan and nothing
rotates them. They are stored in `dma-shim-tls` (`tls.crt`, `tls.key`, `ca.crt`), and the CA is the
`caBundle` of the webhook. An existing Secret is reused while its certificate covers that name and
has more than a year left; otherwise it is regenerated and the webhook's `caBundle` replaced with it.

**Image and process.** The shim runs the `dma` image itself, `dma shim serve`, a hidden subcommand.
The image is the one the running `dma` container uses, read from `dma`'s own Pod, which the
manifest of section 8 names through the downward API (`DMA_POD_NAME`, `DMA_POD_NAMESPACE`).
`--shim-image` overrides it and is required when `dma` runs outside the cluster. The pull secret and
pull policy come from the image configuration of section 5.6. The container serves HTTPS on 8443
from the mounted Secret, has a readiness probe on `/healthz`, runs as non-root with a read-only root
filesystem and no privileges. Its arguments name the mode: in production mode it runs an informer on
`reservedips.danm.io`; in lightweight mode it has none and the rule is always a verbatim copy.

**Admission.** A Pod without `danm.k8s.io/interfaces`, or already carrying `danm.io/interfaces`, is
allowed unchanged. Otherwise the response is a JSON patch adding `danm.io/interfaces` with the
new value and the marker. A value that is not a JSON list of objects is copied verbatim, so the
4.4 CNI rejects it exactly as the 4.3 CNI would. The shim never denies a Pod.

**Execute** creates or updates, in this order, the ServiceAccount, the ClusterRole and its binding,
the Secret, the Service and the Deployment, waits up to `--rollout-timeout` for the Deployment to be
available, and only then creates or updates the webhook configuration, so that the webhook never
points at a shim that is not serving. A Deployment that does not become available fails the step
before the webhook configuration exists.

**Detect.** `Done` when every object exists, the Deployment is available, and the webhook
configuration points at the Service with the Secret's CA as its `caBundle`; `NotStarted` when none
exists; `Partial` otherwise.

**Rollback** deletes the webhook configuration first, then the Deployment, Service, Secret,
ClusterRoleBinding, ClusterRole and ServiceAccount.

**Manifests.** Every object of the shim is declared in YAML under
`pkg/dma/plans/v43to44/manifests/shim/`, embedded into the binary, rendered through `text/template`
and then unmarshalled strictly into its typed object:

| File | Object |
| --- | --- |
| `serviceaccount.yaml` | ServiceAccount `dma-shim` |
| `clusterrole.yaml` | ClusterRole `danm:dma-shim` |
| `secret.yaml` | Secret `dma-shim-tls`, type `kubernetes.io/tls`, without data |
| `service.yaml` | Service `dma-shim` |
| `deployment.yaml` | Deployment `dma-shim` |
| `webhook.yaml` | MutatingWebhookConfiguration `dma-shim` |

Names, ports, paths, the replica count, the user and the container's arguments are literal text in
these files, as in the RBAC manifests of A.3. Only what a run decides is a template action:
`.Namespace`, `.Image`, `.PullPolicy`, `.PullSecret` guarding the `imagePullSecrets` list, `.Mode`
in the container's arguments, and `.CaBundle`, the base64 CA of the Secret, in the webhook's client
configuration. Rendering uses `missingkey=error`, and a loaded object whose name is not the name the
step expects fails the step, exactly as step 3 refuses an RBAC file whose ClusterRole is misnamed,
so a renamed manifest can never leave an object behind under the old name.

Each ensure function takes from its loaded object only what it owns: the rules of the ClusterRole,
the selector and ports of the Service, the spec of the Deployment, the webhooks of the
configuration. The certificates are generated, so `secret.yaml` carries metadata and type alone and
`Data` is filled in afterwards. The ClusterRoleBinding has no manifest: it is built from the subject
by the same helper step 3 uses.

Implementation notes:

- The `dma` binary sits at `/usr/local/bin/dma` in its image, and the shim's container runs it with
  `shim serve --mode <mode> --port 8443 --tls-dir /etc/dma-shim`, as user 65532. The own image is
  that of the container named `dma` in `dma`'s Pod, or of its only container.
- The shim's Deployment, Service and webhook configuration are created or updated to the expected
  form on every run, whoever created them. The Secret is kept while its certificate verifies against
  its CA for the Service name with more than a year left; `Detect` does not look at expiry, so a
  certificate close to expiry is renewed by running the step again.
- `dma shim status` evaluates the new value of a template exactly as the shim would, since the
  rewrite depends on the namespace alone. `dma shim remove` deletes the same objects as rollback.

### Step 5: `annotate-existing-pods`

Patches `danm.io/interfaces` onto every existing Pod that carries `danm.k8s.io/interfaces` but not
the new key, with the value the shim would give it (step 4), together with the marker
annotation `dma.danm.io/interfaces-copied: "patched"`.

Without it, every Pod created before step 4 carries only the old key, which causes two problems:

- After step 12, kubelet re-runs CNI ADD against the same Pod object whenever it recreates the Pod's
  sandbox, for example after a node reboot. The 4.4 binary matches only the new key, so the Pod
  silently falls back to the default network. CNI DEL is unaffected, since it finds its `DanmEp`s
  by container ID and never reads the annotation.
- Step 14 refuses to run while any Pod carries only the old key. Without this step, the only way to
  meet that gate would be to restart every DANM-attached workload.

Annotating a running Pod does not restart it. Its UID and containers are unchanged: controllers
own Pods by label and template-hash label and never compare a live Pod's annotations against its
template, and kubelet restarts a container only when its spec hash changes, which annotations are
not part of. The step therefore writes a merge patch touching only `metadata.annotations`, never
labels or spec.

The step must run after step 4 is `Done`, so that once the list is taken any Pod created later
gets the new key from the shim; nothing slips through between the two. Pods with a
`deletionTimestamp` are skipped. Mirror Pods of static Pods are not patched, since the API server
copy is not their source of truth; they are reported, and the operator adds the key to the static
manifest on the node.

Idempotent and resumable: a Pod already carrying the new key is skipped, whether the shim, this
step, or the user put it there. The list of patched Pods is not recorded in state, for the same
1 MiB reason as step 6; the marker annotation is the record.

`dma` only ever rewrites a `danm.io/interfaces` value on a Pod carrying the marker, with either
value. A new key the user set by hand is never touched.

Rollback removes `danm.io/interfaces` and the marker from every Pod whose marker is `patched`.
Pods marked `shim` keep theirs, as do Pods with a hand-set new key.

Implementation notes:

- The Pods of every namespace are walked in pages, as a large cluster holds far more Pods than
  objects of any DANM kind. Execute and rollback both patch while they walk, so an interrupted run
  leaves the Pods it reached already patched.
- The ReservedIPs the rewrite needs are listed once, before the walk, and only in production mode.
  Until step 9 has run there are none, and the value is the plain copy.
- The step fails before patching anything while the deployment mode is unknown, since the rewrite
  depends on it; step 1 records the mode, and `--mode` names it when step 5 is forced ahead.
- `Detect`: `Done` when no Pod carries the old key without the new one, counting neither mirror Pods
  nor Pods being deleted; `NotStarted` when such Pods exist and no Pod carries the `patched` marker;
  `Partial` otherwise.
- A mirror Pod is one carrying `kubernetes.io/config.mirror`. They are listed in one warning naming
  the key to add to their static manifests.
- The patch is a merge patch of `metadata.annotations` alone, and the rollback is the same patch
  with both keys set to null. A Pod deleted between the listing and its patch is counted and skipped,
  not an error.

### Step 6: `copy-network-objects`

Reads every old-group network object for the detected mode (`DanmNet`, or `TenantNetwork` plus
`ClusterNetwork` plus `TenantConfig`) and creates the new-group equivalent.

Transformation rules:

- rewrite `apiVersion` to `danm.io/v1`
- preserve `metadata.name`, namespace, labels and annotations
- drop `resourceVersion`, `uid`, `creationTimestamp`, `generation`, and `ownerReferences` that
  point at old-group objects
- emit `Options` and `allocation_pool` explicitly, since they lost `omitempty`
- copy the `alloc` bitmask and `lastIp` verbatim; this is the live IPAM state and the single thing
  that must not drift
- apply the `dma.danm.io/mtu` tag to `Spec.Options.Mtu`, then strip the annotation from the copy
- leave `Status.ReservedIPs` empty, as 4.3 has no counterpart
- drop every field the 4.4 schema prunes, only when step 1 recorded an acceptance of pruned fields;
  without one, such an object fails the step instead (section 5.9)
- apply the `dma.danm.io/cni-config` tag to `Spec.Options.CniConfig`, resolved as in section 4.6,
  then strip the annotation from the copy
- never carry a `Options.cniConfig` of the source: a source network carrying one fails the step, as
  in step 1, since the old group can have changed since then
- for every `TenantConfig` `HostDevices` entry of `vniType: vxlan`, resize the `alloc` bitmask to
  `MaxAllowedVniVxlan + 1` = 100001 bits, keeping every set bit (section 2.4): decode with
  `bitarray.NewBitArrayFromBase64`, create the target with `bitarray.NewBitArray`, set each bit that
  is set in the source, and `Encode()`. Bit 0, the sentinel, is set in both. Bits 5001 to 5007 of
  the source are padding and are never set.
- copy the `alloc` bitmask of `vniType: vlan` entries verbatim at its 4.3 size of 5001 bits, and
  entries without a `vniType` or with an empty `alloc` unchanged

Idempotent and resumable: an existing, matching target is skipped. Matching compares bitmasks by
their set bits, not by their base64 encoding, since a resized VxLAN bitmask never matches its source
byte for byte. Source `resourceVersion`s are deliberately not recorded: step 13 detects drift by
content, and one record per `DanmEp` would not fit the 1 MiB limit of the state ConfigMap on a large
cluster.

Before asking for confirmation, the step prints a warning that from this point on, changes to
`danm.k8s.io` network objects and `TenantConfig` (CREATE, UPDATE and DELETE) are not carried over to
`danm.io`: only IP and VNI allocation state is synchronised, by step 13, and every other change made
after step 6 is executed is lost at cutover. `dma status` and `dma plan` repeat the warning for as
long as step 6 is `Done` and step 14 is not. The old group is not locked: 4.3 deployments usually run
without the UPDATE hook, so there is no admission path to enforce a freeze through, and the new group
is not locked either.

Rollback deletes the new-group copies. The old group is still live and authoritative, so the risk is
nil.

Rollback also releases the NADs those networks referenced. The NADs of tagged copies are created and
deleted by step 12, which LIFO rollback has already undone. But once step 10 had the 4.4 webhook
live, network objects created or updated in the new group could reference NADs of their own, and the
webhook annotated those `danm.io/cni-config-only`. LIFO rollback guarantees the 4.4 webhook
is gone when this rollback deletes the networks, so nothing removes the annotation, and on a later
re-run 4.4 netwatcher would ignore that NAD and remove its host interfaces (section 2.9). Before
deleting, rollback therefore resolves the `cniConfig` of every new-group network as the webhook does
and removes the annotation from each NAD referenced. Every new-group network goes, so no reference
survives that would keep it.

Implementation notes:

- The transformation runs through the 4.4 typed objects: the pruned source is read into
  `DanmNet` or `TenantConfig`, transformed, and written back out. That is what emits `Options` and
  `allocation_pool` of a network which carried neither, with no field list to keep in step.
- The copy's metadata is built from the name, the namespace, the labels, the annotations and the
  owner references which do not point at the old group, so every server-side field is dropped by
  construction rather than by enumeration.
- `Detect` compares names, not contents: `Done` when every source object of the mode has a copy,
  `NotStarted` when none has, `Partial` in between. Content is deliberately not compared, since the
  IPAM state of a live cluster drifts within seconds of the copy, and a step reading as `Partial`
  would block every step behind it. Drift is step 13's business.
- Execute does compare contents: a copy which matches its source is skipped, and one which differs
  is corrected by an update. The comparison covers labels, annotations, owner references and the
  spec, with every bitmask compared by its set bits.
- Two bitmasks hold the same set bits when their common prefix is equal and the tail of the longer
  one is all zeroes, which is cheaper than walking the 100001 bits of a resized VxLAN mask.
- The prune check runs per object, on the copy, before anything is written. Objects which would lose
  fields without a recorded acceptance are collected and fail the step once every other object is
  copied, so that a single bad object does not hide the rest or hold up the ones which are fine.
- Rollback deletes every object of the plan's network kinds in the `danm.io` group, not only the ones
  it can match to a source, so that a copy whose source was deleted in the meantime cannot keep the
  rollback of step 2 from deleting the CRDs.
- Listing tolerates a missing CRD on either side, so that `dma status` still reports after step 14
  has removed the old group, and before step 2 has installed the new one.
- The `cniConfig` check reads the typed source, after pruning, and is collected and reported like the
  prune check. It is not covered by `--accept-pruned-fields`.
- The CNI config tag is validated against the rules of section 4.6 again, without reading the nodes;
  the files are read by steps 1 and 12. An invalid tag fails the object like an invalid MTU tag.
- Rollback leaves tagged NADs that still exist alone when their network is a copy: they are step 12's,
  and are gone unless step 12 failed to delete them, which its own rollback reports.
- The NAD release of rollback resolves a reference with the namespace rules of section 2.3:
  `TenantNetwork` its own namespace, `DanmNet` its own namespace when none is named, `ClusterNetwork`
  the named one. It removes only the `danm.io/cni-config-only` key with an update retried on
  conflict, and tolerates a missing NAD and a cluster without the NAD API. It runs before the
  networks are deleted, so a failed release leaves the networks in place and the rollback can be
  retried.
- The warning is raised through the step's `Warnings`, so the runner shows it above the confirmation
  prompt and on a dry run, and the plan repeats it as an advisory for as long as step 6 reads as
  `Done` and step 14 does not.

### Step 7: `copy-danmeps`

The same transformation for `DanmEp`, kept as a separate step because `DanmEp` is the
high-cardinality kind, one per Pod interface, and the one carrying Pod `ownerReferences` that must
be preserved. Separating it lets a large cluster retry just this part. `DanmEpIface.Mtu` is left
unset; it is populated by 4.4 when an interface is next created. `DanmEpSpec.RipRefs` is left empty.

The copy's labels are computed with `datastructs.EpLabels` from the source labels and the empty
`RipRefs`, exactly as 4.4 would compute them (section 2.3). This only differs from a verbatim copy
when a Pod carries a `danm.io/reserved-ip-v4` or `danm.io/reserved-ip-v6` label itself; such a
label is dropped, so that it cannot make a copied `DanmEp` count as a user of a ReservedIP.

The four ReservedIP replication annotations of step 9 are stripped from the copy; step 9 reads them
from the old-group `DanmEp`.

`DanmEp`s are not covered by the warning of step 6: CNI keeps creating and deleting them during the
window, and step 13 synchronises them in full.

Implementation notes:

- The step is the step 6 machinery run over `DanmEp` alone: the same pruning, the same metadata
  rebuild, the same name-based `Detect`, the same correction of a copy which differs, and the same
  rollback. Only the transformation and the match differ.
- The Pod `ownerReferences` survive the metadata rebuild, as only references into the old group are
  dropped, and a Pod reference is a core `v1` one.
- Neither `DanmEpIface.Mtu` nor `DanmEpSpec.RipRefs` is cleared: 4.3 has neither field, so a source
  read into the 4.4 types carries them zero already.
- `reservedIpRefs` is removed from the encoded copy rather than written empty: its Go tag is
  `omitempty` on a struct, which never omits, and an empty object in every `DanmEp` of the cluster
  is noise.
- Matching compares the metadata and the whole spec. No field of a `DanmEp` is a bitmask, so the
  comparison of step 6 is not needed here.
- A re-run carries the `reservedIpRefs` and the ReservedIP labels of an existing copy over into the
  object it writes, since the transformation itself strips them. Without that, copying one endpoint
  created after step 9 would clear the references step 9 wrote on every other copy, and 4.4
  `cleaner` frees a shared ReservedIP address off those labels.
- Rollback deletes only the endpoints carrying `dma.danm.io/copied`, the same rule step 13 applies.
  Once step 12 ran, the 4.4 CNI writes `DanmEp`s of its own for new Pods; those have no old-group
  original, and a rollback reaching back to this step must not drop the only record of their
  addresses.

### Step 8: `dual-annotate-services`

Patches `danm.io/{selector,network,tenantNetwork,clusterNetwork}` onto Services alongside the
existing `danm.k8s.io/*` annotations. An in-place patch with no restart; `svcwatcher` of either
version finds its own keys.

Rollback removes the added annotations.

Implementation notes:

- Every Service of the cluster is walked in pages and patched with a merge patch of
  `metadata.annotations` alone, as in step 5. A Service with a `deletionTimestamp` is skipped, and
  one deleted between the listing and its patch is counted, not an error.
- Each of the four keys is copied on its own: a key whose `danm.io` counterpart already exists is
  left alone, whoever set it, so a Service converted by hand is never overridden.
- The keys this step added are recorded in the marker annotation
  `dma.danm.io/service-annotations-copied`, as a comma separated list of their short names. That is
  what rollback removes, so a hand-set `danm.io` key survives it, and a resumed run adds its keys to
  the list rather than replacing it. The Services are not listed in state, for the 1 MiB reason of
  step 6.
- `Detect`: `Done` when no Service carries an old key without its new counterpart, `NotStarted` when
  such Services exist and none carries the marker, `Partial` otherwise.

### Step 9: `replicate-reserved-ips`

Turns addresses that Pods hold today into 4.4 ReservedIP objects, so that a workload can keep its
address across restarts after the migration. Production mode only: 4.4 ignores ReservedIPs on
`DanmNet`s.

**Tagging.** The operator selects addresses by annotating **old-group** `DanmEp`s, one annotation
per address family and sharing mode. The value is the name of the ReservedIP to create:

```
dma.danm.io/reserved-ip-v4: <name>
dma.danm.io/reserved-ip-v6: <name>
dma.danm.io/shared-reserved-ip-v4: <name>
dma.danm.io/shared-reserved-ip-v6: <name>
```

- `reserved-ip-v4` and `reserved-ip-v6` replicate `Spec.Iface.Address` and
  `Spec.Iface.AddressIPv6` respectively into a non-shareable entry.
- The `shared-` variants replicate the same addresses into a `shareable: true` entry. All `DanmEp`s
  holding the same address on the same network name the same ReservedIP.
- A `DanmEp` carries at most one annotation per address family.
- The v4 and v6 annotations of one `DanmEp` may name the same ReservedIP, which then holds both
  addresses; 4.4 allows at most one address per family in a ReservedIP. Sharing is per address, so
  a ReservedIP may hold a shareable v4 and a non-shareable v6 address.

The ReservedIP is created in the `DanmEp`'s namespace. 4.4 only lets a Pod reference a ReservedIP of
its own namespace.

**Why `dma` creates the objects itself.** The 4.4 webhook refuses to create a ReservedIP for an
address whose bit is already set in the network's `alloc` (`checkReservationConflicts`). That is
true of every address in use by a Pod, so once step 10 is live these objects can no longer be
created. Like the copies of steps 6 and 7, they are written while no webhook covers `danm.io`, and
`dma` performs what the webhook would otherwise do:

- labels each ReservedIP with `danm.io/network-name` and `danm.io/network-type`
- adds it to `Status.ReservedIPs` of its new-group network, through the `/status` subresource
- sets `Spec.Description` to name the source `DanmEp`s

**Validation.** Every tag is validated before anything is written; any error fails the step with no
change made. Step 1 runs the same checks on the tags present at that time, as early feedback.

- The name is a valid label value, and not `dynamic`.
- The `DanmEp`'s network is a `TenantNetwork` or `ClusterNetwork` whose name is a valid label value.
- The tagged family has an address on the `DanmEp`, it is not `none`, it lies inside the
  network's CIDR for that family, and the network is L3 for that family (non-empty `alloc` or
  `alloc6`).
- All `DanmEp`s naming one ReservedIP are on the same network. They agree on the address of each
  family, and on whether it is shared.
- A non-shared name is used by exactly one `DanmEp` for its family.
- No two ReservedIPs on one network claim the same address.
- No ReservedIP of that name already exists, unless it is identical to the one the step would
  create, whoever created it.

The `alloc` bitmask is not checked or changed. The address is already allocated by the `DanmEp`
holding it, and stays so until that `DanmEp` is deleted.

**Shared addresses.** Every new-group `DanmEp` copy under a `shared-` tag gets the ReservedIP's name
in `Spec.RipRefs.V4` or `.V6`, and its labels are recomputed with `datastructs.EpLabels`. 4.4 then
counts these `DanmEp`s as users of the address (`isAddressShared`) and frees the address only when
the last one is deleted. Copies under a non-shared tag keep empty `RipRefs`, exactly as 4.4 records
a non-shareable ReservedIP allocation.

**ReservedIP rewrite.** Once a tagged `DanmEp`'s address is held by a ReservedIP, 4.4 treats it as
reserved: it refuses a literal static request for it, and never hands it out dynamically. A Pod that
is meant to keep the address therefore has to ask for it by the ReservedIP's name, and the rewrite
changes exactly those requests in the value of `danm.io/interfaces`; nothing else is ever rewritten.
It is applied by the shim to every new Pod, by this step to the Pods already marked, and by step 13.

For a Pod in namespace `N` named `P`, given the ReservedIPs of the cluster:

1. If the old value does not decode as a JSON list of objects, the new value is a byte-for-byte copy.
2. Otherwise each entry is processed on its own. If no field is replaced, the new value is again a
   byte-for-byte copy of the old one. If one is, the list is re-encoded with every entry and every
   field kept in its original order, and only the replaced fields differ.
3. An entry whose network is given as `network` (a `DanmNet`) is copied unchanged. For an entry given
   as `tenantNetwork: T` or `clusterNetwork: C`, the ReservedIPs considered are those in namespace
   `N` whose `spec.network` is `{name: T, type: TenantNetwork}` or `{name: C, type: ClusterNetwork}`.
4. The `ip` field is looked at against the IPv4 address of those ReservedIPs, and `ip6` against their
   IPv6 address, independently. A field is replaced by the name of a ReservedIP when it holds an
   address, with or without a prefix length, which is the same address as that ReservedIP's once both
   are normalised, e.g. `10.0.0.5/24` matches `10.0.0.5`, and no other ReservedIP holds it too.
5. In every other case the field is copied unchanged: a static address no ReservedIP holds, `none`,
   an empty field, or a match against more than one ReservedIP (which this step never creates, and
   which is logged).

A `dynamic` field is never rewritten. The feature turns static addressing into ReservedIP
references; a Pod which asked DANM to pick an address keeps asking that, and 4.4 picks one for it,
skipping the reserved ones. The rewrite therefore needs no Pod identity at all, which is also why it
applies unchanged to a Pod created from `generateName`, which has no name yet at admission.

**Pod annotations.** 4.4 skips a reserved address in dynamic allocation, and refuses a literal
static request for it, so a Pod gets the address only when its `danm.io/interfaces` entry references
the ReservedIP by name. Once the ReservedIPs exist, the step re-applies the rewrite to every Pod
carrying the marker and patches those whose value changes. That covers the
Pods patched by step 5 and the Pods the shim admitted since step 4, neither of which could see a
ReservedIP yet. From then on the shim applies the rewrite to every new Pod.

The step reports, without failing, every tagged `DanmEp` whose Pod asks for the tagged address
dynamically. Such a Pod does not get its address back: the address is reserved, and 4.4 hands a
dynamic request a different one, so the reservation keeps the address for no one until the Pod's
template requests it by the ReservedIP's name. Step 1 reports the same, on the tags present at that
time. Templates referencing a ReservedIP, or requesting an address literally, also need to be on the
new key before `dma shim remove`, like the template cleanup of step 4.

Idempotent and resumable: existing identical ReservedIPs and already-set `RipRefs` are skipped.
Tags added or changed after this step are not replicated, see step 13.

Rollback clears the `RipRefs` set by this step and recomputes the labels of those `DanmEp` copies.
It removes the ReservedIPs from their networks' `Status.ReservedIPs`, then deletes them. The
ReservedIPs the step created or found identical are recorded in its state record by namespace and
name, which is how rollback finds them; `dma` does not mark objects as its own. It then re-applies the rewrite to every marked Pod,
which with the ReservedIPs gone restores a verbatim copy of the old value. LIFO rollback guarantees that the 4.4 webhook of step 10 is
not live at that point, so nothing tries to validate the deletions.

Implementation notes:

- The planner of step 1 is the one this step runs: the tags are read from the old-group `DanmEp`s,
  validated against the old-group networks and `TenantConfig`, and turned into the list of
  ReservedIPs to create. Any problem fails the step before the first write.
- The planned list is recorded in the step's state record before anything is created, not after, so
  that a run which fails halfway still leaves rollback a complete list to clean up.
- An existing ReservedIP of the same name is compared to the planned one by labels, annotations and
  spec. Identical is a skip; anything else fails the step.
- The network status is written through the `/status` subresource of the new-group copy, one entry
  per namespace holding the names, exactly as `updateNewNetwork` of the 4.4 webhook builds it.
- `Detect`: `Done` in lightweight mode and when no tag is present; otherwise it checks that every
  planned ReservedIP exists, that every shared tag's `DanmEp` copy carries its reference, and that no
  marked Pod's value would still change. The last two are what keeps a run which created the
  ReservedIPs but failed before the copies or the Pods from reading as `Done`.
- The Pod rewrite is the shared `NewInterfaces` of step 4, re-applied to every marked Pod with the
  ReservedIPs now listed from the new group. The same call in rollback, with the ReservedIPs gone,
  restores the verbatim copy.
- The dynamic request of a tagged `DanmEp` is recognised by reading the Pod's own
  `danm.k8s.io/interfaces` entry for that network and family. A Pod which no longer exists is not
  reported, as there is nothing left to correct.

### Step 10: `deploy-new-webhook`

Patches the `webhook` workload recorded by step 1 to the resolved 4.4 image, and replaces the
`MutatingWebhookConfiguration` with the `admissionregistration.k8s.io/v1` form carrying the four
hooks of section 2.5: `danm-netvalidation.danm.io`, `danm-configvalidation.danm.io`,
`danm-netdeletion.danm.io` and `reservedipvalidation.danm.io`, with `sideEffects` (`NoneOnDryRun`
on both network hooks and on the ReservedIP hook) and `admissionReviewVersions` set, `UPDATE` enabled, rules scoped to `danm.io`, and the CA bundle
regenerated.

The webhook goes first so the new API is validated before anything begins writing to it in anger.
The copies of steps 6 and 7 and the ReservedIPs of step 9 were written before it existed, so they
were neither validated nor mutated; in particular no VNI was allocated twice.

The full prior specs are snapshotted into state. The step waits for Ready with a timeout and
auto-reverts to the snapshot on timeout, which is the real defence against a mistyped image URL.

The scheduling fields of the embedded `webhook` manifest, described with step 11, are written onto
the workload in the same patch as the image, so the webhook ends up on a control plane node with the
`system-cluster-critical` class, like the other components of the control plane.

The webhook's certificates are not touched. The `caBundle` and the Service the hooks point at are
carried over from the 4.3 configuration, so the rolled webhook serves with the material it already
has, and a configuration which names no Service with a CA bundle fails the step before anything is
written.

Implementation notes:

- The workload is the one step 1 recorded for the `webhook` component (section 5.8); the step fails
  when there is none, since a reference from the configuration could point somewhere else.
- The configuration is discovered, not addressed by name: the step takes the one
  `MutatingWebhookConfiguration` of the cluster whose hooks carry a rule on the `danm.k8s.io` or the
  `danm.io` group, so a renamed installation is migrated and the step still finds its own work after
  it has run. None fails the step; several fall back to the upstream name `danm-webhook-config`, and
  fail naming the candidates when none of them carries it. The name is recorded with the snapshot, so
  rollback restores the object the step changed. The four hooks are rendered from the 4.4 manifest
  embedded under
  `pkg/dma/plans/v43to44/manifests/webhook/` (A.3), whose only template actions are the Service, its
  namespace and the CA bundle. Only `webhooks` is replaced; the object itself is updated in place,
  as `admissionregistration.k8s.io` serves one object under both versions.
- The container rolled is found by the component name, here `webhook`: a container named exactly
  that, else the single container whose name contains it, such as the upstream `danm-webhook`, else
  the only container of a single container template. Several candidates, or none, fail the step
  naming what the template runs. Anything beside the match, such as a sidecar, is left alone. Step 11
  resolves its containers the same way.
- The order is: snapshot, roll the workload, wait for it to become ready, and only then point the
  configuration at `danm.io`. A roll which does not become ready within `--rollout-timeout` is
  reverted to the snapshot and the configuration is never touched, so the 4.3 webhook keeps serving
  its own group.
- The snapshots are written once and kept, so a retry after a half-finished run still restores the
  4.3 spec rather than the rolled one.
- `Detect`: `Done` when the recorded workload runs the resolved 4.4 image, is ready, and the
  configuration holds exactly the rendered hooks; `NotStarted` when neither is true; `Partial`
  otherwise.
- Rollback restores the recorded hooks first, then the recorded spec, and waits for the workload to
  become ready again.

### Step 11: `roll-control-plane`

Patches the `netwatcher` workload recorded by step 1, and the `svcwatcher` and `cleaner` workloads
if step 1 found them, to their resolved 4.4 images. `svcwatcher` and `cleaner` are optional in both
modes. An optional component which is not deployed is skipped and reported, unless the operator
asked for it, see below.

**Deploying an optional component.** Naming the workload of an absent optional component explicitly,
with `--workload <component>=<Kind>/<namespace>/<name>` or the `workload_<component>` key of
`dma-config` (section 5.8), is the opt-in to deploy it: there is no reason to name an object which
does not exist other than to ask for it. A component left at its plan default stays skipped, so the
behaviour of an installation which simply does not run `svcwatcher` is unchanged.

- Step 1 records, next to each resolved reference, whether it was configured rather than defaulted.
  Later steps read that from state like everything else, so editing `dma-config` mid-plan cannot turn
  a deployment on or off.
- Step 3 treats a configured absent component as deployed: it creates its `danm:<component>-4.4`
  ClusterRole and binds it to the ServiceAccount the component's manifest names, in the namespace of
  the configured reference. The role therefore exists before the Pod does.
- Step 11 creates that ServiceAccount and the workload itself, from the manifest embedded for the
  component (A.3), at the configured namespace and name, with the resolved 4.4 image and the same
  template changes it applies to a workload it rolls.
- The kind of the configured reference must be the kind of the embedded manifest, `DaemonSet` for
  both components. Any other kind fails the step instead of reshaping the workload into something
  the component was never tested as.
- The step reports, before it creates or rolls a component whose template carries a node selector,
  when no node of the cluster matches it, so the operator sees why a readiness wait is about to
  fail.
- Rollback deletes the workload and the ServiceAccount it created, and nothing else; the ClusterRole
  and binding belong to step 3 and are removed by its own rollback. A component which already
  existed is restored from its snapshot, as before.
- `Detect` counts a configured absent component as pending until its workload exists, runs the 4.4
  image and is ready.

Changing the image alone is not enough; each template is brought to its 4.4 form:

- the scheduling fields of the component's embedded manifest (A.3) are written onto the live
  template: `priorityClassName`, `nodeSelector`, `tolerations` and `terminationGracePeriodSeconds`.
  A field the manifest does not set is left as it is, so nothing is cleared. This is what gives
  `netwatcher` its `system-node-critical` class and its grace period of 15 seconds, and it applies to
  components which already exist as much as to ones `dma` deploys.
- `svcwatcher`: the `--logtostderr` argument is removed, since the 4.4 binary exits on it
  (section 2.9).
- every rolled component whose template carries `danm.k8s.io/interfaces` gets `danm.io/interfaces`
  added next to it, with the same value. Nothing else about the annotation changes. Both keys are
  needed because step 11 runs before step 12: a rolled Pod lands on a node still running the 4.3
  binary, which only matches the old key, and later on the 4.4 binary, which only matches the new
  one. With only the new key the Pod would silently fall back to the default network until step 12.
  The old key is removed in step 14.

`svcwatcher` is rolled all at once, and its rollout strategy is restored from the snapshot
afterwards. A DaemonSet gets its `updateStrategy` temporarily set to `RollingUpdate` with
`maxUnavailable: 100%` and `maxSurge: 0`; a Deployment gets its `strategy` temporarily set to
`Recreate`, which removes every old Pod before creating a new one. A rolling update would leave 4.3
replicas, which all write Endpoints, running next to the 4.4 leader, which re-syncs all of them,
with the two versions resolving the dual-annotated Services of step 8 against different `DanmEp`
groups. Rolling all at once leaves a few seconds with no `svcwatcher` at all; Endpoints keep their
last state meanwhile, so traffic is not affected, only updates in that window are delayed. Rollback
restores the snapshot the same way.

Same snapshot, readiness-wait and auto-revert behaviour as step 10.

Implementation notes:

- The components are rolled in the order `netwatcher`, `svcwatcher`, `cleaner`, each with its own
  snapshot, readiness wait and revert, so a failure leaves the components already rolled in place and
  the failing one on its 4.3 spec. A missing `netwatcher` record fails the step; a `svcwatcher` or
  `cleaner` that step 1 did not find is reported and skipped.
- The container of each component is resolved by the chain of step 10, so `danm-cleaner` is found
  for the `cleaner` component without naming it anywhere.
- The template changes are applied in the same write as the image, so a workload running the 4.4
  image is a workload whose template is already in its 4.4 form. `Detect` checks both anyway, plus
  readiness, and reads `Done` only when every deployed component is current. It compares the template
  against the result of applying the manifest's fields to it, so the comparison can never drift from
  what execution writes.
- A component the step deploys which does not become ready within `--rollout-timeout` is deleted
  again, workload and ServiceAccount, so a failed deployment leaves nothing behind.
- `--logtostderr` is removed in whichever form it appears, with one or two dashes and with or
  without a value, from both `command` and `args`. The arguments are left untouched when it is
  absent, so the step does not rewrite `null` into `[]`.
- `svcwatcher` is written twice: once with the all-at-once strategy and the new image, and once more
  after it is ready, with the strategy taken from the snapshot. A strategy change alone starts no
  rollout, so the second write costs nothing.

### Step 12: `install-cni-binaries`

The upstream `danm-cni` DaemonSet is not used. It is outdated, it is not what real deployments run,
and its entrypoint also writes CNI configuration files, which this migration must not do: the
4.3 and 4.4 `00-danm.conf` are byte-identical.

Instead `dma` creates a short-lived **copier DaemonSet** running the `dma` image itself, mounting
exactly one hostPath, `/opt/cni/bin`. There is no `/etc/cni/net.d` mount.

**NADs of tagged networks.** When step 1 found CNI config tags, the step first reads the files again
from the `dma` Pod's mount, applies the checks of section 4.7 again, and creates one NAD per distinct tagged reference, annotated `danm.io/cni-config-only`, as described in
section 4.8. Any finding fails the step before a NAD is created or a binary copied. The NADs created
or found identical are recorded in the step's state record by namespace and name, before the first
one is created. This happens before the canary, since the canary is the first 4.4 CNI ADD, and the
4.4 CNI of a tagged network reads its NAD, not its file.

Per node the copier:

1. backs up the existing `danm` and `fakeipam` to `danm.dma-bak-<planID>` and
   `fakeipam.dma-bak-<planID>`
2. writes the new binaries to `_danm` and `_fakeipam`, then atomically renames them into place, so
   a half-written binary is never executable
3. writes a marker file that its readiness probe checks
4. sleeps

`dma` waits for `numberReady == desiredNumberScheduled`, then deletes the DaemonSet.

Pod spec: no `hostNetwork`, no `privileged`, `readOnlyRootFilesystem`, every capability dropped, one
hostPath mount. The container runs as uid 0, which is what owns `/opt/cni/bin`; nothing is written
outside the two mounts, the payload is read from the image's read-only root, and no capability is
needed to write a root owned directory as root.

**Canary.** The copy itself does not disturb running Pods, since the binary is only invoked on CNI
ADD and DEL, but a bad binary would break new Pod creation fleet-wide. So the step first copies to a
single node using a Job pinned by `nodeName`, creates a canary Pod on a migrated network on that
node, asserts it receives an IP from the new-group object's pool, and deletes it. Only then does the
copier DaemonSet roll across the remaining nodes. `--no-canary` skips this.

Rollback runs the same copier in restore mode, renaming each `.dma-bak-<planID>` back over the live
name. Keeping the backup node-local avoids ever having to store binaries in cluster state. Only once
every node runs the 4.3 binary again, which reads the files, does it delete the recorded NADs.

Implementation notes:

- The copier is the `dma` image running `dma cni install` or `dma cni restore`, hidden subcommands
  like `dma shim serve`. The node side is a plain file copy: it backs up only when no backup of this
  plan exists yet, so a second run never replaces the 4.3 backup with the 4.4 binary; it writes
  through `_<name>` and renames; and it writes the marker the readiness probe reads from an
  `emptyDir`, not onto the host.
- The copier objects are deleted before a run starts and after it finishes, so a leftover from an
  interrupted run never serves as the result of the next one. A copier which does not become ready
  is left in place with a warning, for the operator to inspect.
- The canary is the same copier as a `Job` pinned with `nodeName`, followed by a Pod on that node
  annotated with `danm.io/interfaces` for one new-group network with an IPv4 allocation. The step
  waits for the Pod to run, then asserts that a new-group `DanmEp` of that Pod and network carries an
  address; the Pod is deleted either way. A cluster whose new group holds no such network fails the
  step, naming `--no-canary` as the way past it.
- The canary node is the first ready, schedulable node of the cluster, and the canary Pod runs in the
  namespace of the network it attaches to. It carries no priority class, since the Priority admission
  plugin allows a `system-` class only in `kube-system`, and that namespace is not where a tenant
  network lives. The copier and its canary Job do run in `kube-system`, and keep
  `system-node-critical`.
- `Detect` reads the state record rather than the nodes, since node files are not visible through the
  API: `Done` once the step recorded the installation and no copier object is left, `Partial` while a
  copier or canary object exists, `NotStarted` otherwise.
- `--binary-image` names the image the copier runs, for the case where the binaries are not in the
  `dma` image; otherwise the copier runs the assistant's own image, resolved as the shim's is.
- The canary network is still any new-group network with an IPv4 allocation; a tagged one exercises
  its NAD as well.
- `Detect` additionally requires every recorded NAD to exist with the annotation and the config it
  was created with.

### Step 13: `resync-and-verify`

Reconciles every object whose old-group content has drifted from its new-group copy since steps 6
and 7, since 4.3 was still allocating IPs during the window. Then asserts cluster-wide health
through the API: all new-group components Ready, and `netwatcher` serving the expected API set. The
node side is not re-checked here; step 12 installed the binaries and step 14 gates on its record.

The 4.4 webhook is live by now, so the shape of every write matters (section 2.5):

- **Networks**: only the IPAM fields are written: `alloc`, `alloc6`, `Pool.LastIp` and
  `Pool6.LastIp`. Such an UPDATE always takes the webhook's fast path, even when the old object's
  spec drifted in other fields as well, so allocation state can never be blocked by validation.
- **TenantConfig**: only the `alloc` bitmask of each `HostDevices` entry is written, resized for
  `vxlan` entries exactly as in step 6. This UPDATE is fully validated, which passes once step 1's
  VLAN range check has passed.
- **DanmEps**: synchronised in full, creates and deletes included, with labels computed as in
  step 7. The webhook does not cover them. A `DanmEp` created in the old group after step 9 gets
  `RipRefs` only when it carries a `shared-` tag naming a ReservedIP created by step 9 with the same
  network and address. Any other tag added after step 9 is reported, not replicated: the 4.4
  webhook now refuses to create a ReservedIP for an address in use.
- **Pods**: any Pod still carrying only `danm.k8s.io/interfaces` is patched exactly as in step 5,
  and the ReservedIP rewrite of step 9 is re-applied to every marked Pod. Neither is expected to
  change anything, but this covers a Pod admitted while the shim was briefly unavailable or its
  ReservedIP cache was not synced.

Drift is detected by applying the full step 6 transformation to the current old-group object and
comparing the result to the new-group copy, ignoring IPAM fields. Re-applying the transformation
means a tagged MTU never reads as drift, so the resync can never trip `validateMtuChange` by
appearing to lower an MTU to 0.

Non-IPAM changes are not applied. The step reports them, without failing, as the changes lost
according to the warning of step 6: network and `TenantConfig` objects whose spec drifted outside
IPAM fields, and objects created in or deleted from the old group after step 6. The operator applies
whatever is still wanted to the new group by hand.

Drift is a difference, not a direction, so a change made to the new-group copy through the 4.4
webhook is reported the same way, and left in place. This includes a `cniConfig` added to a copy after
step 10, and a `cniConfig` or CNI config tag added to an old-group network after step 6 is reported
rather than carried over, like any other non-IPAM change. A tagged network whose tag is unchanged
never reads as drift, since the transformation sets the same reference again.

Implementation notes:

- The step is one `Execute` of two halves: the resync first, the verification after it. A resync
  problem fails the step before anything is verified, since a cluster which did not reconcile is not
  a cluster worth declaring healthy.
- Every write is conditional on a difference. An object whose transformed old-group form already
  matches its copy is left untouched, nothing is deleted and recreated, and a second run of the step
  writes nothing at all. This keeps the resync out of the way of the 4.4 webhook, and keeps it from
  bumping the resource version of objects `netwatcher` is watching.
- Drift is computed with the step 6 and step 7 transformations themselves, not with a second copy of
  their rules: the current old-group object is pruned and transformed exactly as it was then, and the
  result is compared to the live new-group copy. Networks and `TenantConfig`s are compared with
  `networksMatch` and `tenantConfigsMatch` with their IPAM fields blanked, so only non-IPAM drift is
  reported; the IPAM fields themselves are compared separately and written when they differ.
- A network's IPAM write is a read-modify-write of the live new-group object: the step reads it,
  sets `alloc`, `alloc6`, `Pool.LastIp` and `Pool6.LastIp` from the transformed old object, and
  UPDATEs. Nothing else of the spec is touched, so the write takes the webhook's fast path whenever
  an allocation bitmask changed. The rare write in which only a `LastIp` drifted is fully validated
  instead, which passes, as the object differs from the stored one in that field alone.
- The `TenantConfig` write is the same shape: only the `alloc` of each `HostDevices` entry is
  replaced, resized for `vxlan` entries by the step 6 `copiedVniAlloc`. An entry which the new-group
  copy does not have is non-IPAM drift, reported rather than added.
- `DanmEp`s are reconciled in full against the step 7 transformation: a missing copy is created, a
  drifted copy is updated, and a copy whose old-group original is gone is deleted. Only a copy is
  ever deleted: step 7 and this step stamp every endpoint they write with `dma.danm.io/copied`, and
  an endpoint without that annotation belongs to a Pod the 4.4 CNI created after step 12, which has
  no old-group original and must survive the resync. The
  `reservedIpRefs` of an existing copy are kept as step 9 wrote them, since the transformation
  strips the field; the labels are recomputed from the refs which survive, as in step 7. A field the
  4.4 schema does not know is pruned with a warning rather than failing the step, unlike in step 6:
  an endpoint missing from the new group costs its Pod the networking the migration exists to keep.
- A `DanmEp` created in the old group after step 9 gets `RipRefs` only from a `shared-` tag which
  names a ReservedIP that step 9 recorded, whose network matches the endpoint's network and whose
  address list holds the endpoint's address of that family. Every other tag added after step 9, and
  every `shared-` tag which matches nothing recorded, is reported and left alone: the 4.4 webhook
  refuses to create a ReservedIP for an address already in use, so the assistant cannot replicate it
  any more.
- Pods are re-patched exactly as in step 5, and the ReservedIP rewrite of step 9 is re-applied by
  calling `rewriteMarkedPods`. Both are expected to report zero changes.
- The verification has two parts, both of them API reads. Every workload the plan knows about, the
  annotation shim included, is checked with the `workloadHealth` of step 1, and an unhealthy one
  fails the step. The new-group CRDs of the detected mode must all exist and be `Established`, and
  every `netwatcher` Pod must have started after the newest of them was created: a `netwatcher`
  older than the CRDs discovered only the old group and has to be restarted. Since 4.4 `netwatcher`
  refuses to start on a partial production API set, a ready Pod which started after the CRDs proves
  it serves the expected set.
- Nothing node-local is verified. The binaries are not visible through the API, step 12 installed
  them on every node it found and recorded that, and step 14 gates on that record before it deletes
  anything. Running a DaemonSet over the fleet to re-read files is not work this step owes, and a
  node which joined after step 12 is a gap step 12 closes by being run again.
- `Detect` reads the record of this step out of the plan record directly rather than through the
  handle, which only serves the step the runner is currently running, and the runner detects before
  it begins one: `Done` once the step recorded a successful run, `NotStarted` otherwise. It deliberately does not scan the two groups for drift, which a step this late is
  executed again for anyway, and which `Detect` has to stay cheap enough not to do on every
  `dma status`.
- `Rollback` has nothing of its own to undo: the allocation state this step wrote lives in the copies
  which rolling back steps 6 and 7 deletes. It drops the record, so the step reads as `NotStarted`
  again.

### Step 14: `remove-old-api`

Runs in this order:

1. removes the old webhook configuration, so no 4.3 admission logic, such as VNI freeing on network
   DELETE, can fire on the objects about to disappear. The annotation shim stays; see step 4
2. deletes the old-group CRDs belonging to the detected mode by exact name, which cascades to all
   old-group objects, along with the old RBAC
3. removes `danm.k8s.io/interfaces` from the templates of the components rolled in step 11, leaving
   `danm.io/interfaces` in place; this restarts them, which is safe now that every node runs the 4.4
   binary
4. removes the node-local `.dma-bak-<planID>` files via one final copier run

When step 1 recorded an acceptance of pruned fields, the confirmation prompt states how many objects
lose fields for good, since the old-group objects deleted here are their last copy (section 5.9).

When step 12 created NADs for tagged networks, the step reports, without acting on them, the node
files `<NetworkID>.conf` 4.4 no longer reads, for the operator to remove.

**Irreversible.** Requires the plan ID as its typed confirmation token, and refuses to run unless
steps 1 to 13 are all `Done`, every node reports the new binary installed, no Pod carries only the
old annotation, and no template of a component rolled in step 11 carries only the old key. A node
still running a 4.3 `danm` binary reads `danm.k8s.io`; deleting that group would take its Pod
networking down completely, and that is exactly the failure cleanup must not be able to cause.

CRDs are deleted only by exact name, from the detected mode's list, never by group. A stray CRD from
the other mode is left in place and reported rather than silently dropped, and any other CRD in the
`danm.k8s.io` group, such as `danmnetworkpolicies.danm.k8s.io`, is never touched.

Implementation notes:

- The runner already enforces most of the gate: an irreversible step demands the plan ID as its
  confirmation token, refuses to run while any earlier step is not `Done` even with `--force`, and
  never rolls back. `Rollback` therefore only returns an error saying so. What the step checks for
  itself is the state no earlier `Detect` covers: that step 12 recorded the CNI installation, that
  no Pod carries only `danm.k8s.io/interfaces`, and that no template of a component rolled in step
  11 does either. Each failing check names its objects, and none of them is relaxed by `--force`.
- `Warnings` states what is about to be destroyed: the CRDs by name, the number of objects in them,
  and, when step 1 recorded an acceptance of pruned fields, how many objects lose fields for good
  (section 5.9), since the old-group copy deleted here is the last one holding them.
- The webhook sweep deletes every `MutatingWebhookConfiguration` and `ValidatingWebhookConfiguration`
  whose rules all name the old group, except the one step 10 recorded: that object is the 4.4
  configuration now, under whatever name the 4.3 installation gave it. Normally there is nothing
  left to delete, since step 10 repointed the one configuration it found; the sweep exists for the
  cluster where step 10 had several candidates and repointed the one named `danm-webhook-config`,
  leaving the others scoped to `danm.k8s.io`. A configuration whose rules name both groups is
  reported and left in place, as deleting it would take 4.4 validation down with it. The annotation
  shim's own configuration is never a candidate: its rules are on Pods.
- The CRDs are deleted by the exact names of the detected mode, `<plural>.danm.k8s.io`, through the
  same `apiKind` list the rest of the plan uses. A CRD of the other mode, or any other CRD of the
  group, is read, reported and left alone. The deletion cascades to every object in those CRDs, which
  is the destructive part of the step, and the step waits until the CRDs are gone before it goes on.
- The old RBAC is discovered, since its names belong to the 4.3 deployment rather than to `dma`: a
  ClusterRole is deleted only when it has rules and every one of them names the old group and no
  other API group, together with the ClusterRoleBindings which reference it. A role which also
  grants something else, including one granting both groups, is reported and left, and the
  `danm:<component>-4.4` roles of step 3 are never candidates. The subjects step 3 recorded keep
  their 4.4 roles, so nothing a component needs is withdrawn.
- The templates of the components rolled in step 11 lose `danm.k8s.io/interfaces` from their Pod
  template, leaving `danm.io/interfaces` as step 11 wrote it. This restarts those Pods, which is
  what the gate on the node binaries is for. A component which is not deployed, or whose template
  never carried the old key, is skipped.
- The node-local backups are removed by one final copier run in a third mode, `dma cni cleanup`,
  which deletes `<binary>.dma-bak-<planID>` and writes the same readiness marker. It reuses the step
  12 DaemonSet, its waiting and its cleanup, including leaving a copier which never becomes ready in
  place with a warning. It runs last, so a cluster where the copier cannot run still has its API
  group removed; the step fails naming what is left, and running it again retries only the backups,
  every earlier part being a no-op by then.
- `Detect`: `Done` once no old-group CRD of the detected mode exists and no rolled template carries
  only the old key, `NotStarted` while every one of those CRDs is still installed, `Partial` in
  between, which is also what an interrupted run reads as.

## 8. Deployment

`integration/manifests/dma/dma.yaml` provides the Pod, ServiceAccount, ClusterRole and
ClusterRoleBinding. The ClusterRole needs:

- `apiextensions.k8s.io` CustomResourceDefinitions: full access
- `danm.k8s.io` and `danm.io` all resources: full access
- `apps` DaemonSets and Deployments: get, list, patch, create, delete
- `apps` StatefulSets and ReplicaSets, `batch` CronJobs: get, list, for `dma shim status`
- `admissionregistration.k8s.io` Mutating and Validating webhook configurations: full access
- `rbac.authorization.k8s.io` ClusterRoles and ClusterRoleBindings: full access
- core ConfigMaps in `kube-system`: full access, for state and config
- core Pods, Nodes, Services, Secrets: get, list, patch, and create and delete for Pods, for the
  canary and the copier
- core Services, Secrets and ServiceAccounts: create, update and delete, for the annotation shim
- `batch` Jobs: create, get, list, delete, for the canary copier and `dma shim status`
- `k8s.cni.cncf.io` NetworkAttachmentDefinitions: get, create, update and delete, for the NADs of
  tagged networks (step 12) and the NAD release of step 6's rollback
- core Namespaces: get, for the namespace check of the CNI config tag

The Pod has one host mount: the node's CNI config directory, `/etc/cni/net.d` by default, read-only
at `/host/cni/net.d`, from which it reads the static delegate configs of tagged networks (section
4.7). The copier DaemonSet it creates carries the `/opt/cni/bin` mount. It exposes its own name and namespace through the downward API as `DMA_POD_NAME` and
`DMA_POD_NAMESPACE`, from which `dma` finds its own image for the annotation shim.

The operator runs subcommands with `kubectl exec`. The Pod is scheduled onto a control plane node
with the tolerations and the `system-cluster-critical` class of the DANM components, keeps a
read-only root filesystem with every capability dropped, and stays alive in a sleep loop, since the
assistant is driven command by command rather than running a loop of its own. The image reference in
the manifest is a placeholder for the one `build_dma.sh` produced.

## 9. Build

A `dma` target is added to `scm/build/Dockerfile`, building `cmd/dma` from this repository and
`cmd/danm` plus `cmd/fakeipam` from the pinned `github.com/danm-cni/danm` module into
`/payload/4.4/`. `build_dma.sh` at the repository root follows the pattern of `build_policer.sh`.

The target has its own builder stage running `scm/build/build_payload.sh`, which builds the
assistant and then the payload. The payload is built in a throwaway module which `go get`s the
version `go list -m` reports for `github.com/danm-cni/danm`, because the command packages of DANM are
not dependencies of this repository: they are neither vendored by `scm/build/build.sh` nor recorded
in its `go.sum`, so building them from this module would mean editing both. The release directory is
`PAYLOAD_RELEASE`, defaulting to `4.4`, which is what a future plan overrides to add its own payload.

The image keeps its default root user. The annotation shim's Deployment pins the unprivileged 65532
itself, and the CNI copier of step 12 needs uid 0 to write `/opt/cni/bin`.

## 10. Open items for future plans

- Adding a plan means adding a `pkg/dma/plans/<id>/` package and, if it rolls different binaries, a
  payload directory in the image. No engine change.
- A future plan that migrates between two versions of the same API group could use a conversion
  webhook rather than the copy approach; the `Step` interface does not constrain this.
- Multi-architecture `dma` images are not addressed by the first plan beyond the preflight check.

## Appendix A: Implementation context

Facts established while this design was written that are not derivable from the `danm-utils`
repository alone. An implementer starting from a clean context needs these.

### A.1 Source of truth for DANM versions

A local clone of the DANM project exists at `/home/levo/work/danm`.

- 4.3 is the `v4.3.0` tag.
- 4.4 is the `master` branch HEAD, at the time of writing commit `7320be4` ("Adding new cniConfig
  Option to Network API").

Every delta documented in section 2 was derived by diffing those two revisions. The Go module cache
contains only the single pinned commit, so the clone is required to inspect 4.3 at all.

### A.2 The `go.mod` pin follows the 4.4 baseline

`danm-utils/go.mod` pins the 4.4 baseline of A.1:

```
github.com/danm-cni/danm v0.0.0-20261130145311-7320be4558bb
```

It contains the ReservedIP API, the `GarbageCollectIps` based freeing `cleaner` depends on, the
netwatcher and svcwatcher refactors, the October 2026 security updates, the `danm.io` ReservedIP
label fix, the label based `isAddressShared`, and the `cniConfig` option. Neither the embedded CRDs
nor the payload binaries need CRD field selectors any more.

The `cniConfig` commit raised DANM's `go` directive to `1.27.4`, so this repository's `go.mod` moves
to at least `go 1.27.4` with the bump, and the `golang:1.27` builder image of `scm/build/Dockerfile`
must provide 1.27.4 or newer. Moving to it refreshes, from the same commit, the embedded CRDs (the
`cniConfig` schema), the `cni` and `webhook` ClusterRoles (the NAD rules and `danmnets`), and the
embedded webhook configuration (`sideEffects: NoneOnDryRun` on `danm-netvalidation.danm.io`).

The `/payload/4.4` binaries are built from the pinned module (section 5.7), and the embedded CRDs are
copied from the same commit (A.3), so a stale pin ships a stale CNI binary and stale schemas. **Bump
`go.mod` and refresh the embedded CRDs together whenever the 4.4 baseline in A.1 moves.** A unit test
of the plan fails if an embedded CRD declares `selectableFields` again.

### A.3 Where the embedded artifacts come from

`dma` embeds manifests taken from the DANM clone at 4.4, and from this repository for `cleaner`:

| Artifact | Source path |
| --- | --- |
| New CRDs, lightweight | DANM `integration/crds/lightweight/{DanmEp,DanmNet}.yaml` |
| New CRDs, production | DANM `integration/crds/production/{DanmEp,TenantNetwork,ClusterNetwork,TenantConfig,ReservedIP}.yaml` |
| CNI ClusterRole | DANM `integration/cni_config/danm_rbac.yaml` |
| Webhook Deployment and configuration | DANM `integration/manifests/webhook/webhook.yaml` |
| Webhook configuration, embedded | `pkg/dma/plans/v43to44/manifests/webhook/webhookconfiguration.yaml` |
| netwatcher RBAC and template | DANM `integration/manifests/netwatcher/{0netwatcher_rbac,netwatcher_ds}.yaml` |
| svcwatcher RBAC and template | DANM `integration/manifests/svcwatcher/{0svcwatcher_rbac,svcwatcher_ds}.yaml` |
| cleaner RBAC and template | danm-utils `integration/manifests/cleaner/cleaner.yaml` |
| NAD CRD | the Network Plumbing Working Group `NetworkAttachmentDefinition` CRD, `k8s.cni.cncf.io/v1` |

The CRDs are embedded verbatim under `pkg/dma/plans/v43to44/manifests/crds/<mode>/`. Step 1 reads
their schemas for its pruning check, step 2 applies them.

The ClusterRole document of each RBAC source is embedded under
`pkg/dma/plans/v43to44/manifests/rbac/<component>.yaml`, the component being `cni`, `webhook`,
`netwatcher`, `svcwatcher` or `cleaner`, verbatim except for its metadata: the name is the
`danm:<component>-4.4` name of step 3, and the upstream `kubernetes.io/bootstrapping` labels are
dropped. Step 3 takes only the rules, and refuses a file whose name does not match; bindings are its
own.

The `.yaml.tmpl` variants use `confd`-style `getenv` interpolation for the image reference. `dma`
resolves images itself (section 5.6) and so embeds the plain `.yaml` forms, patching the image
field programmatically rather than templating. Steps 10 and 11 patch the live workloads and never
replace them, so the upstream templates are the reference for the fields they change.

Those fields live in one embedded document per component, under
`pkg/dma/plans/v43to44/manifests/components/<component>.yaml`, each carrying the component's
ServiceAccount and its DaemonSet or Deployment. They are the uniform 4.4 form rather than a verbatim
copy: every component carries the `NoSchedule` and `NoExecute` tolerations, a
`terminationGracePeriodSeconds` and a priority class, `system-node-critical` for the `netwatcher`
node agent and `system-cluster-critical` for the rest, and the three control plane components select
`node-role.kubernetes.io/control-plane` rather than the `node-role.kubernetes.io/master` label
kubeadm stopped setting in Kubernetes 1.24. Steps 10 and 11 write the scheduling fields of these
documents onto the live workloads, and step 11 creates the whole document when it deploys an absent
optional component, at the configured name and namespace and with the resolved image. The `cleaner`
manifest of this repository carries the same fixes, being the source the embedded copy is taken
from.

The copier DaemonSet, canary Job and canary Pod of step 12 have no upstream source either; they are embedded under `pkg/dma/plans/v43to44/manifests/cni/`, and the upstream `danm-cni` DaemonSet is
deliberately not used, for the reasons in step 12.

The annotation shim's objects have no upstream source, `dma` defines them. They are embedded under
`pkg/dma/plans/v43to44/manifests/shim/` as the templates step 4 renders, described there.

The 4.3 equivalents of the same files, from the `v4.3.0` tag, are what step 14 must delete and what
rollback of steps 3, 10 and 11 must restore.

### A.4 Other `danm.k8s.io` CRDs are out of scope

A cluster may hold CRDs in the `danm.k8s.io` group that are not part of DANM core, such as
`danmnetworkpolicies.danm.k8s.io`. `dma` must not touch them, which is why step 14 deletes CRDs only
by exact name from the detected mode's list, never by group.

### A.5 Dependencies to add

- `github.com/spf13/cobra` as a direct dependency. `github.com/spf13/pflag` is already present as
  an indirect one.
- Building `danm` and `fakeipam` into the image requires those `main` packages from the pinned
  `github.com/danm-cni/danm` module. The repository already uses the `hack/tools.go` pattern for
  build-only dependencies.

### A.6 Repository conventions to follow

- Binaries live in `cmd/<name>/<name>.go` as thin mains; logic lives in `pkg/<name>/`.
- Each binary has a root-level `build_<name>.sh`; `build_policer.sh` is the better template, as it
  handles `LATEST_TAG` and `COMMIT_HASH` ldflags injection.
- Images are built as named targets in `scm/build/Dockerfile`.
- Deployment manifests live in `integration/manifests/<name>/`.
- Existing mains use the standard library `flag` package and inject `version` and `commitHash` via
  ldflags. `dma` uses cobra instead, but should keep the same version-injection convention.

### A.7 Decisions already settled

Recorded here so they are not relitigated:

- Annotation shim, not workload template rewriting (step 4, with the reasoning in that section).
- Existing Pods are annotated in place (step 5), not restarted; annotating a live Pod does not
  restart it.
- Addresses become ReservedIPs only when the operator tags their old-group `DanmEp`, and the tag's
  value names the ReservedIP (step 9). `dma` creates them before the 4.4 webhook goes live, since
  the webhook refuses an address already in use. Workload templates are not changed to reference
  them; Pod annotations are, through the ReservedIP rewrite shared by the shim and the Pod patching
  (step 4).
- No per-object backups; convert steps copy rather than move, so old objects are their own backup.
  Workload specs patched in place are still snapshotted.
- `spf13/cobra` for subcommands.
- State in a ConfigMap, with `Detect` authoritative over stored state on conflict.
- Rollback is strict LIFO, most-recently-executed step only.
- Confirmation is a typed token: step name normally, plan ID for irreversible cleanup.
- Preflight hard-fails on an untagged IPVLAN network, overridable with `--accept-default-mtu`.
- `cleaner` is part of the migration and is rolled in step 11. `policer` is not part of DANM 4.3 and is
  out of scope.
- Components rolled in step 11 keep their interfaces annotation unchanged apart from the key: step 11
  adds `danm.io/interfaces` next to `danm.k8s.io/interfaces`, step 14 removes the old key.
- `svcwatcher` is rolled all at once, never mixing 4.3 and 4.4 replicas.
- TenantConfig `alloc` bitmasks are resized to 100001 bits for `vxlan` entries only; `vlan` entries
  keep their 4.3 size. Preflight hard-fails on a `vlan` `vniRange` above 4094.
- No Kubernetes version or API availability check at all: 4.4 finds the users of a ReservedIP
  through `DanmEp` labels, not CRD field selectors, and the `apiextensions.k8s.io/v1` and
  `admissionregistration.k8s.io/v1` APIs it needs have been GA since Kubernetes 1.16.
- Neither API group is locked during the migration. Non-IPAM changes made to the old group after
  step 6 are lost; step 6 warns about this, and step 13 reports the changes it dropped.
- Step 14 removes the old webhook configuration before deleting the old CRDs. The annotation shim
  stays after the plan completes, and is removed with `dma shim remove` once no workload template
  carries only the old key.
- Component workloads are tailorable by `<Kind>/<namespace>/<name>` reference, through a
  `workload_<component>` key in `dma-config` or the `--workload` flag, with the plan's manifest names
  as defaults (section 5.8). Every component may be a DaemonSet or a Deployment. Which components are
  required is fixed by the plan. References are resolved once by step 1 and read from state afterwards.
- `dma` never labels or otherwise marks the objects it creates, and never checks who created an
  object. Steps find their objects by name, or by what they recorded in state.
- Step 3 adds separate ClusterRoles and ClusterRoleBindings named `danm:<component>-4.4`, one per
  component, carrying the full 4.4 rules, bound to the ServiceAccounts of the recorded workloads and
  to the CNI identity named by `--cni-subject` or `cni_subject`, which has no default. `dma` never reads `00-danm.conf` or kubeconfig files; the only node files it reads are the static delegate configs of tagged networks (section 4.7). The 4.3 RBAC
  is never patched.
- Preflight hard-fails on any field the 4.4 schema would prune, overridable with
  `--accept-pruned-fields`. The acceptance is all or nothing, recorded in state by step 1, applies to
  every later copy and resync, and is not implied by `--force` (section 5.9).
- A migrated network gets `Options.cniConfig` only from the `dma.danm.io/cni-config` tag (section
  4.6); a `cniConfig` already on a source network fails steps 1 and 6, with no override. The tagged
  network's node file is read from the `dma` Pod's own node, assuming uniform hosts. Step 6 sets
  the reference, step 12 creates the NADs, never earlier, because 4.3 netwatcher would handle them
  as networks. Rollback of step 6 removes the `danm.io/cni-config-only` annotation from every NAD a
  deleted new-group network referenced.
- A missing NAD API is not a preflight failure when networks are tagged: step 2 installs the embedded
  NAD CRD, and its rollback removes it only when it installed it and it is empty.
