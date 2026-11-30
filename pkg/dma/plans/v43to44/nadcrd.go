package v43to44

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/danm-cni/danm-utils/pkg/dma/cluster"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/yaml"
)

const (
	NadCrdName         = nadPlural + "." + NadGroup
	nadCrdInstalledKey = "nad-crd-installed"
)

//go:embed manifests/nad/NetworkAttachmentDefinition.yaml
var nadCrdManifest []byte

func nadCrd() (*apiextensionsv1.CustomResourceDefinition, error) {
	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := yaml.UnmarshalStrict(nadCrdManifest, crd); err != nil {
		return nil, fmt.Errorf("the embedded %s CRD is malformed: %w", nadKind, err)
	}
	if crd.Name != NadCrdName {
		return nil, fmt.Errorf("the embedded %s CRD is named %s instead of %s", nadKind, crd.Name, NadCrdName)
	}
	return crd, nil
}

func nadCrdRecorded(ctx context.Context, handle *cluster.Handle) (bool, error) {
	_, recorded, err := handle.LoadStepSnapshot(ctx, PlanID, installNewCrds{}.Meta().ID, nadCrdInstalledKey)
	return recorded, err
}

func nadCrdWanted(ctx context.Context, handle *cluster.Handle) (bool, error) {
	networks, err := sourceNetworks(ctx, handle)
	if err != nil || !anyCniConfigTag(networks) {
		return false, err
	}
	served, err := nadApiServed(handle)
	return !served, err
}

func installNadCrd(ctx context.Context, handle *cluster.Handle) error {
	wanted, err := nadCrdWanted(ctx, handle)
	if err != nil || !wanted {
		return err
	}
	crd, err := nadCrd()
	if err != nil {
		return err
	}
	if err := handle.SaveSnapshot(ctx, nadCrdInstalledKey, NadCrdName); err != nil {
		return err
	}
	_, err = handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, crd, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("cannot create CRD %s: %w", NadCrdName, err)
	}
	if err := waitForCrdEstablished(ctx, handle, NadCrdName); err != nil {
		return err
	}
	handle.Printf("Created CRD %s, as networks are tagged with %s and the cluster served no %s API.", NadCrdName, CniConfigTagKey, nadKind)
	return nil
}

func nadCrdEstablished(ctx context.Context, handle *cluster.Handle) (bool, error) {
	crd, err := handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, NadCrdName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cannot read CRD %s: %w", NadCrdName, err)
	}
	return crdCondition(crd, apiextensionsv1.Established), nil
}

func waitForCrdEstablished(ctx context.Context, handle *cluster.Handle, name string) error {
	err := wait.PollUntilContextTimeout(ctx, crdPollInterval, crdWaitTimeout, true, func(ctx context.Context) (bool, error) {
		crd, err := handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("cannot read CRD %s: %w", name, err)
		}
		if message := namesRejected(crd); message != "" {
			return false, fmt.Errorf("the names of CRD %s are not accepted: %s", name, message)
		}
		return crdCondition(crd, apiextensionsv1.Established), nil
	})
	if wait.Interrupted(err) {
		return fmt.Errorf("CRD %s is not established after %s", name, crdWaitTimeout)
	}
	return err
}

func verifyNadCrdEmpty(ctx context.Context, handle *cluster.Handle) error {
	recorded, err := nadCrdRecorded(ctx, handle)
	if err != nil || !recorded {
		return err
	}
	list, err := handle.Dynamic.Resource(nadResource).List(ctx, metav1.ListOptions{Limit: 1})
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot verify that CRD %s holds no objects: %w", NadCrdName, err)
	}
	if len(list.Items) > 0 {
		return fmt.Errorf("CRD %s, which step 2 installed, holds %ss, deleting it would delete them as well; delete them first", NadCrdName, nadKind)
	}
	return nil
}

func deleteNadCrd(ctx context.Context, handle *cluster.Handle) error {
	recorded, err := nadCrdRecorded(ctx, handle)
	if err != nil || !recorded {
		return err
	}
	err = handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Delete(ctx, NadCrdName, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot delete CRD %s: %w", NadCrdName, err)
	}
	handle.Printf("Deleted CRD %s.", NadCrdName)
	return wait.PollUntilContextTimeout(ctx, crdPollInterval, crdWaitTimeout, true, func(ctx context.Context) (bool, error) {
		_, err := handle.ApiExt.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, NadCrdName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}
