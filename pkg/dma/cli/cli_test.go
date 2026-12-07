package cli

import (
	"testing"

	"github.com/danm-cni/danm-utils/pkg/dma/engine"
	"github.com/danm-cni/danm-utils/pkg/dma/plans/v43to44"
)

type ownConfigPlan struct {
	engine.Plan
}

func (plan ownConfigPlan) Meta() engine.PlanMeta {
	meta := plan.Plan.Meta()
	meta.ID = "own-config-plan"
	meta.ConfigName = "own-config"
	return meta
}

func init() {
	engine.MustRegister(ownConfigPlan{Plan: v43to44.New()})
}

func TestPlanConfigName(t *testing.T) {
	flags := &globalFlags{configName: "dma-config"}
	if got := flags.planConfigName("own-config-plan"); got != "own-config" {
		t.Errorf("a plan with its own ConfigMap reads %s", got)
	}
	if got := flags.planConfigName(v43to44.PlanID); got != "dma-config" {
		t.Errorf("a plan without its own ConfigMap reads %s", got)
	}
	if got := flags.planConfigName(""); got != "dma-config" {
		t.Errorf("a command without a plan reads %s", got)
	}
	flags.configChanged = true
	flags.configName = "given"
	if got := flags.planConfigName("own-config-plan"); got != "given" {
		t.Errorf("--config-configmap does not win over the plan's own ConfigMap, %s is read", got)
	}
}
