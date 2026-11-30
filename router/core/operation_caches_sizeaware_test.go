package core

import (
	"testing"

	"github.com/wundergraph/cosmo/router/pkg/config"
	rmetric "github.com/wundergraph/cosmo/router/pkg/metric"
	"github.com/wundergraph/cosmo/router/pkg/mondaytweaks"
)

// TestOperationCaches_SizeAwareBudget asserts that buildOperationCaches applies the
// size-aware byte budget (ExecutionPlanCacheSize × PlanCacheSizeAwareBudgetPerSlotBytes)
// when SizeAwarePlanCache is on, and keeps the count-based MaxCost when it is off.
func TestOperationCaches_SizeAwareBudget(t *testing.T) {
	const (
		cacheSize  int64 = 2048
		budgetSlot int64 = 4096
	)

	prevFlag := mondaytweaks.SizeAwarePlanCache.Load()
	prevBudget := mondaytweaks.PlanCacheSizeAwareBudgetPerSlotBytes.Load()
	t.Cleanup(func() {
		mondaytweaks.SizeAwarePlanCache.Store(prevFlag)
		mondaytweaks.PlanCacheSizeAwareBudgetPerSlotBytes.Store(prevBudget)
	})

	mondaytweaks.PlanCacheSizeAwareBudgetPerSlotBytes.Store(budgetSlot)

	newServer := func() *graphServer {
		return &graphServer{
			Config: &Config{
				engineExecutionConfiguration: config.EngineExecutionConfiguration{
					ExecutionPlanCacheSize: cacheSize,
				},
				metricConfig: &rmetric.Config{},
			},
		}
	}

	t.Run("size-aware on: MaxCost is byte budget", func(t *testing.T) {
		mondaytweaks.SizeAwarePlanCache.Store(true)
		caches, _, err := buildOperationCaches(newServer())
		if err != nil {
			t.Fatalf("buildOperationCaches: %v", err)
		}
		t.Cleanup(caches.Close)
		want := cacheSize * budgetSlot
		if got := caches.Plan.MaxCost(); got != want {
			t.Fatalf("size-aware MaxCost: want %d, got %d", want, got)
		}
	})

	t.Run("size-aware off: MaxCost is entry count", func(t *testing.T) {
		mondaytweaks.SizeAwarePlanCache.Store(false)
		caches, _, err := buildOperationCaches(newServer())
		if err != nil {
			t.Fatalf("buildOperationCaches: %v", err)
		}
		t.Cleanup(caches.Close)
		if got := caches.Plan.MaxCost(); got != cacheSize {
			t.Fatalf("count-based MaxCost: want %d, got %d", cacheSize, got)
		}
	})
}
