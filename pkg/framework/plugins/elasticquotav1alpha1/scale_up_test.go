package elasticquotav1alpha1

import (
	"context"
	"testing"

	api "github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/framework"
	"github.com/koordinator-sh/koord-queue/pkg/test/testutils/queueunits"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestScaleUpQuotaReservation(t *testing.T) {
	ctx := context.Background()
	cache := buildCache()
	cache.AddOrUpdateQuota(MakeElasticQuota("parent", "default").Max(map[string]int64{"cpu": 3}).Quota())
	cache.AddOrUpdateQuota(MakeElasticQuota("child", "default").Parent("parent").Max(map[string]int64{"cpu": 5}).Quota())
	eq := &ElasticQuota{cache: cache}
	unit := queueunits.MakeQueueUnit("rayjob", "default").PodSetSimple(map[string]int64{"cpu": 1}, 3).
		Resources(map[string]int64{"cpu": 3}).Labels(map[string]string{QuotaNameLabelKey: "child"}).QueueUnit()
	unit.Status.Phase = api.Running
	unit.Status.Admissions = []api.Admission{{Name: "default", Replicas: 1, Running: 1}}
	job := framework.NewQueueUnitInfo(unit)
	eq.AddAssignedJob(ctx, job)
	check := func(cpu int64) {
		t.Helper()
		for _, name := range []string{"child", "parent"} {
			require.Equal(t, cpu*1000, cache.GetElasticQuotaInfo4Test(name).Used[corev1.ResourceCPU])
		}
	}
	check(1)
	delta := map[string]framework.Admission{"default": {Name: "default", Replicas: 2}}
	tooLarge := map[string]framework.Admission{"default": {Name: "default", Replicas: 3}}
	require.Equal(t, framework.Unschedulable, eq.Filter(ctx, job, tooLarge).Code())
	require.Equal(t, framework.Success, eq.Filter(ctx, job, delta).Code())
	require.Equal(t, framework.Success, eq.Reserve(ctx, job, delta).Code())
	check(3)
	require.Equal(t, int64(1), job.Unit.Status.Admissions[0].Replicas)
	eq.Unreserve(ctx, job)
	check(1)
	require.False(t, cache.IsScheduling(unit.UID))
	require.Equal(t, framework.Success, eq.Reserve(ctx, job, delta).Code())
	updated := unit.DeepCopy()
	updated.Status.Admissions[0].Replicas = 3
	eq.DequeueComplete(ctx, framework.NewQueueUnitInfo(updated))
	check(3)
	eq.Remove(ctx, framework.NewQueueUnitInfo(updated))
	check(0)
}
