package schedulingqueuev2

import (
	"reflect"
	"testing"
	"time"

	"github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/framework"
	"github.com/koordinator-sh/koord-queue/pkg/test/testutils"
	"github.com/koordinator-sh/koord-queue/pkg/test/testutils/queueunits"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestPreemptionRechecksVictimStartupBackoff(t *testing.T) {
	gpu := map[string]int64{"nvidia.com/gpu": 1}
	a := queueunits.MakeQueueUnit("a", "edge").Priority(100).PodSetSimple(gpu, 1).Phase(v1alpha1.Dequeued).QueueUnit()
	a.Status.Admissions = []v1alpha1.Admission{{Name: "default", Replicas: 1}}
	c := queueunits.MakeQueueUnit("c", "edge").Priority(200).PodSetSimple(gpu, 1).QueueUnit()
	backoff := a.DeepCopy()
	backoff.Status.Phase, backoff.Status.BackoffReason = v1alpha1.Backoff, v1alpha1.BackoffReasonStartupTimeout
	backoff.Status.LastUpdateTime = ptr.To(metav1.NewTime(time.Unix(100, 0)))
	handle := testutils.NewFakeFrameworkHandleWithQueueUnit(backoff)
	store := handle.QueueInformerFactory().Scheduling().V1alpha1().QueueUnits().Informer().GetStore()
	if err := store.Add(backoff); err != nil {
		t.Fatal(err)
	}
	// C selects its victim using the old candidate. The informer already knows A has timed out.
	q := &PriorityQueue{fw: handle, lessFunc: less, waitPodsRunning: true,
		assumed: map[string]struct{}{"edge/a": {}}, queueUnits: map[string]*framework.QueueUnitInfo{"edge/a": framework.NewQueueUnitInfo(a)}}
	if _, preempted := q.Reserve(t.Context(), framework.NewQueueUnitInfo(c)); !preempted {
		t.Fatal("C did not select A for preemption")
	}
	got, err := handle.QueueUnitClient().SchedulingV1alpha1().QueueUnits("edge").Get(t.Context(), "a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status, backoff.Status) {
		t.Fatalf("late preemption changed A's backoff: %+v", got.Status)
	}
}
