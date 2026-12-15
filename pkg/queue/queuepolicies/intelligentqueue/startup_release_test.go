package intelligentqueue

import (
	"testing"

	"github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/test/fake"
)

func TestRunningUnitOutsideQueueReleasesQuota(t *testing.T) {
	handle := fake.NewFakeHandle(map[string]string{"edge/a": "gpu", "edge/b": "gpu"})
	q := NewIntelligentQueue("test", &v1alpha1.Queue{}, handle, nil, nil, nil).(*IntelligentQueue)
	t.Cleanup(q.Close)
	a := makeTestQueueUnit("edge", "a", 100)
	if _, err := q.AddQueueUnitInfo(a); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Next(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := q.AddUnschedulableIfNotPresent(t.Context(), a, false); err != nil {
		t.Fatal(err)
	}
	b := makeTestQueueUnit("edge", "b", 1).Unit
	b.Status.Phase = v1alpha1.Running
	b.Status.Admissions = []v1alpha1.Admission{{Name: "test-pod-set", Replicas: 1, Running: 1}}
	finished := b.DeepCopy()
	finished.Status.Phase, finished.Status.Admissions = v1alpha1.Succeed, nil
	if err := q.Update(b, finished); err != nil {
		t.Fatal(err)
	}
	if _, blocked := q.BlockedQuota.Load("gpu"); blocked || !q.ResetNextIdxFlag {
		t.Fatalf("B released quota outside the candidate list: quota blocked=%t, rewind=%t", blocked, q.ResetNextIdxFlag)
	}
	if next, err := q.Next(t.Context()); err != nil || next == nil || next.Name != a.Name {
		t.Fatalf("next candidate = %v, error = %v, want A", next, err)
	}
}
