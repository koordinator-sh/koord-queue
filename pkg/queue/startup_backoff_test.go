package queue

import (
	"testing"
	"time"

	"github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	listers "github.com/koordinator-sh/koord-queue/pkg/client/listers/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/framework"
	"github.com/koordinator-sh/koord-queue/pkg/queue/queuepolicies"
	"github.com/koordinator-sh/koord-queue/pkg/test/fake"
	"github.com/koordinator-sh/koord-queue/pkg/test/testutils/queueunits"
	"github.com/koordinator-sh/koord-queue/pkg/utils"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

func TestStartupBackoffLetsLowerPriorityJobRun(t *testing.T) {
	for _, policy := range []string{queuepolicies.Priority, queuepolicies.Block, queuepolicies.Intelligent} {
		t.Run(policy, func(t *testing.T) {
			g := NewWithT(t)
			cr := queueunits.NewQueue("gpu").Policy(policy).Queue()
			cr.Annotations = map[string]string{"koord-queue/max-depth": "1"}
			store := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			handle := fake.NewFakeHandle(map[string]string{"edge/a": "gpu", "edge/b": "gpu"})
			lister := listers.NewQueueUnitLister(store)
			impl, err := CreateSchedulingQueue(cr.Name, policy, cr, handle, lister, nil)
			g.Expect(err).NotTo(HaveOccurred())
			q := &Queue{name: cr.Name, queueImpl: impl, queueUnitLister: lister,
				waitingForScheduling: map[types.UID]*framework.QueueUnitInfo{}, assumed: map[types.UID]struct{}{}}
			timer := time.AfterFunc(5*time.Second, impl.Close) // Unblock Next if a candidate is lost.
			defer timer.Stop()
			t.Cleanup(impl.Close)

			gpu := map[string]int64{"nvidia.com/gpu": 1}
			a := queueunits.MakeQueueUnit("a", "edge").Priority(100).PodSetSimple(gpu, 1).Phase(v1alpha1.Dequeued).QueueUnit()
			a.Status.Admissions = []v1alpha1.Admission{{Name: "default", Replicas: 1}}
			b := queueunits.MakeQueueUnit("b", "edge").Priority(1).PodSetSimple(gpu, 1).Phase(v1alpha1.Enqueued).QueueUnit()
			g.Expect(q.AddQueueUnitInfo(framework.NewQueueUnitInfo(a))).To(Succeed())
			g.Expect(q.AddQueueUnitInfo(framework.NewQueueUnitInfo(b))).To(Succeed())

			backoff := a.DeepCopy()
			backoff.Status.Phase, backoff.Status.BackoffReason = v1alpha1.Backoff, v1alpha1.BackoffReasonStartupTimeout
			g.Expect(store.Add(backoff)).To(Succeed())
			g.Expect(q.Update(a, backoff)).To(Succeed())
			released := backoff.DeepCopy()
			released.Status.Admissions = nil
			g.Expect(store.Update(released)).To(Succeed())
			g.Expect(q.Update(backoff, released)).To(Succeed())
			next, err := q.Next(t.Context())
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(next.Unit.Name).To(Equal(b.Name))

			err, _ = q.Reserve(t.Context(), a)
			g.Expect(err).To(MatchError(utils.ErrJobStartupBackoff))
			g.Expect(q.Preempt(t.Context(), framework.NewQueueUnitInfo(a))).To(MatchError(utils.ErrJobStartupBackoff))
			g.Expect(q.Delete(b)).To(Succeed())
			g.Expect(q.AddQueueUnitInfo(framework.NewQueueUnitInfo(a))).To(Succeed()) // stale informer replay
			g.Expect(q.List()).To(BeEmpty(), "idle GPU before A's deadline")
			g.Expect(q.WaitingForSchedulingLen()).To(BeZero())

			eligible := released.DeepCopy()
			eligible.Status.Phase = v1alpha1.Enqueued
			eligible.Status.BackoffReason = ""
			g.Expect(store.Update(eligible)).To(Succeed())
			g.Expect(q.Update(released, eligible)).To(Succeed())
			next, err = q.Next(t.Context())
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(next.Unit.Name).To(Equal(a.Name))
		})
	}
}
