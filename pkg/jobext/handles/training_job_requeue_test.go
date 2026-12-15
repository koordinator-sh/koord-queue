package handles

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	queuev1 "github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	trainingv1 "github.com/kubeflow/training-operator/pkg/apis/kubeflow.org/v1"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestTrainingJobRequeueCondition(t *testing.T) {
	for _, job := range []framework.GenericJob{&PytorchJob{}, &TfJob{}, &mpiJob{}} {
		t.Run(fmt.Sprintf("%T", job), func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			obj := job.Object()
			g.Expect(json.Unmarshal([]byte(`{"metadata":{"namespace":"edge","name":"ki"},"status":{
				"startTime":"2026-11-01T00:00:00Z","lastReconcileTime":"2026-11-01T00:00:07Z",
				"replicaStatuses":{"Worker":{"active":1,"failed":1}},
				"conditions":[{"type":"Created","status":"True","reason":"TrainingOperator"},
					{"type":"Queuing","status":"False"},{"type":"Running","status":"False","reason":"WaitingForPod"}]
			}}`), obj)).To(Succeed())
			scheme := runtime.NewScheme()
			scheme.AddKnownTypeWithName(job.GVK(), obj)
			cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(obj).WithObjects(obj).Build()
			get := func() client.Object {
				t.Helper()
				current := job.Object()
				g.Expect(cli.Get(ctx, client.ObjectKeyFromObject(obj), current)).To(Succeed())
				return current
			}
			status := func() trainingv1.JobStatus {
				t.Helper()
				raw, err := json.Marshal(get())
				g.Expect(err).NotTo(HaveOccurred())
				var state struct{ Status trainingv1.JobStatus }
				g.Expect(json.Unmarshal(raw, &state)).To(Succeed())
				return state.Status
			}
			isQueuing := func(c trainingv1.JobCondition) bool { return c.Type == "Queuing" }
			wantOther := status()
			wantOther.Conditions = slices.DeleteFunc(wantOther.Conditions, isQueuing)
			check := func(want corev1.ConditionStatus) {
				t.Helper()
				got := status()
				i := slices.IndexFunc(got.Conditions, isQueuing)
				g.Expect(i).To(BeNumerically(">=", 0))
				g.Expect(got.Conditions[i].Status).To(Equal(want))
				g.Expect(i == len(got.Conditions)-1).To(Equal(want == corev1.ConditionTrue), "the CRD displays the last condition as State")
				got.Conditions = slices.Delete(got.Conditions, i, i+1)
				g.Expect(got).To(Equal(wantOther), "only the Queuing condition may change")
			}

			ext := framework.NewGenericJobExtensionWithJob(job, nil).(framework.RequeueJobExtension)
			qu := &queuev1.QueueUnit{}
			qu.Status.Phase, qu.Status.BackoffReason = queuev1.Backoff, queuev1.BackoffReasonAdmissionCheckFailed
			before := get()
			g.Expect(ext.OnQueueUnitBackoffTimeout(ctx, before, qu, cli)).To(Succeed())
			g.Expect(get().GetResourceVersion()).To(Equal(before.GetResourceVersion()))

			qu.Status.BackoffReason = queuev1.BackoffReasonStartupTimeout
			g.Expect(ext.OnQueueUnitBackoffTimeout(ctx, get(), qu, cli)).To(Succeed())
			check(corev1.ConditionTrue)
			queued := get()
			g.Expect(ext.OnQueueUnitBackoffTimeout(ctx, queued, qu, cli)).To(Succeed())
			g.Expect(get().GetResourceVersion()).To(Equal(queued.GetResourceVersion()))
			g.Expect(job.Resume(ctx, get(), cli)).To(Succeed())
			check(corev1.ConditionFalse)

			// The operator adds another condition after the controller reads the Job for requeue.
			stale := get()
			checkpoint := trainingv1.JobCondition{Type: "CheckpointSaved", Status: corev1.ConditionTrue}
			conditions := append(status().Conditions, checkpoint)
			raw, err := json.Marshal(map[string]any{"status": map[string]any{"conditions": conditions}})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(cli.Status().Patch(ctx, get(), client.RawPatch(types.MergePatchType, raw))).To(Succeed())
			wantOther.Conditions = append(wantOther.Conditions, checkpoint)
			g.Expect(apierrors.IsConflict(ext.OnQueueUnitBackoffTimeout(ctx, stale, qu, cli))).To(BeTrue())
			g.Expect(ext.OnQueueUnitBackoffTimeout(ctx, get(), qu, cli)).To(Succeed())
			check(corev1.ConditionTrue)
			g.Expect(job.Resume(ctx, get(), cli)).To(Succeed())
			check(corev1.ConditionFalse)

			g.Expect(job.Enqueue(ctx, get(), cli)).To(Succeed())
			check(corev1.ConditionTrue)
		})
	}
}
