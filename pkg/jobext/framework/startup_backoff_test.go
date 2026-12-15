package framework_test

import (
	"context"
	"testing"
	"time"

	queuev1 "github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/handles"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	queueutils "github.com/koordinator-sh/koord-queue/pkg/utils"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

func TestPendingJobRecordsStartupTimeout(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(queuev1.AddToScheme(scheme)).To(Succeed())
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "edge", Name: "ki",
		Annotations: map[string]string{"koord-queue/job-dequeue-timestamp": time.Now().String()}}}
	qu := &queuev1.QueueUnit{ObjectMeta: metav1.ObjectMeta{Namespace: job.Namespace, Name: job.Name}}
	qu.Spec.PodSets = []kueue.PodSet{{Name: job.Name, Count: 1}}
	qu.Status.Phase = queuev1.Dequeued
	qu.Status.LastUpdateTime = &metav1.Time{Time: time.Now().Add(-time.Hour)}
	qu.Status.Admissions = []queuev1.Admission{{Name: job.Name, Replicas: 1}}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(qu).WithObjects(job, qu).Build()
	handle := handles.NewJobReconciler(cli, nil, scheme, true, "runningTimeout: 1m\nbackoffTimeout: 2m")
	jobs := framework.NewJobReconcilerWithJobExtension(cli, scheme, handle)
	_, err := jobs.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: handle.GetJobKey() + "|" + job.Namespace, Name: job.Name}})
	g.Expect(err).To(Succeed())
	g.Expect(cli.Get(t.Context(), client.ObjectKeyFromObject(qu), qu)).To(Succeed())
	g.Expect(qu.Status.Phase).To(Equal(queuev1.Backoff))
	g.Expect(qu.Status.BackoffReason).To(Equal(queuev1.BackoffReasonStartupTimeout))
}

func TestStartupBackoffReleasesPreviousAdmission(t *testing.T) {
	ctx := context.Background()
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(batchv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(queuev1.AddToScheme(scheme)).To(Succeed())
	const startup = queuev1.BackoffReasonStartupTimeout
	for _, tc := range []struct {
		name           string
		reason         queuev1.BackoffReason
		message        string
		podPhase       corev1.PodPhase
		podRole        string
		awaitSuspend   bool
		failPodList    bool
		beforeDeadline bool
		wantRelease    bool
	}{
		{name: "no old pods", reason: startup, message: "operator updated the message", wantRelease: true},
		{name: "quota released before requeue deadline", reason: startup, wantRelease: true, beforeDeadline: true},
		{name: "old pod completed", reason: startup, podPhase: corev1.PodSucceeded, wantRelease: true},
		{name: "old pod failed", reason: startup, podPhase: corev1.PodFailed, wantRelease: true},
		{name: "old pod still pending", reason: startup, podPhase: corev1.PodPending},
		{name: "old pod still running", reason: startup, podPhase: corev1.PodRunning},
		{name: "unadmitted auxiliary pod can stay", reason: startup, podPhase: corev1.PodRunning, podRole: "monitor", wantRelease: true},
		{name: "suspension not yet observed", reason: startup, awaitSuspend: true},
		{name: "pod lookup failed", reason: startup, failPodList: true},
		{name: "admission check backoff", reason: queuev1.BackoffReasonAdmissionCheckFailed, message: queueutils.StartupTimeoutMessage},
		{name: "legacy backoff without reason", message: queueutils.StartupTimeoutMessage},
		{name: "unknown backoff reason", reason: "Other", message: queueutils.StartupTimeoutMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "edge", Name: "a",
				Annotations: map[string]string{"koord-queue/job-has-enqueued": "true"}}}
			job.Spec.Suspend = ptr.To(!tc.awaitSuspend)
			if tc.awaitSuspend {
				job.Annotations["koord-queue/job-dequeue-timestamp"] = time.Now().String()
			}
			qu := &queuev1.QueueUnit{ObjectMeta: metav1.ObjectMeta{Namespace: job.Namespace, Name: job.Name}}
			qu.Spec.ConsumerRef = &corev1.ObjectReference{Namespace: job.Namespace, Name: job.Name, Kind: "Job", APIVersion: "batch/v1"}
			qu.Spec.PodSets = []kueue.PodSet{{Name: job.Name, Count: 1}}
			qu.Status.Phase = queuev1.Backoff
			qu.Status.BackoffReason = tc.reason
			qu.Status.Message = tc.message
			// Even after the deadline, the unit must wait for its previous admission to be released.
			qu.Status.LastUpdateTime = &metav1.Time{Time: time.Now().Add(-time.Hour).Truncate(time.Second)}
			if tc.beforeDeadline {
				qu.Status.LastUpdateTime = &metav1.Time{Time: time.Now().Truncate(time.Second)}
			}
			qu.Status.Admissions = []queuev1.Admission{{Name: job.Name, Replicas: 1}}
			builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(qu).WithObjects(job, qu)
			if !tc.failPodList {
				builder.WithIndex(&corev1.Pod{}, util.PodsByOwnersCacheFields, func(client.Object) []string { return []string{"Job/a"} })
			}
			if tc.podPhase != "" {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: job.Namespace, Name: "old"},
					Status: corev1.PodStatus{Phase: tc.podPhase}}
				if tc.podRole != "" {
					pod.Annotations = map[string]string{util.RelatedPodSetAnnoKey: tc.podRole}
				}
				builder.WithObjects(pod)
			}
			cli := builder.Build()
			handle := handles.NewJobReconciler(cli, nil, scheme, true, "runningTimeout: 1m\nbackoffTimeout: 2m")
			req := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: handle.GetJobKey() + "|" + job.Namespace, Name: job.Name}}
			reporter := framework.NewResourceReporter(cli, scheme, handle)
			_, err := reporter.Reconcile(ctx, req)
			if tc.failPodList {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).To(Succeed())
			}
			got := &queuev1.QueueUnit{}
			g.Expect(cli.Get(ctx, client.ObjectKeyFromObject(qu), got)).To(Succeed())
			g.Expect(got.Status.Phase).To(Equal(qu.Status.Phase))
			g.Expect(got.Status.BackoffReason).To(Equal(tc.reason))
			g.Expect(got.Status.Message).To(Equal(qu.Status.Message))
			g.Expect(qu.Status.LastUpdateTime.Equal(got.Status.LastUpdateTime)).To(BeTrue())
			if tc.wantRelease {
				g.Expect(got.Status.Admissions).To(BeEmpty())
			} else {
				g.Expect(got.Status.Admissions).To(Equal(qu.Status.Admissions))
			}

			jobs := framework.NewJobReconcilerWithJobExtension(cli, scheme, handle)
			_, err = jobs.Reconcile(ctx, req)
			g.Expect(err).To(Succeed())
			g.Expect(cli.Get(ctx, client.ObjectKeyFromObject(qu), got)).To(Succeed())
			if (tc.wantRelease || tc.reason != startup) && !tc.beforeDeadline {
				g.Expect(got.Status.Phase).To(Equal(queuev1.Enqueued))
				g.Expect(got.Status.BackoffReason).To(BeEmpty())
			} else {
				g.Expect(got.Status.Phase).To(Equal(queuev1.Backoff))
				g.Expect(got.Status.BackoffReason).To(Equal(tc.reason))
			}
		})
	}
}
