package handles

import (
	"context"
	"strings"
	"testing"

	koordsched "github.com/koordinator-sh/apis/scheduling/v1alpha1"
	queuev1 "github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	elasticquota "github.com/koordinator-sh/koord-queue/pkg/framework/plugins/elasticquotav1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	queueutils "github.com/koordinator-sh/koord-queue/pkg/utils"
	"github.com/koordinator-sh/koord-queue/pkg/utils/queueprefix"
	"github.com/kubeflow/common/pkg/controller.v1/control"
	trainingv1 "github.com/kubeflow/training-operator/pkg/apis/kubeflow.org/v1"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
)

func arenaTestReplica(count int32) *trainingv1.ReplicaSpec {
	return &trainingv1.ReplicaSpec{Replicas: &count, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers: []corev1.Container{{Name: "train", Image: "train", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
			Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), "nvidia.com/gpu": resource.MustParse("1")},
		}}},
		InitContainers: []corev1.Container{{Name: "prepare", Image: "prepare", Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
		}}},
	}}}
}

func TestArenaV2QueueLifecycle(t *testing.T) {
	t.Setenv("PAI_ENV", "")
	previousReclaim := framework.EnablePodReclaim
	framework.EnablePodReclaim = true
	t.Cleanup(func() { framework.EnablePodReclaim = previousReclaim })
	ctx := context.Background()
	for _, tc := range []struct {
		framework, kind, suffix, queueAnnotation string
		roles                                    []string
	}{
		{"pytorch", "PyTorchJob", "py-qu", "", []string{"Master", "Worker"}},
		{"tensorflow", "TFJob", "tf-qu", "koord-queue/queue-name", []string{"Chief", "Evaluator", "PS", "Worker"}},
		{"mpi", "MPIJob", "mpi-qu", "koord-queue/queue-name", []string{"Launcher", "Worker"}},
		{"horovod", "MPIJob", "mpi-qu", "", []string{"Launcher", "Worker"}},
		{"deepspeed", "MPIJob", "mpi-qu", "", []string{"Launcher", "Worker"}},
	} {
		t.Run(tc.framework, func(t *testing.T) {
			g := NewWithT(t)
			scheme := runtime.NewScheme()
			g.Expect(queuev1.AddToScheme(scheme)).To(Succeed())
			g.Expect(trainingv1.AddToScheme(scheme)).To(Succeed())
			g.Expect(koordsched.AddToScheme(scheme)).To(Succeed())
			cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(
				&queuev1.QueueUnit{}, &trainingv1.PyTorchJob{}, &trainingv1.TFJob{}, &trainingv1.MPIJob{},
			).Build()
			config := &rest.Config{Host: "https://localhost"}
			var handle framework.JobHandle
			replicas := map[trainingv1.ReplicaType]*trainingv1.ReplicaSpec{}
			var n int32
			for _, role := range tc.roles {
				count := int32(1)
				if role == "Worker" {
					count = 3
				}
				replicas[trainingv1.ReplicaType(role)] = arenaTestReplica(count)
				n += count
			}
			var job client.Object
			switch tc.kind {
			case "PyTorchJob":
				handle = NewPytorchJobReconciler(cli, config, scheme, false, "")
				job = &trainingv1.PyTorchJob{Spec: trainingv1.PyTorchJobSpec{PyTorchReplicaSpecs: replicas}}
			case "TFJob":
				handle = NewTfJobReconciler(cli, config, scheme, false, "")
				job = &trainingv1.TFJob{Spec: trainingv1.TFJobSpec{TFReplicaSpecs: replicas}}
			case "MPIJob":
				handle = NewMPIJobReconciler(cli, config, scheme, false, "")
				job = &trainingv1.MPIJob{Spec: trainingv1.MPIJobSpec{MPIReplicaSpecs: replicas}}
			}
			job.SetName(tc.framework)
			job.SetNamespace("default")
			job.SetUID(types.UID(tc.framework))
			job.SetLabels(map[string]string{"arena.io/framework": tc.framework, elasticquota.QuotaNameLabelKey: "training-quota"})
			queue := "gpu"
			if tc.queueAnnotation != "" {
				queue = "explicit"
				job.SetAnnotations(map[string]string{tc.queueAnnotation: queue})
			}
			status := kubeflowSpec(job).status
			status.Conditions = []trainingv1.JobCondition{{Type: trainingv1.JobRunning, Status: corev1.ConditionFalse}}
			status.ReplicaStatuses = map[trainingv1.ReplicaType]*trainingv1.ReplicaStatus{"Worker": {Active: 1}}
			policy := kubeflowSpec(job).policy
			policy.Suspend = ptr.To(true)
			policy.SchedulingPolicy = &trainingv1.SchedulingPolicy{Queue: "gpu"}
			g.Expect(cli.Create(ctx, job)).To(Succeed())
			jobKey := client.ObjectKeyFromObject(job)
			quKey := client.ObjectKey{Namespace: jobKey.Namespace, Name: tc.framework + "-" + tc.suffix}
			reconciler := framework.NewJobReconcilerWithJobExtension(cli, scheme, handle)
			reconcile := func() {
				t.Helper()
				_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{
					Namespace: handle.GetJobKey() + "|" + jobKey.Namespace, Name: jobKey.Name,
				}})
				g.Expect(err).NotTo(HaveOccurred())
			}
			getJob := func() client.Object {
				t.Helper()
				got := handle.GetHandle().Object()
				g.Expect(cli.Get(ctx, jobKey, got)).To(Succeed())
				return got
			}
			getUnit := func() *queuev1.QueueUnit {
				t.Helper()
				qu := &queuev1.QueueUnit{}
				g.Expect(cli.Get(ctx, quKey, qu)).To(Succeed())
				return qu
			}
			reconcile()
			// A real API server drops the initial status on CREATE. A scheduler
			// may record its reason for waiting before the job reconciles again.
			unit := getUnit()
			unit.Status.Phase, unit.Status.Message = "", "Insufficient quota"
			g.Expect(cli.Status().Update(ctx, unit)).To(Succeed())
			reconcile()
			qu := getUnit()
			g.Expect(qu.Status.Phase).To(Equal(queuev1.Enqueued))
			g.Expect(qu.Status.Message).To(Equal("Insufficient quota"))
			g.Expect(qu.Spec.ConsumerRef).To(Equal(&corev1.ObjectReference{APIVersion: "kubeflow.org/v1", Kind: tc.kind, Name: tc.framework, Namespace: "default"}))
			g.Expect(qu.OwnerReferences).To(ConsistOf(metav1.OwnerReference{APIVersion: "kubeflow.org/v1", Kind: tc.kind, Name: tc.framework, UID: job.GetUID()}))
			queueName, found := queueprefix.Get(qu.Annotations, queueutils.AnnotationQueueName)
			g.Expect(found).To(BeTrue())
			g.Expect(queueName).To(Equal(queue))
			// The upstream quota plugin routes by quota label, independently of the requested queue.
			mapped, err := (&elasticquota.ElasticQuota{}).Mapping(qu)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(mapped).To(Equal("training-quota"))
			g.Expect(qu.Spec.Resource.Cpu().MilliValue()).To(Equal(int64(n) * 500))
			gpu := qu.Spec.Resource["nvidia.com/gpu"]
			g.Expect(gpu.Value()).To(Equal(int64(n)))
			held := getJob()
			g.Expect(kubeflowSpec(held).policy.Suspend).To(Equal(ptr.To(true)))
			g.Expect(qu.Spec.PodSets).To(HaveLen(len(tc.roles)))
			for i, role := range tc.roles {
				roleName := strings.ToLower(role)
				set := qu.Spec.PodSets[i]
				g.Expect(set.Name).To(Equal(roleName))
				g.Expect(set.Count).To(Equal(*replicas[trainingv1.ReplicaType(role)].Replicas))
				g.Expect(set.Template.Spec.Containers[0].Resources.Requests.Cpu().MilliValue()).To(Equal(int64(250)))
				template := kubeflowSpec(held).replicas[trainingv1.ReplicaType(role)].Template
				g.Expect(template.Annotations[util.RelatedPodSetAnnoKey]).To(Equal(roleName))
				g.Expect(template.Annotations[util.RelatedQueueUnitAnnoKey]).To(Equal(quKey.String()))
				g.Expect(template.Spec.InitContainers).To(HaveLen(1))
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{trainingv1.ReplicaTypeLabel: roleName}}}
				g.Expect(handle.GetHandle().GetPodSetName(tc.framework, pod)).To(Equal(roleName))
			}
			if tc.kind == "MPIJob" {
				g.Expect(qu.Spec.Resource.StorageEphemeral().Value()).To(Equal(int64(5 << 30)))
			}
			reservations, err := handle.GetResvHandle().Reservation(ctx, held)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(reservations).To(HaveLen(int(n)))
			owner := reservations[0].Spec.Owners[0]
			g.Expect(owner.Controller.UID).To(Equal(job.GetUID()))
			g.Expect(owner.LabelSelector.MatchLabels).To(HaveKeyWithValue(trainingv1.ReplicaTypeLabel, strings.ToLower(tc.roles[0])))

			qu.Status.Phase = queuev1.Dequeued
			qu.Status.Admissions = []queuev1.Admission{{Name: "worker", Replicas: 3}}
			g.Expect(cli.Status().Update(ctx, qu)).To(Succeed())
			reconcile()
			reconcile()
			resumed := getJob()
			g.Expect(kubeflowSpec(resumed).policy.Suspend).To(Equal(ptr.To(false)))
			g.Expect(kubeflowSpec(resumed).status.ReplicaStatuses["Worker"].Active).To(Equal(int32(1)))
			g.Expect(getUnit().Status.Phase).To(Equal(queuev1.Dequeued))

			qu = getUnit()
			qu.Status.Phase = "Preempted"
			g.Expect(cli.Status().Update(ctx, qu)).To(Succeed())
			reconcile()
			g.Expect(kubeflowSpec(getJob()).policy.Suspend).To(Equal(ptr.To(true)))
			qu = getUnit()
			g.Expect(qu.Status.Phase).To(Equal(queuev1.Enqueued))
			qu.Status.Phase = queuev1.SchedSucceed
			g.Expect(cli.Status().Update(ctx, qu)).To(Succeed())
			reconcile()
			resumed = getJob()
			g.Expect(kubeflowSpec(resumed).policy.Suspend).To(Equal(ptr.To(false)))
			conditions := kubeflowSpec(resumed).status.Conditions
			for i, c := range conditions {
				if c.Type == trainingv1.JobRunning {
					conditions[i].Status = corev1.ConditionTrue
				}
			}
			g.Expect(cli.Status().Update(ctx, resumed)).To(Succeed())
			reconcile()
			g.Expect(getUnit().Status.Phase).To(Equal(queuev1.Running))

			resumed = getJob()
			terminal, phase := trainingv1.JobSucceeded, queuev1.Succeed
			if tc.framework == "deepspeed" {
				terminal, phase = trainingv1.JobFailed, queuev1.Failed
			}
			kubeflowSpec(resumed).status.Conditions = append(kubeflowSpec(resumed).status.Conditions, trainingv1.JobCondition{Type: terminal, Status: corev1.ConditionTrue})
			g.Expect(cli.Status().Update(ctx, resumed)).To(Succeed())
			reconcile()
			g.Expect(getUnit().Status.Phase).To(Equal(phase))
			g.Expect(getUnit().Status.Admissions).To(BeEmpty())
		})
	}
}

func TestMPIJobQueueUnitSuffix(t *testing.T) {
	g := NewWithT(t)
	job := &mpiJob{}
	t.Setenv("PAI_ENV", "")
	g.Expect(job.QueueUnitSuffix()).To(Equal("mpi-qu"))
	t.Setenv("PAI_ENV", "true")
	g.Expect(job.QueueUnitSuffix()).To(BeEmpty())
}

func TestLegacyTrainingReclaimKeepsMasterPods(t *testing.T) {
	for _, ext := range []framework.GenericJob{&PytorchJob{}, &TfJob{}} {
		t.Run(ext.GVK().Kind, func(t *testing.T) {
			g := NewWithT(t)
			job := ext.Object()
			job.SetNamespace("default")
			job.SetName("train")
			job.SetUID("train-uid")
			scheme := runtime.NewScheme()
			g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
			g.Expect(trainingv1.AddToScheme(scheme)).To(Succeed())
			g.Expect(schedulingv1alpha1.AddToScheme(scheme)).To(Succeed())
			cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(job).Build()
			kube := kubefake.NewSimpleClientset()
			pods := kube.CoreV1().Pods(job.GetNamespace())
			for _, role := range []string{"master", "aimaster", "worker"} {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: role, Namespace: job.GetNamespace(),
					Labels:          map[string]string{"group-name": "kubeflow.org", "job-name": job.GetName(), "replica-type": role},
					OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, ext.GVK())},
				}}
				_, err := pods.Create(t.Context(), pod.DeepCopy(), metav1.CreateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(cli.Create(t.Context(), pod)).To(Succeed())
			}
			pc := control.RealPodControl{KubeClient: kube, Recorder: record.NewFakeRecorder(3)}
			switch j := ext.(type) {
			case *PytorchJob:
				j.c, j.podControl = cli, pc
				g.Expect(j.deleteJobResources(job.(*trainingv1.PyTorchJob))).To(Succeed())
			case *TfJob:
				j.c, j.podControl = cli, pc
				g.Expect(j.deleteJobResources(job.(*trainingv1.TFJob))).To(Succeed())
			}
			left, err := pods.List(t.Context(), metav1.ListOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(left.Items).To(ConsistOf(HaveField("Name", "master"), HaveField("Name", "aimaster")))
		})
	}
}

func TestRunningTrainingJobOwnership(t *testing.T) {
	g := NewWithT(t)
	now := metav1.Now()
	for _, job := range []client.Object{&trainingv1.TFJob{}, &trainingv1.MPIJob{}} {
		kubeflowSpec(job).status.StartTime = &now
		job.SetAnnotations(map[string]string{QueueAnnotation: "true"})
		g.Expect(kubeflowManagedByQueue(job, false)).To(BeFalse())
		job.SetAnnotations(map[string]string{jobDequeueTime: now.String()})
		g.Expect(kubeflowManagedByQueue(job, false)).To(BeFalse())
		job.SetAnnotations(map[string]string{jobHasEnqueued: "true"})
		g.Expect(kubeflowManagedByQueue(job, false)).To(BeTrue())
	}
}

func TestKubeflowSuspendOwnership(t *testing.T) {
	g := NewWithT(t)
	j := kubeflowJob{}
	job := &trainingv1.MPIJob{ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: "default"}}
	g.Expect(kubeflowManagedByQueue(job, false)).To(BeFalse())
	g.Expect(kubeflowManagedByQueue(job, true)).To(BeTrue())
	job.Annotations = map[string]string{QueueAnnotation: "true"}
	g.Expect(kubeflowManagedByQueue(job, false)).To(BeTrue())
	job.Spec.RunPolicy.Suspend = ptr.To(true)
	job.Status.Conditions = []trainingv1.JobCondition{{Type: kubeflowQueuing, Status: corev1.ConditionFalse}}
	delete(job.Annotations, QueueAnnotation)
	status, _ := j.GetJobStatus(context.Background(), job, nil)
	g.Expect(status).To(Equal(framework.Queuing)) // interrupted dequeue before the spec patch
	job.Annotations[jobDequeueTime] = metav1.Now().String()
	status, _ = j.GetJobStatus(context.Background(), job, nil)
	g.Expect(status).To(Equal(framework.Queuing)) // a user pause is exempt from the Pending startup timer
	scheme := runtime.NewScheme()
	g.Expect(trainingv1.AddToScheme(scheme)).To(Succeed())
	cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(job).WithObjects(job).Build()
	g.Expect(cli.Get(t.Context(), client.ObjectKeyFromObject(job), job)).To(Succeed())
	version := job.ResourceVersion
	g.Expect(j.Suspend(t.Context(), job, cli)).To(Succeed())
	g.Expect(j.Resume(t.Context(), job, cli)).To(Succeed())
	g.Expect(cli.Get(t.Context(), client.ObjectKeyFromObject(job), job)).To(Succeed())
	g.Expect(job.ResourceVersion).To(Equal(version))
	g.Expect(job.Spec.RunPolicy.Suspend).To(Equal(ptr.To(true)))
	job.Annotations[QueueAnnotation] = "true"
	status, _ = j.GetJobStatus(context.Background(), job, nil)
	g.Expect(status).To(Equal(framework.Queuing)) // timeout or preemption
	job.Status.Conditions = nil
	status, _ = j.GetJobStatus(t.Context(), job, nil)
	g.Expect(status).To(Equal(framework.Queuing)) // trainer rewrote status while stopping old Pods
	job.Spec.MPIReplicaSpecs = map[trainingv1.ReplicaType]*trainingv1.ReplicaSpec{"Worker": {}, "Launcher": {}}
	sets := j.PodSet(context.Background(), job)
	g.Expect(sets[0].Count).To(Equal(int32(1)))
	g.Expect(sets[1].Count).To(BeZero())
}

func TestArenaStartupBackoffKeepsDequeuedConditionUntilExpiry(t *testing.T) {
	for _, adapter := range []framework.GenericJob{&PytorchJob{}, &TfJob{}, &mpiJob{}} {
		t.Run(adapter.GVK().Kind, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			job := adapter.Object()
			job.SetName("train")
			job.SetNamespace("default")
			job.SetLabels(map[string]string{"arena.io/framework": adapter.GVK().Kind})
			job.SetAnnotations(map[string]string{QueueAnnotation: "false", jobDequeueTime: metav1.Now().String()})
			spec := kubeflowSpec(job)
			spec.policy.Suspend = ptr.To(false)
			spec.status.Conditions = []trainingv1.JobCondition{
				{Type: kubeflowQueuing, Status: corev1.ConditionFalse},
				{Type: trainingv1.JobRunning, Status: corev1.ConditionTrue},
			}
			scheme := runtime.NewScheme()
			g.Expect(trainingv1.AddToScheme(scheme)).To(Succeed())
			cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(job).WithObjects(job).Build()
			key := client.ObjectKeyFromObject(job)
			g.Expect(cli.Get(ctx, key, job)).To(Succeed())
			before := kubeflowSpec(job).status.DeepCopy()
			ext := framework.NewGenericJobExtensionWithJob(adapter, nil).(framework.RequeueJobExtension)
			unit := &queuev1.QueueUnit{Status: queuev1.QueueUnitStatus{Phase: queuev1.Backoff, BackoffReason: queuev1.BackoffReasonStartupTimeout}}
			g.Expect(ext.OnQueueUnitRunningTimeout(ctx, job, unit, cli)).To(Succeed())
			g.Expect(cli.Get(ctx, key, job)).To(Succeed())
			g.Expect(kubeflowSpec(job).policy.Suspend).To(Equal(ptr.To(true)))
			g.Expect(kubeflowSpec(job).status).To(Equal(before))
			state, _ := adapter.GetJobStatus(ctx, job, cli)
			g.Expect(state).To(Equal(framework.Queuing))
			version := job.GetResourceVersion()
			g.Expect(ext.OnQueueUnitRunningTimeout(ctx, job, unit, cli)).To(Succeed())
			g.Expect(cli.Get(ctx, key, job)).To(Succeed())
			g.Expect(job.GetResourceVersion()).To(Equal(version))

			g.Expect(ext.OnQueueUnitBackoffTimeout(ctx, job, unit, cli)).To(Succeed())
			g.Expect(cli.Get(ctx, key, job)).To(Succeed())
			conditions := kubeflowSpec(job).status.Conditions
			g.Expect(conditions[len(conditions)-1].Type).To(Equal(kubeflowQueuing))
			g.Expect(conditions[len(conditions)-1].Status).To(Equal(corev1.ConditionTrue))
			g.Expect(kubeflowSpec(job).policy.Suspend).To(Equal(ptr.To(true)))
		})
	}
}
