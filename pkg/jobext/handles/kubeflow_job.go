package handles

import (
	"context"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	koordsched "github.com/koordinator-sh/apis/scheduling/v1alpha1"
	queuev1 "github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	"github.com/koordinator-sh/koord-queue/pkg/utils/queueprefix"
	trainingv1 "github.com/kubeflow/training-operator/pkg/apis/kubeflow.org/v1"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	resourcehelpers "k8s.io/component-helpers/resource"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

const (
	kubeflowQueuing trainingv1.JobConditionType = "Queuing"
	jobHasEnqueued                              = "koord-queue/job-has-enqueued"
	jobDequeueTime                              = "koord-queue/job-dequeue-timestamp"
)

type kubeflowJob struct {
	framework.JobType_Default
}

type kubeflowJobSpec struct {
	replicas map[trainingv1.ReplicaType]*trainingv1.ReplicaSpec
	policy   *trainingv1.RunPolicy
	status   *trainingv1.JobStatus
}

func kubeflowSpec(obj client.Object) kubeflowJobSpec {
	switch job := obj.(type) {
	case *trainingv1.PyTorchJob:
		return kubeflowJobSpec{job.Spec.PyTorchReplicaSpecs, &job.Spec.RunPolicy, &job.Status}
	case *trainingv1.TFJob:
		return kubeflowJobSpec{job.Spec.TFReplicaSpecs, &job.Spec.RunPolicy, &job.Status}
	case *trainingv1.MPIJob:
		return kubeflowJobSpec{job.Spec.MPIReplicaSpecs, &job.Spec.RunPolicy, &job.Status}
	default:
		panic("unexpected object in Kubeflow training job handle")
	}
}

func (kubeflowJob) QueueName(obj client.Object) string {
	if policy := kubeflowSpec(obj).policy.SchedulingPolicy; policy != nil {
		return policy.Queue
	}
	return ""
}

func (kubeflowJob) GetPodSetName(_ string, pod *corev1.Pod) string {
	for _, key := range []string{trainingv1.ReplicaTypeLabel, "pytorch-replica-type", "tf-replica-type", "job-role"} {
		if role := pod.Labels[key]; role != "" {
			return strings.ToLower(role)
		}
	}
	return ""
}

func defaultContainerRequests(containers []corev1.Container) {
	for i := range containers {
		resources := &containers[i].Resources
		for name, limit := range resources.Limits {
			if _, specified := resources.Requests[name]; specified {
				continue
			}
			if resources.Requests == nil {
				resources.Requests = corev1.ResourceList{}
			}
			resources.Requests[name] = limit.DeepCopy()
		}
	}
}

func (kubeflowJob) PodSet(_ context.Context, obj client.Object) []kueue.PodSet {
	replicas := kubeflowSpec(obj).replicas
	_, mpi := obj.(*trainingv1.MPIJob)
	sets := make([]kueue.PodSet, 0, len(replicas))
	for _, role := range slices.Sorted(maps.Keys(replicas)) {
		spec := replicas[role]
		if spec == nil {
			continue
		}
		defaultCount := int32(1)
		template := spec.Template.DeepCopy()
		if mpi {
			switch role {
			case trainingv1.MPIJobReplicaTypeWorker:
				defaultCount = 0
			case trainingv1.MPIJobReplicaTypeLauncher:
				template.Spec.InitContainers = append(template.Spec.InitContainers, mpiLauncherInitContainer())
			}
		}
		defaultContainerRequests(template.Spec.Containers)
		defaultContainerRequests(template.Spec.InitContainers)
		sets = append(sets, kueue.PodSet{Name: strings.ToLower(string(role)), Template: *template, Count: ptr.Deref(spec.Replicas, defaultCount)})
	}
	return sets
}

func (j kubeflowJob) Resources(ctx context.Context, obj client.Object) corev1.ResourceList {
	total := corev1.ResourceList{}
	for _, set := range j.PodSet(ctx, obj) {
		requests := resourcehelpers.PodRequests(&corev1.Pod{Spec: set.Template.Spec}, resourcehelpers.PodResourcesOptions{})
		for name, request := range requests {
			request.Mul(int64(set.Count))
			requests[name] = request
		}
		util.AddResourceList(total, requests)
	}
	return total
}

func kubeflowPriority(ctx context.Context, obj client.Object, cli client.Client) (string, *int32) {
	job := kubeflowSpec(obj)
	var class string
	var priority *int32
	for _, role := range slices.Sorted(maps.Keys(job.replicas)) {
		spec := job.replicas[role]
		if spec == nil || strings.EqualFold(string(role), "aimaster") {
			continue
		}
		class, priority = spec.Template.Spec.PriorityClassName, spec.Template.Spec.Priority
		if class != "" || priority != nil {
			break
		}
	}
	if policy := job.policy.SchedulingPolicy; policy != nil && policy.PriorityClass != "" {
		class = policy.PriorityClass
	}
	if class != "" {
		pc := &schedulingv1.PriorityClass{}
		if err := cli.Get(ctx, client.ObjectKey{Name: class}, pc); err == nil {
			priority = &pc.Value
		} else if !apierrors.IsNotFound(err) {
			klog.ErrorS(err, "getting training job priority class", "class", class, "job", klog.KObj(obj))
		}
	}
	return class, priority
}

func isKubeflowJobSuspended(annotations map[string]string, native *bool) bool {
	return ptr.Deref(native, false) || annotations[QueueAnnotation] == "true"
}

// After admission, Arena can pause a job independently of the queue.
func kubeflowPausedByUser(obj client.Object) bool {
	ann := obj.GetAnnotations()
	return ptr.Deref(kubeflowSpec(obj).policy.Suspend, false) && ann[QueueAnnotation] != "true" && queueprefix.ValueNonEmpty(ann, jobDequeueTime) != ""
}

func kubeflowManagedByQueue(obj client.Object, manageAll bool) bool {
	job := kubeflowSpec(obj)
	ann := obj.GetAnnotations()
	if manageAll || ann[QueueAnnotation] == "true" || queueprefix.Value(ann, jobHasEnqueued) == "true" || queueprefix.ValueNonEmpty(ann, jobDequeueTime) != "" {
		return true
	}
	for _, c := range job.status.Conditions {
		if c.Type == kubeflowQueuing {
			return true
		}
	}
	return job.status.StartTime == nil && ptr.Deref(job.policy.Suspend, false)
}

func (kubeflowJob) GetJobStatus(_ context.Context, obj client.Object, _ client.Client) (framework.JobStatus, time.Time) {
	job := kubeflowSpec(obj)
	var queued, running *trainingv1.JobCondition
	for i := range job.status.Conditions {
		c := &job.status.Conditions[i]
		if c.Type == kubeflowQueuing {
			queued = c
		}
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case trainingv1.JobSucceeded:
			return framework.Succeeded, c.LastTransitionTime.Time
		case trainingv1.JobFailed:
			return framework.Failed, c.LastTransitionTime.Time
		case trainingv1.JobRunning, "Scheduled":
			running = c
		}
	}

	ann := obj.GetAnnotations()
	if isKubeflowJobSuspended(ann, job.policy.Suspend) {
		if queued == nil {
			// The trainer can replace status while stopping a previously admitted job.
			if queueprefix.ValueNonEmpty(ann, jobDequeueTime) != "" {
				return framework.Queuing, obj.GetCreationTimestamp().Time
			}
			return framework.Created, obj.GetCreationTimestamp().Time
		}
		if queued.Status == corev1.ConditionTrue && !ptr.Deref(job.policy.Suspend, false) {
			// Upgrade a legacy annotation-only hold before its first admission.
			return framework.Created, obj.GetCreationTimestamp().Time
		}
		return framework.Queuing, queued.LastTransitionTime.Time
	}
	if running != nil {
		return framework.Running, running.LastTransitionTime.Time
	}
	if queued != nil {
		return framework.Pending, queued.LastTransitionTime.Time
	}
	// manageAllJobs also observes jobs submitted without a queue hold.
	return framework.Pending, obj.GetCreationTimestamp().Time
}

// Patch only changed fields and retry through reconciliation on a concurrent
// write. In particular the trainer may be updating conditions and replica counts.
func patchKubeflowJob(ctx context.Context, cli client.Client, before, obj client.Object) error {
	if apiequality.Semantic.DeepEqual(before, obj) {
		return nil
	}
	return cli.Patch(ctx, obj, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func (kubeflowJob) SetQueuingCondition(obj client.Object, value corev1.ConditionStatus, message string) bool {
	status := kubeflowSpec(obj).status
	i := slices.IndexFunc(status.Conditions, func(c trainingv1.JobCondition) bool { return c.Type == kubeflowQueuing })
	if i < 0 {
		i = len(status.Conditions)
		status.Conditions = append(status.Conditions, trainingv1.JobCondition{Type: kubeflowQueuing})
	} else if status.Conditions[i].Status == value {
		return false
	}
	now := metav1.Now()
	c := &status.Conditions[i]
	c.Status, c.Message, c.LastUpdateTime, c.LastTransitionTime = value, message, now, now
	positionQueuingCondition(status.Conditions, i, value)
	return true
}

func positionQueuingCondition(conditions []trainingv1.JobCondition, index int, status corev1.ConditionStatus) {
	last := len(conditions) - 1
	if status == corev1.ConditionTrue {
		queued := conditions[index]
		copy(conditions[index:], conditions[index+1:])
		conditions[last] = queued
	} else if index == last && last > 0 {
		conditions[last-1], conditions[last] = conditions[last], conditions[last-1]
	}
}

func setKubeflowSuspended(obj client.Object) {
	ann := obj.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
		obj.SetAnnotations(ann)
	}
	ann[QueueAnnotation] = "true"
	kubeflowSpec(obj).policy.Suspend = ptr.To(true)
}

func needsLegacyPodReclaim(obj client.Object, wasSuspended bool) bool {
	// Arena v2's Training Operator removes its own pods, services and pod group on suspension.
	return framework.EnablePodReclaim && !wasSuspended && obj.GetLabels()["arena.io/framework"] == ""
}

func (j kubeflowJob) enqueue(ctx context.Context, obj client.Object, cli client.Client, suffix string) error {
	before := obj.DeepCopyObject().(client.Object)
	setKubeflowSuspended(obj)
	queueprefix.Set(obj.GetAnnotations(), jobHasEnqueued, "true")
	for role, spec := range kubeflowSpec(obj).replicas {
		if spec != nil && !strings.EqualFold(string(role), "aimaster") {
			util.SetPodTemplateSpec(&spec.Template, obj.GetNamespace(), obj.GetName(), strings.ToLower(string(role)), suffix)
		}
	}
	if err := patchKubeflowJob(ctx, cli, before, obj); err != nil {
		return err
	}
	return framework.PatchQueuingCondition(ctx, cli, obj, j, corev1.ConditionTrue)
}

func (kubeflowJob) Suspend(ctx context.Context, obj client.Object, cli client.Client) error {
	if kubeflowPausedByUser(obj) {
		return nil
	}
	before := obj.DeepCopyObject().(client.Object)
	setKubeflowSuspended(obj)
	// During startup backoff the grant still belongs to the stopping Pods.
	// The timeout callback publishes Queuing after the grant is released and the deadline passes.
	return patchKubeflowJob(ctx, cli, before, obj)
}

func (j kubeflowJob) Resume(ctx context.Context, original client.Object, cli client.Client) error {
	if kubeflowPausedByUser(original) {
		return nil
	}
	obj := original.DeepCopyObject().(client.Object)
	if j.SetQueuingCondition(obj, corev1.ConditionFalse, "Job Dequeued") {
		patch := client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})
		if err := cli.Status().Patch(ctx, obj, patch); err != nil {
			return err
		}
	}
	if !isKubeflowJobSuspended(obj.GetAnnotations(), kubeflowSpec(obj).policy.Suspend) {
		return nil
	}
	before := obj.DeepCopyObject().(client.Object)
	ann := util.MapCopy(obj.GetAnnotations())
	if os.Getenv("PAI_ENV") != "" {
		delete(ann, QueueAnnotation)
	} else {
		ann[QueueAnnotation] = "false"
	}
	queueprefix.Set(ann, jobDequeueTime, time.Now().String())
	obj.SetAnnotations(ann)
	kubeflowSpec(obj).policy.Suspend = ptr.To(false)
	return patchKubeflowJob(ctx, cli, before, obj)
}

type trainingJobOptions struct {
	RunningTimeout        *time.Duration `yaml:"runningTimeout,omitempty"`
	BackoffTimeout        *time.Duration `yaml:"backoffTimeout,omitempty"`
	PartialRunningTimeout *time.Duration `yaml:"partialRunningTimeout,omitempty"`
}

func newKubeflowHandle(scheme *runtime.Scheme, job framework.GenericJob, list runtime.Object, managed func(context.Context, client.Object) bool, args string) framework.JobHandle {
	scheme.AddKnownTypes(trainingv1.GroupVersion, job.Object(), list)
	metav1.AddToGroupVersion(scheme, trainingv1.GroupVersion)
	_ = trainingv1.RegisterDefaults(scheme)
	options := trainingJobOptions{}
	if err := yaml.Unmarshal([]byte(args), &options); err != nil {
		log.Fatalf("invalid %s extension configuration: %v", job.GVK().Kind, err)
	}
	return framework.NewJobHandle(ptr.Deref(options.RunningTimeout, 0), ptr.Deref(options.BackoffTimeout, time.Minute),
		ptr.Deref(options.PartialRunningTimeout, 0), framework.NewGenericJobExtensionWithJob(job, managed), false)
}

func (kubeflowJob) ReservationStatus(ctx context.Context, obj client.Object, qu *queuev1.QueueUnit, resvs []koordsched.Reservation) (string, string) {
	return framework.ReservationStatus(ctx, obj, qu, resvs)
}

func kubeflowReservations(ctx context.Context, obj client.Object, gvk schema.GroupVersionKind, suffix, netNs, netName string) []koordsched.Reservation {
	var reservations []koordsched.Reservation
	controller := &koordsched.ReservationControllerReference{
		OwnerReference: *metav1.NewControllerRef(obj, gvk), Namespace: obj.GetNamespace(),
	}
	for _, set := range (kubeflowJob{}).PodSet(ctx, obj) {
		if set.Name == "aimaster" {
			continue
		}
		template := set.Template
		template.Namespace = obj.GetNamespace()
		delete(template.Labels, util.SchedulerAdmissionLabelKey)
		for _, key := range []string{"pod-group.scheduling.sigs.k8s.io/name", "pod-group.scheduling.sigs.k8s.io", "scheduling.x-k8s.io/pod-group", "network-topology-job-name"} {
			modifyGroupLabelsOrAnnotations(template.Labels, key, suffix)
		}
		owners := []koordsched.ReservationOwner{{Controller: controller, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
			trainingv1.JobNameLabel: obj.GetName(), trainingv1.ReplicaTypeLabel: set.Name,
		}}}}
		// Earlier TF and PyTorch operators stamped unprefixed pod labels.
		legacyRole := ""
		switch gvk.Kind {
		case trainingv1.TFJobKind:
			legacyRole = "tf-replica-type"
		case trainingv1.PyTorchJobKind:
			legacyRole = "pytorch-replica-type"
		}
		if legacyRole != "" {
			owners = append(owners, koordsched.ReservationOwner{Controller: controller, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
				"job-name": obj.GetName(), legacyRole: set.Name,
			}}})
		}
		for i := int32(0); i < set.Count; i++ {
			resv := koordsched.Reservation{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%s-%d", obj.GetName(), set.Name, i), Labels: map[string]string{}},
				Spec:       koordsched.ReservationSpec{Template: &template, Owners: owners},
			}
			if netName != "" {
				resv.Labels["network-topology-job-name"] = netName + "-" + suffix
				resv.Labels["network-topology-job-namespace"] = netNs
			}
			reservations = append(reservations, resv)
		}
	}
	return reservations
}
