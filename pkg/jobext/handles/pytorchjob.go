package handles

import (
	"context"
	"fmt"
	"os"
	"strings"

	networkv1alpha1 "github.com/koordinator-sh/koord-queue/pkg/jobext/apis/networkaware/apis/scheduling/v1alpha1"
	"github.com/kubeflow/common/pkg/controller.v1/control"
	trainingv1 "github.com/kubeflow/training-operator/pkg/apis/kubeflow.org/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	"github.com/koordinator-sh/koord-queue/pkg/utils/queueprefix"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	koordinatorschedulerv1alpha1 "github.com/koordinator-sh/apis/scheduling/v1alpha1"
)

// PytorchJob handles training-operator jobs.
type PytorchJob struct {
	c          client.Client
	podControl control.RealPodControl
	svcControl control.RealServiceControl

	managedAllJobs bool

	kubeflowJob
}

func (j *PytorchJob) Object() client.Object {
	return &trainingv1.PyTorchJob{}
}
func (j *PytorchJob) DeepCopy(o client.Object) client.Object {
	job, _ := o.(*trainingv1.PyTorchJob)
	return job.DeepCopy()
}

func (j *PytorchJob) GVK() schema.GroupVersionKind {
	return trainingv1.SchemeGroupVersion.WithKind(trainingv1.PyTorchJobKind)
}

var _ framework.GenericReservationJobExtension = &PytorchJob{}
var _ framework.NetworkAwareJobExtension = &PytorchJob{}

func (j *PytorchJob) Reservation(ctx context.Context, obj client.Object) ([]koordinatorschedulerv1alpha1.Reservation, error) {
	netNs, netName := j.GetNetworkTopologyNamespaceName(ctx, obj)
	return kubeflowReservations(ctx, obj, j.GVK(), j.QueueUnitSuffix(), netNs, netName), nil
}

func (j *PytorchJob) GetNetworkTopologyNamespaceName(ctx context.Context, o client.Object) (string, string) {
	job, ok := o.(*trainingv1.PyTorchJob)
	if !ok {
		return "", ""
	}
	masterTemplate := job.Spec.PyTorchReplicaSpecs[trainingv1.PyTorchJobReplicaTypeMaster]
	if masterTemplate == nil {
		return "", ""
	}
	crNs, crName := masterTemplate.Template.Labels["network-topology-job-namespace"], masterTemplate.Template.Labels["network-topology-job-name"]
	if crName == "" {
		return "", ""
	}
	return crNs, crName
}

func (j *PytorchJob) GetJobNetworkTopologyCR(ctx context.Context, o client.Object, client client.Client) (jnt *networkv1alpha1.JobNetworkTopology, err error) {
	crNs, crName := j.GetNetworkTopologyNamespaceName(ctx, o)
	if crName == "" {
		return nil, nil
	}
	jnt = &networkv1alpha1.JobNetworkTopology{}
	err = client.Get(ctx, types.NamespacedName{Namespace: crNs, Name: crName}, jnt)
	if err != nil {
		return nil, err
	}
	return jnt, nil
}

func (j *PytorchJob) Priority(ctx context.Context, obj client.Object) (string, *int32) {
	return kubeflowPriority(ctx, obj, j.c)
}

func (j *PytorchJob) Enqueue(ctx context.Context, obj client.Object, cli client.Client) error {
	return j.enqueue(ctx, obj, cli, j.QueueUnitSuffix())
}

func (j *PytorchJob) QueueUnitSuffix() string {
	if os.Getenv("PAI_ENV") != "" {
		return ""
	}
	return "py-qu"
}

func (j *PytorchJob) Suspend(ctx context.Context, obj client.Object, cli client.Client) error {
	job := obj.(*trainingv1.PyTorchJob)
	wasSuspended := ptr.Deref(job.Spec.RunPolicy.Suspend, false)
	if err := j.kubeflowJob.Suspend(ctx, obj, cli); err != nil {
		return err
	}
	if !needsLegacyPodReclaim(job, wasSuspended) {
		return nil
	}
	if err := j.deleteJobResources(job); err != nil {
		if err.Error() == "pod has been scheduled" {
			return j.Resume(ctx, job, cli)
		}
		return err
	}
	return nil
}

func (r *PytorchJob) deleteJobResources(pytorchjob *trainingv1.PyTorchJob) error {
	pods, err := r.GetPodsForJob(pytorchjob)
	if err != nil {
		klog.V(3).Infof("getPodsForpytorchjob error %v", err)
		return err
	}

	filteredPods := []*v1.Pod{}
	for _, p := range pods {
		if role := p.Labels["replica-type"]; role == util.AIMASTERROLENAME || role == "master" {
			continue
		}
		if p.Spec.NodeName != "" {
			return fmt.Errorf("pod has been scheduled")
		}
		filteredPods = append(filteredPods, p)
	}

	services, err := r.GetServicesForJob(pytorchjob)

	if err != nil {
		klog.V(3).Infof("getServicesForpytorchjob error %v", err)
		return err
	}

	if err := r.deletePodsAndServices(pytorchjob, filteredPods, services); err != nil {
		return err
	}

	if err := r.DeletePodGroup(pytorchjob); err != nil {
		return err
	}
	return nil
}

func (r *PytorchJob) GenLabels(jobName string) map[string]string {
	groupName := "kubeflow.org"
	return map[string]string{
		"group-name": groupName,
		"job-name":   strings.ReplaceAll(jobName, "/", "-"),
	}
}

func (r *PytorchJob) GetPodsForJob(obj interface{}) ([]*v1.Pod, error) {
	job, err := meta.Accessor(obj)
	if err != nil {
		return nil, err
	}
	label := r.GenLabels(job.GetName())
	labelSelector := labels.SelectorFromSet(labels.Set(label))
	pods := v1.PodList{}
	err = r.c.List(context.Background(), &pods, client.InNamespace(job.GetNamespace()), client.MatchingLabels(label))
	if err != nil {
		return nil, err
	}
	podList := make([]*v1.Pod, len(pods.Items))
	for i, p := range pods.Items {
		podList[i] = p.DeepCopy()
	}

	canAdoptFunc := RecheckDeletionTimestamp(func() (metav1.Object, error) {
		fresh := &trainingv1.PyTorchJob{}
		err := r.c.Get(context.Background(), types.NamespacedName{
			Namespace: job.GetNamespace(),
			Name:      job.GetName(),
		}, fresh)
		if err != nil {
			return nil, err
		}
		if fresh.GetUID() != job.GetUID() {
			return nil, fmt.Errorf("original Job %v/%v is gone: got uid %v, wanted %v", job.GetNamespace(), job.GetName(), fresh.GetUID(), job.GetUID())
		}
		return fresh, nil
	})
	cm := control.NewPodControllerRefManager(r.podControl, job, labelSelector, r.GVK(), canAdoptFunc)
	return cm.ClaimPods(podList)
}

func (r *PytorchJob) GetServicesForJob(obj interface{}) ([]*v1.Service, error) {
	job, err := meta.Accessor(obj)
	if err != nil {
		return nil, err
	}
	label := r.GenLabels(job.GetName())
	labelSelector := labels.SelectorFromSet(labels.Set(label))
	services := v1.ServiceList{}
	err = r.c.List(context.Background(), &services, client.InNamespace(job.GetNamespace()), client.MatchingLabels(label))
	if err != nil {
		return nil, err
	}
	servicesList := make([]*v1.Service, len(services.Items))
	for i, p := range services.Items {
		servicesList[i] = p.DeepCopy()
	}

	canAdoptFunc := RecheckDeletionTimestamp(func() (metav1.Object, error) {
		fresh := &trainingv1.PyTorchJob{}
		err := r.c.Get(context.Background(), types.NamespacedName{
			Namespace: job.GetNamespace(),
			Name:      job.GetName(),
		}, fresh)
		if err != nil {
			return nil, err
		}
		if fresh.GetUID() != job.GetUID() {
			return nil, fmt.Errorf("original Job %v/%v is gone: got uid %v, wanted %v", job.GetNamespace(), job.GetName(), fresh.GetUID(), job.GetUID())
		}
		return fresh, nil
	})
	cm := control.NewServiceControllerRefManager(r.svcControl, job, labelSelector, r.GVK(), canAdoptFunc)
	return cm.ClaimServices(servicesList)
}

func (pc *PytorchJob) deletePodsAndServices(job *trainingv1.PyTorchJob, pods []*v1.Pod, services []*v1.Service) error {
	if len(pods) == 0 {
		return nil
	}

	for _, pod := range pods {
		if err := pc.podControl.DeletePod(pod.Namespace, pod.Name, job); err != nil {
			return err
		}
	}

	rt := strings.ToLower(string(trainingv1.PyTorchJobReplicaTypeMaster))
	services, err := pc.FilterServicesForReplicaType(services, rt)
	if err != nil {
		return err
	}
	for _, service := range services {
		if err := pc.svcControl.DeleteService(service.Namespace, service.Name, job); err != nil {
			return err
		}
	}
	return nil
}

func (r *PytorchJob) DeletePodGroup(job metav1.Object) error {
	klog.Infof("Deleting PodGroup %s", job.GetName())
	pg := v1alpha1.PodGroup{}
	pg.Name = job.GetName()
	pg.Namespace = job.GetNamespace()
	err := r.c.Delete(context.Background(), &pg)
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("unable to delete PodGroup: %w", err)
	}
	return nil
}

func (pc *PytorchJob) FilterServicesForReplicaType(services []*v1.Service, replicaType string) ([]*v1.Service, error) {
	var result []*v1.Service

	replicaSelector := &metav1.LabelSelector{
		MatchLabels: make(map[string]string),
	}

	replicaSelector.MatchLabels["pytorch-replica-type"] = replicaType

	for _, service := range services {
		selector, err := metav1.LabelSelectorAsSelector(replicaSelector)
		if err != nil {
			return nil, err
		}
		if !selector.Matches(labels.Set(service.Labels)) {
			continue
		}
		result = append(result, service)
	}
	return result, nil
}

func (j *PytorchJob) ManagedByQueue(ctx context.Context, obj client.Object) bool {
	// Older PyTorchJobs can lose their Queuing condition after admission.
	ann := obj.GetAnnotations()
	if queueprefix.ValueNonEmpty(ann, jobDequeueTime) != "" || ann[QueueAnnotation] == "true" {
		return true
	}
	return kubeflowManagedByQueue(obj, j.managedAllJobs)
}

func NewPytorchJobReconciler(cli client.Client, config *rest.Config, scheme *runtime.Scheme, managedAllJobs bool, args string) framework.JobHandle {
	c := kubernetes.NewForConfigOrDie(config)
	j := &PytorchJob{c: cli,
		managedAllJobs: managedAllJobs,
		podControl:     control.RealPodControl{KubeClient: c, Recorder: record.NewBroadcaster().NewRecorder(scheme, v1.EventSource{Component: "pytorch-operator-extension"})},
		svcControl:     control.RealServiceControl{KubeClient: c, Recorder: record.NewBroadcaster().NewRecorder(scheme, v1.EventSource{Component: "pytorch-operator-extension"})},
	}
	return newKubeflowHandle(scheme, j, &trainingv1.PyTorchJobList{}, j.ManagedByQueue, args)
}
