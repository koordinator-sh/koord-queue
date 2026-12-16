package handles

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	koordinatorschedulerv1alpha1 "github.com/koordinator-sh/apis/scheduling/v1alpha1"
	networkv1alpha1 "github.com/koordinator-sh/koord-queue/pkg/jobext/apis/networkaware/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	"github.com/kubeflow/common/pkg/controller.v1/control"
	trainingv1 "github.com/kubeflow/training-operator/pkg/apis/kubeflow.org/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const QueueAnnotation = "scheduling.x-k8s.io/suspend"

// TfJob handles training-operator jobs.
type TfJob struct {
	c          client.Client
	podControl control.RealPodControl
	svcControl control.RealServiceControl

	managedAllJobs bool

	kubeflowJob
}

func (j *TfJob) Object() client.Object {
	return &trainingv1.TFJob{}
}
func (j *TfJob) DeepCopy(o client.Object) client.Object {
	job, _ := o.(*trainingv1.TFJob)
	return job.DeepCopy()
}

func (j *TfJob) GVK() schema.GroupVersionKind {
	return trainingv1.SchemeGroupVersion.WithKind(trainingv1.TFJobKind)
}

func (j *TfJob) QueueUnitSuffix() string {
	if os.Getenv("PAI_ENV") != "" {
		return ""
	}
	return "tf-qu"
}

func (j *TfJob) Priority(ctx context.Context, obj client.Object) (string, *int32) {
	return kubeflowPriority(ctx, obj, j.c)
}

func (j *TfJob) Enqueue(ctx context.Context, obj client.Object, cli client.Client) error {
	return j.enqueue(ctx, obj, cli, j.QueueUnitSuffix())
}

func (j *TfJob) Suspend(ctx context.Context, obj client.Object, cli client.Client) error {
	job := obj.(*trainingv1.TFJob)
	wasSuspended := ptr.Deref(job.Spec.RunPolicy.Suspend, false)
	if err := j.kubeflowJob.Suspend(ctx, obj, cli); err != nil {
		return err
	}
	if !needsLegacyPodReclaim(job, wasSuspended) {
		return nil
	}
	return j.deleteJobResources(job)
}

func (tc *TfJob) deleteJobResources(tfjob *trainingv1.TFJob) error {
	pods, err := tc.GetPodsForJob(tfjob)
	if err != nil {
		klog.V(3).Infof("getPodsForTfjob error %v", err)
		return err
	}

	filteredPods := []*v1.Pod{}
	for _, p := range pods {
		if role := p.Labels["replica-type"]; role == util.AIMASTERROLENAME || role == "master" {
			continue
		}
		filteredPods = append(filteredPods, p)
	}

	services, err := tc.GetServicesForJob(tfjob)

	if err != nil {
		klog.V(3).Infof("getServicesForTfjob error %v", err)
		return err
	}

	if err := tc.deletePodsAndServices(tfjob, filteredPods, services); err != nil {
		return err
	}

	if err := tc.DeletePodGroup(tfjob); err != nil {
		return err
	}
	return nil
}

func (jc *TfJob) GenLabels(jobName string) map[string]string {
	groupName := "kubeflow.org"
	return map[string]string{
		"group-name": groupName,
		"job-name":   strings.ReplaceAll(jobName, "/", "-"),
	}
}

func (r *TfJob) GetPodsForJob(obj interface{}) ([]*v1.Pod, error) {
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
		fresh := &trainingv1.TFJob{}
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

func (r *TfJob) GetServicesForJob(obj interface{}) ([]*v1.Service, error) {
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
		fresh := &trainingv1.TFJob{}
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

func (pc *TfJob) deletePodsAndServices(job *trainingv1.TFJob, pods []*v1.Pod, services []*v1.Service) error {
	if len(pods) == 0 {
		return nil
	}

	for _, pod := range pods {
		if err := pc.podControl.DeletePod(pod.Namespace, pod.Name, job); err != nil {
			return err
		}
	}

	rt := strings.ToLower(string(trainingv1.TFJobReplicaTypeMaster))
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

func (r *TfJob) DeletePodGroup(job metav1.Object) error {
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

func (pc *TfJob) FilterServicesForReplicaType(services []*v1.Service, replicaType string) ([]*v1.Service, error) {
	var result []*v1.Service

	replicaSelector := &metav1.LabelSelector{
		MatchLabels: make(map[string]string),
	}

	replicaSelector.MatchLabels["tf-replica-type"] = replicaType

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

func (j *TfJob) ManagedByQueue(ctx context.Context, obj client.Object) bool {
	return kubeflowManagedByQueue(obj, j.managedAllJobs)
}

type tfOption struct {
	RunningTimeout        *time.Duration `yaml:"runningTimeout,omitempty"`
	BackoffTimeout        *time.Duration `yaml:"backoffTimeout,omitempty"`
	PartialRunningTimeout *time.Duration `yaml:"partialRunningTimeout,omitempty"`
}

func NewTfJobReconciler(cli client.Client, config *rest.Config, scheme *runtime.Scheme, managedAllJobs bool, args string) framework.JobHandle {
	c := kubernetes.NewForConfigOrDie(config)
	j := &TfJob{c: cli,
		managedAllJobs: managedAllJobs,
		podControl:     control.RealPodControl{KubeClient: c, Recorder: record.NewBroadcaster().NewRecorder(scheme, v1.EventSource{Component: "tf-operator-extension"})},
		svcControl:     control.RealServiceControl{KubeClient: c, Recorder: record.NewBroadcaster().NewRecorder(scheme, v1.EventSource{Component: "tf-operator-extension"})},
	}
	return newKubeflowHandle(scheme, j, &trainingv1.TFJobList{}, j.ManagedByQueue, args)
}

var _ framework.GenericReservationJobExtension = &TfJob{}
var _ framework.NetworkAwareJobExtension = &TfJob{}

func (j *TfJob) Reservation(ctx context.Context, obj client.Object) ([]koordinatorschedulerv1alpha1.Reservation, error) {
	netNs, netName := j.GetNetworkTopologyNamespaceName(ctx, obj)
	return kubeflowReservations(ctx, obj, j.GVK(), framework.Suffix, netNs, netName), nil
}

func (j *TfJob) GetNetworkTopologyNamespaceName(ctx context.Context, o client.Object) (string, string) {
	job, ok := o.(*trainingv1.TFJob)
	if !ok {
		return "", ""
	}
	masterTemplate := job.Spec.TFReplicaSpecs[trainingv1.TFJobReplicaTypeMaster]
	if masterTemplate == nil {
		return "", ""
	}
	crNs, crName := masterTemplate.Template.Labels["network-topology-job-namespace"], masterTemplate.Template.Labels["network-topology-job-name"]
	if crName == "" {
		return "", ""
	}
	return crNs, crName
}

func (j *TfJob) GetJobNetworkTopologyCR(ctx context.Context, o client.Object, client client.Client) (jnt *networkv1alpha1.JobNetworkTopology, err error) {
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
