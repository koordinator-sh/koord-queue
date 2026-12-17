package handles

import (
	"context"
	"os"

	koordsched "github.com/koordinator-sh/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
	trainingv1 "github.com/kubeflow/training-operator/pkg/apis/kubeflow.org/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Training Operator v1.9 injects kubectl-delivery into every launcher after
// admission. Include its requests in the QueueUnit and reservation templates only.
func mpiLauncherInitContainer() corev1.Container {
	requests := corev1.ResourceList{
		corev1.ResourceCPU:              resource.MustParse("100m"),
		corev1.ResourceMemory:           resource.MustParse("512Mi"),
		corev1.ResourceEphemeralStorage: resource.MustParse("5Gi"),
	}
	return corev1.Container{
		Name: "kubectl-delivery", Image: "ghcr.io/kubeflow/training-v1/kubectl-delivery:latest",
		Resources: corev1.ResourceRequirements{Requests: requests, Limits: requests.DeepCopy()},
	}
}

// mpiJob handles the Training Operator's kubeflow.org/v1 MPIJob.
type mpiJob struct {
	kubeflowJob
	c         client.Client
	manageAll bool
}

func (j *mpiJob) Object() client.Object { return &trainingv1.MPIJob{} }
func (j *mpiJob) DeepCopy(obj client.Object) client.Object {
	return obj.(*trainingv1.MPIJob).DeepCopy()
}
func (j *mpiJob) GVK() schema.GroupVersionKind {
	return trainingv1.MPIJobSchemeGroupVersionKind
}

func (j *mpiJob) QueueUnitSuffix() string {
	if os.Getenv("PAI_ENV") != "" {
		return ""
	}
	return "mpi-qu"
}

func (j *mpiJob) Priority(ctx context.Context, obj client.Object) (string, *int32) {
	return kubeflowPriority(ctx, obj, j.c)
}

func (j *mpiJob) ManagedByQueue(_ context.Context, obj client.Object) bool {
	return kubeflowManagedByQueue(obj, j.manageAll)
}

func (j *mpiJob) Enqueue(ctx context.Context, obj client.Object, cli client.Client) error {
	return j.enqueue(ctx, obj, cli, j.QueueUnitSuffix())
}

func (j *mpiJob) Reservation(ctx context.Context, obj client.Object) ([]koordsched.Reservation, error) {
	return kubeflowReservations(ctx, obj, j.GVK(), j.QueueUnitSuffix(), "", ""), nil
}

func NewMPIJobReconciler(cli client.Client, _ *rest.Config, scheme *runtime.Scheme, manageAllJobs bool, args string) framework.JobHandle {
	j := &mpiJob{c: cli, manageAll: manageAllJobs}
	return newKubeflowHandle(scheme, j, &trainingv1.MPIJobList{}, j.ManagedByQueue, args)
}
