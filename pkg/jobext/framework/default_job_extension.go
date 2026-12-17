package framework

import (
	"context"

	"github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	queueutils "github.com/koordinator-sh/koord-queue/pkg/utils"
	"github.com/koordinator-sh/koord-queue/pkg/utils/queueprefix"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type GenericJobExtensionImpl struct {
	GenericJob
	managedByQueue func(ctx context.Context, obj client.Object) bool
}

var _ RequeueJobExtension = &GenericJobExtensionImpl{}

// func NewGenericJobExtension() GenericJobExtension {
// 	return &GenericJobExtensionImpl{
// 		GenericJob: &AnnotationSuspendJob{},
// 	}
// }

func NewGenericJobExtensionWithJob(adaptor GenericJob, managedByQueue func(ctx context.Context, obj client.Object) bool) GenericJobExtension {
	return &GenericJobExtensionImpl{
		GenericJob:     adaptor,
		managedByQueue: managedByQueue,
	}
}

func (d *GenericJobExtensionImpl) SupportReservation() (GenericReservationJobExtension, bool) {
	rext, ok := d.GenericJob.(GenericReservationJobExtension)
	return rext, ok
}

func (d *GenericJobExtensionImpl) SupportNetworkAware() (NetworkAwareJobExtension, bool) {
	rext, ok := d.GenericJob.(NetworkAwareJobExtension)
	return rext, ok
}

func (d *GenericJobExtensionImpl) ManagedByQueue(ctx context.Context, obj client.Object) bool {
	return d.managedByQueue(ctx, obj)
}

// queueNameProvider supplies a workload's native queue selection, when available.
type queueNameProvider interface {
	QueueName(client.Object) string
}

func (d *GenericJobExtensionImpl) QueueName(obj client.Object) string {
	if job, ok := d.GenericJob.(queueNameProvider); ok {
		return job.QueueName(obj)
	}
	return ""
}

func queueUnitAnnotations(ext GenericJobExtension, obj client.Object) map[string]string {
	annotations := obj.GetAnnotations()
	provider, ok := ext.(queueNameProvider)
	if !ok || queueprefix.Has(annotations, queueutils.AnnotationQueueName) {
		return annotations
	}
	if name := provider.QueueName(obj); name != "" {
		annotations = util.MapCopy(annotations)
		queueprefix.Set(annotations, queueutils.AnnotationQueueName, name)
	}
	return annotations
}

// func (d *GenericJobExtensionImpl) OnQueueUnitDequeued(ctx context.Context, obj client.Object, queueUnit *v1alpha1.QueueUnit, cli client.Client) error {
// 	return d.Resume(ctx, obj, cli)
// }

func (d *GenericJobExtensionImpl) OnQueueUnitRunningTimeout(ctx context.Context, obj client.Object, queueUnit *v1alpha1.QueueUnit, cli client.Client) error {
	err := d.Suspend(ctx, obj, cli)
	if err != nil {
		return err
	}

	return nil
}

func (d *GenericJobExtensionImpl) OnQueueUnitBackoffTimeout(ctx context.Context, obj client.Object, queueUnit *v1alpha1.QueueUnit, cli client.Client) error {
	if job, ok := d.GenericJob.(QueuingConditionSetter); ok && queueutils.IsJobStartupBackoff(queueUnit) {
		return PatchQueuingCondition(ctx, cli, obj, job, corev1.ConditionTrue)
	}
	return nil
}

// QueuingConditionSetter is implemented by jobs that expose Queuing in their status.
type QueuingConditionSetter interface {
	SetQueuingCondition(client.Object, corev1.ConditionStatus, string) bool
}

// PatchQueuingCondition writes the queue's condition on enqueue and dequeue.
func PatchQueuingCondition(ctx context.Context, cli client.Client, obj client.Object, job QueuingConditionSetter, status corev1.ConditionStatus) error {
	message := "Job Enqueued"
	if status == corev1.ConditionFalse {
		message = "Job Dequeued"
	}
	updated := obj.DeepCopyObject().(client.Object)
	if !job.SetQueuingCondition(updated, status, message) {
		return nil
	}
	// A merge patch replaces the conditions list. Retry on conflict if the job operator wrote a newer status.
	return cli.Status().Patch(ctx, updated, client.MergeFromWithOptions(obj, client.MergeFromWithOptimisticLock{}))
}

func (d *GenericJobExtensionImpl) GetRelatedQueueUnit(ctx context.Context, obj client.Object, client client.Client) (*v1alpha1.QueueUnit, error) {
	var qu = &v1alpha1.QueueUnit{}
	suffix := d.QueueUnitSuffix()
	if suffix != "" {
		suffix = "-" + suffix
	}
	err := client.Get(context.Background(), types.NamespacedName{Namespace: obj.GetNamespace(), Name: (obj.GetName() + suffix)}, qu)
	return qu, err
}

func (d *GenericJobExtensionImpl) GetRelatedJob(ctx context.Context, qu *v1alpha1.QueueUnit, client client.Client) client.Object {
	object := d.Object()
	_ = client.Get(context.Background(), types.NamespacedName{Namespace: qu.GetNamespace(), Name: qu.GetName()}, object)
	return object
}
