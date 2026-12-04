package admissioncontroller

import (
	"context"
	"testing"

	v1alpha1 "github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/jobext/util"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/assert"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestBuildXorAdmit(t *testing.T) {
	// 创建测试用的 AdmissionController 实例
	controller := &AdmissionControlelr{
		cli: nil, // 在单元测试中，不需要实际的 client.Client
	}

	// 准备测试用的 admissions 数据
	admissions := []v1alpha1.Admission{
		{
			Name:     "podset-1",
			Replicas: 2,
		},
		{
			Name:     "podset-2",
			Replicas: 1,
		},
	}

	// 准备 admitted 和 unadmitted 的 Pod 映射
	admitted := map[string][]*corev1.Pod{
		"podset-1": {
			{ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Labels: map[string]string{"scheduler-admission": "true"}}},
		},
		"podset-2": {
			{ObjectMeta: metav1.ObjectMeta{Name: "pod-3", Labels: map[string]string{"scheduler-admission": "true"}}},
			{ObjectMeta: metav1.ObjectMeta{Name: "pod-4", Labels: map[string]string{"scheduler-admission": "true"}}},
		},
	}

	unadmitted := map[string][]*corev1.Pod{
		"podset-1": {
			{ObjectMeta: metav1.ObjectMeta{Name: "pod-2"}},
		},
	}

	// 调用 buildXorAdmit 方法
	xorAdmit := controller.buildXorAdmit(admissions, admitted, unadmitted)

	// 验证结果是否符合预期
	assert.Equal(t, 1, len(xorAdmit["podset-1"]))
	assert.Equal(t, "pod-2", xorAdmit["podset-1"][0].Name)

	assert.Equal(t, 1, len(xorAdmit["podset-2"]))
	assert.Equal(t, "pod-3", xorAdmit["podset-2"][0].Name)
}

func TestReconcileRevokesPodAdmissionAfterGrantCleared(t *testing.T) {
	ctx := context.Background()
	g := gomega.NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(gomega.Succeed())
	g.Expect(v1alpha1.AddToScheme(scheme)).To(gomega.Succeed())
	qu := &v1alpha1.QueueUnit{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "workload"},
		Status: v1alpha1.QueueUnitStatus{
			Admissions: []v1alpha1.Admission{{Name: "worker", Replicas: 3}},
		},
	}
	quKey := client.ObjectKeyFromObject(qu)
	objects := []client.Object{qu}
	pods := []struct {
		name, grant, node, want string
		phase                   corev1.PodPhase
	}{
		{name: "admitted", grant: "true", want: "false"},
		{name: "bound", grant: "true", node: "node-1", want: "true"},
		{name: "finished", grant: "true", phase: corev1.PodSucceeded, want: "true"},
		{name: "waiting", grant: "false", want: "false"},
		{name: "unlabeled"},
	}
	for _, pod := range pods {
		obj := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: qu.Namespace,
				Name:      pod.name,
				Annotations: map[string]string{
					util.RelatedQueueUnitAnnoKey: quKey.String(),
					util.RelatedPodSetAnnoKey:    "worker",
				},
			},
			Spec:   corev1.PodSpec{NodeName: pod.node},
			Status: corev1.PodStatus{Phase: pod.phase},
		}
		if pod.grant != "" {
			obj.Labels = map[string]string{util.SchedulerAdmissionLabelKey: pod.grant}
		}
		objects = append(objects, obj)
	}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(qu).WithObjects(objects...).
		WithIndex(&corev1.Pod{}, util.RelatedQueueUnitCacheFields, func(obj client.Object) []string {
			return []string{obj.GetAnnotations()[util.RelatedQueueUnitAnnoKey]}
		}).Build()
	g.Expect(cli.Get(ctx, quKey, qu)).To(gomega.Succeed())
	qu.Status.Admissions = nil
	g.Expect(cli.Status().Update(ctx, qu)).To(gomega.Succeed())

	controller := NewAdmissionController(cli, nil)
	_, err := controller.Reconcile(ctx, ctrl.Request{NamespacedName: quKey})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for _, pod := range pods {
		var got corev1.Pod
		g.Expect(cli.Get(ctx, client.ObjectKey{Namespace: qu.Namespace, Name: pod.name}, &got)).To(gomega.Succeed())
		assert.Equal(t, pod.want, got.Labels[util.SchedulerAdmissionLabelKey], "Pod %s", pod.name)
	}
}
