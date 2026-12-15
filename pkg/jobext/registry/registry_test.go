package registry

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestTrainingExtensionsShareScheme(t *testing.T) {
	scheme := runtime.NewScheme()
	cli := fake.NewClientBuilder().WithScheme(scheme).Build()
	config := &rest.Config{Host: "https://localhost"}
	for name, kind := range map[string]string{"tfjob": "TFJob", "pytorchjob": "PyTorchJob", "mpijob": "MPIJob"} {
		factory, ok := Registry[name]
		if !ok {
			t.Fatalf("missing %s extension", name)
		}
		handle := factory(cli, config, scheme, false, "")
		job := handle.GetHandle()
		gvk, err := apiutil.GVKForObject(job.Object(), scheme)
		if err != nil || gvk != job.GVK() || gvk.Kind != kind || gvk.GroupVersion().String() != "kubeflow.org/v1" {
			t.Fatalf("%s registered as %v, want kubeflow.org/v1 %s (error %v)", name, gvk, kind, err)
		}
	}
}
