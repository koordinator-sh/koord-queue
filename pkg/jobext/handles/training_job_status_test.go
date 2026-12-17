package handles

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/koordinator-sh/koord-queue/pkg/jobext/framework"
)

func TestTrainingJobObservedStatus(t *testing.T) {
	for _, adapter := range []framework.GenericJob{&PytorchJob{}, &TfJob{}, &mpiJob{}} {
		t.Run(fmt.Sprintf("%T", adapter), func(t *testing.T) {
			for _, tc := range []struct {
				condition, value, annotation string
				nativeSuspend                bool
				want                         framework.JobStatus
			}{
				{"Running", "False", "false", false, framework.Pending},
				{"Scheduled", "Unknown", "false", false, framework.Pending},
				{"Running", "True", "false", false, framework.Running},
				{"Running", "True", "true", false, framework.Queuing},
				{"Succeeded", "True", "true", false, framework.Succeeded},
				{"Running", "False", "false", true, framework.Queuing},
			} {
				job := adapter.Object()
				data := fmt.Sprintf(`{"spec":{"runPolicy":{"suspend":%t}},"status":{"conditions":[{"type":"Queuing","status":"False"},{"type":%q,"status":%q}]}}`, tc.nativeSuspend, tc.condition, tc.value)
				if err := json.Unmarshal([]byte(data), job); err != nil {
					t.Fatal(err)
				}
				job.SetAnnotations(map[string]string{QueueAnnotation: tc.annotation})
				got, _ := adapter.GetJobStatus(t.Context(), job, nil)
				if got != tc.want {
					t.Errorf("%s=%s, suspend annotation=%s, native suspend=%t: got %v, want %v",
						tc.condition, tc.value, tc.annotation, tc.nativeSuspend, got, tc.want)
				}
			}
		})
	}
}
