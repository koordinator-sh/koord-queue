package handles

import (
	"fmt"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RecheckDeletionTimestamp returns a CanAdopt() function to recheck deletion.
//
// The CanAdopt() function calls getObject() to fetch the latest value,
// and denies adoption attempts if that object has a non-nil DeletionTimestamp.
func RecheckDeletionTimestamp(getObject func() (metav1.Object, error)) func() error {
	return func() error {
		obj, err := getObject()
		if err != nil {
			return fmt.Errorf("can't recheck DeletionTimestamp: %v", err)
		}
		if obj.GetDeletionTimestamp() != nil {
			return fmt.Errorf("%v/%v has just been deleted at %v", obj.GetNamespace(), obj.GetName(), obj.GetDeletionTimestamp())
		}
		return nil
	}
}

func positionQueuingCondition[T any](conditions []T, index int, status v1.ConditionStatus) {
	last := len(conditions) - 1
	if status == v1.ConditionTrue {
		queued := conditions[index]
		copy(conditions[index:], conditions[index+1:])
		conditions[last] = queued
	} else if index == last && last > 0 {
		conditions[last-1], conditions[last] = conditions[last], conditions[last-1]
	}
}

func modifyGroupLabelsOrAnnotations(mp map[string]string, key string, suffix string) {
	if value, ok := mp[key]; ok {
		mp[key] = fmt.Sprintf("%v-%v", value, suffix)
	}
}
