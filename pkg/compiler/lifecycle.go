/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package compiler

import (
	"fmt"
	"time"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// ReasonAutoStoppedByTTL records an automatic stop triggered by ttlSecondsAfterReady.
	ReasonAutoStoppedByTTL = "AutoStoppedByTTL"
)

// LifecycleEvaluation summarizes whether an InferenceDeployment should be automatically
// stopped based on spec.ttlSecondsAfterReady and when the controller should next re-check.
type LifecycleEvaluation struct {
	ShouldStop   bool
	Reason       string
	Message      string
	RequeueAfter time.Duration
}

// EvaluateLifecycle checks spec.ttlSecondsAfterReady against status.readySince at now,
// returning either an immediate stop decision or the remaining duration until expiration.
func EvaluateLifecycle(svc *v1.InferenceDeployment, now time.Time) LifecycleEvaluation {
	if svc == nil || svc.Spec.Suspend || svc.Spec.TTLSecondsAfterReady == nil || *svc.Spec.TTLSecondsAfterReady <= 0 {
		return LifecycleEvaluation{}
	}
	if svc.Status.ReadySince == nil {
		return LifecycleEvaluation{}
	}
	limitSec := *svc.Spec.TTLSecondsAfterReady
	elapsed := max(now.Sub(svc.Status.ReadySince.Time), 0)
	const maxDurationSec = (1<<63 - 1) / int64(time.Second)
	elapsedSec := int64(elapsed / time.Second)
	if elapsedSec >= limitSec {
		return LifecycleEvaluation{
			ShouldStop: true,
			Reason:     ReasonAutoStoppedByTTL,
			Message:    fmt.Sprintf("Automatically stopped after reaching ttlSecondsAfterReady (%ds)", limitSec),
		}
	}
	remSec := limitSec - elapsedSec
	if remSec >= maxDurationSec {
		return LifecycleEvaluation{RequeueAfter: time.Duration(maxDurationSec) * time.Second}
	}
	rem := max(time.Duration(remSec)*time.Second-(elapsed%time.Second), time.Second)
	return LifecycleEvaluation{RequeueAfter: rem}
}
