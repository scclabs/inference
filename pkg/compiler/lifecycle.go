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
	// ReasonAutoStoppedByIdle records an automatic stop triggered by idleStopSeconds.
	ReasonAutoStoppedByIdle = "AutoStoppedByIdle"
)

// LifecycleEvaluation summarizes whether an InferenceDeployment should be automatically
// stopped based on spec.lifecycle and when the controller should next re-check.
type LifecycleEvaluation struct {
	ShouldStop   bool
	Reason       string
	Message      string
	RequeueAfter time.Duration
}

// EvaluateLifecycle checks TTLSecondsAfterReady and IdleStopSeconds against status
// timestamps at now, returning either an immediate stop decision or the earliest
// remaining duration until expiration.
func EvaluateLifecycle(svc *v1.InferenceDeployment, now time.Time) LifecycleEvaluation {
	lc := svc.Spec.Lifecycle
	if lc == nil || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return LifecycleEvaluation{}
	}

	var nextCheck time.Duration
	recordNext := func(rem time.Duration) {
		if rem <= 0 {
			return
		}
		if nextCheck == 0 || rem < nextCheck {
			nextCheck = rem
		}
	}

	if lc.TTLSecondsAfterReady != nil && *lc.TTLSecondsAfterReady > 0 && svc.Status.ReadySince != nil {
		ttl := time.Duration(*lc.TTLSecondsAfterReady) * time.Second
		elapsed := now.Sub(svc.Status.ReadySince.Time)
		if elapsed >= ttl {
			return LifecycleEvaluation{
				ShouldStop: true,
				Reason:     ReasonAutoStoppedByTTL,
				Message: fmt.Sprintf("Automatically stopped after reaching ttlSecondsAfterReady (%ds)",
					*lc.TTLSecondsAfterReady),
			}
		}
		recordNext(ttl - elapsed)
	}

	if lc.IdleStopSeconds != nil && *lc.IdleStopSeconds > 0 {
		ref := svc.Status.LastActiveTime
		if ref == nil {
			ref = svc.Status.ReadySince
		}
		if ref != nil {
			idleLimit := time.Duration(*lc.IdleStopSeconds) * time.Second
			elapsed := now.Sub(ref.Time)
			if elapsed >= idleLimit {
				return LifecycleEvaluation{
					ShouldStop: true,
					Reason:     ReasonAutoStoppedByIdle,
					Message: fmt.Sprintf("Automatically stopped after exceeding idleStopSeconds (%ds)",
						*lc.IdleStopSeconds),
				}
			}
			recordNext(idleLimit - elapsed)
		}
	}

	return LifecycleEvaluation{RequeueAfter: nextCheck}
}
