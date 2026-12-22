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
	if svc == nil {
		return LifecycleEvaluation{}
	}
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

	// Compare elapsed whole seconds directly against int64 limits to prevent
	// time.Duration(*limit) * time.Second nanosecond overflow (> ~292 years).
	const maxDurationSec = (1<<63 - 1) / int64(time.Second)
	remainingDuration := func(limitSec int64, elapsed time.Duration) (expired bool, rem time.Duration) {
		elapsedSec := int64(elapsed / time.Second)
		if elapsedSec >= limitSec {
			return true, 0
		}
		remSec := min(limitSec-elapsedSec, maxDurationSec)
		rem = max(time.Duration(remSec)*time.Second-(elapsed%time.Second), time.Second)
		return false, rem
	}

	if lc.TTLSecondsAfterReady != nil && *lc.TTLSecondsAfterReady > 0 && svc.Status.ReadySince != nil {
		elapsed := now.Sub(svc.Status.ReadySince.Time)
		if expired, rem := remainingDuration(*lc.TTLSecondsAfterReady, elapsed); expired {
			return LifecycleEvaluation{
				ShouldStop: true,
				Reason:     ReasonAutoStoppedByTTL,
				Message: fmt.Sprintf("Automatically stopped after reaching ttlSecondsAfterReady (%ds)",
					*lc.TTLSecondsAfterReady),
			}
		} else {
			recordNext(rem)
		}
	}

	if lc.IdleStopSeconds != nil && *lc.IdleStopSeconds > 0 {
		ref := svc.Status.LastActiveTime
		if ref == nil {
			ref = svc.Status.ReadySince
		}
		if ref != nil {
			elapsed := now.Sub(ref.Time)
			if expired, rem := remainingDuration(*lc.IdleStopSeconds, elapsed); expired {
				return LifecycleEvaluation{
					ShouldStop: true,
					Reason:     ReasonAutoStoppedByIdle,
					Message: fmt.Sprintf("Automatically stopped after exceeding idleStopSeconds (%ds)",
						*lc.IdleStopSeconds),
				}
			} else {
				recordNext(rem)
			}
		}
	}

	return LifecycleEvaluation{RequeueAfter: nextCheck}
}
