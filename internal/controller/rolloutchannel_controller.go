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

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/metrics"
	"github.com/scclabs/infersvc/internal/rollout"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	rolloutChannelServiceIndex = "spec.rolloutServiceRef"
	rolloutProtocolNCCL        = "nccl-rdma"
	rolloutProtocolNIXL        = "nixl-rdma"
	rolloutTransientRetryDelay = 10 * time.Second
)

// RolloutChannelReconciler coordinates RL actor-to-inference rollout weight barriers
// across all Ready Pod endpoints of an RLRollout InferenceService.
type RolloutChannelReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	Recorder                events.EventRecorder
	Coordinator             rollout.Coordinator
	MaxConcurrentReconciles int
	ShardID                 int
	TotalShards             int
	DefaultTrainTaskGroup   string
	DefaultTrainTaskKind    string
	UseTLS                  bool
}

func (r *RolloutChannelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !OwnsShard(req.Namespace, req.Name, r.ShardID, r.TotalShards) {
		return ctrl.Result{}, nil
	}

	var ch v1.RolloutChannel
	if err := r.Get(ctx, req.NamespacedName, &ch); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !ch.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := ch.Status.DeepCopy()
	ch.Status.ObservedGeneration = ch.Generation

	if msg := validateRolloutChannelTransport(&ch); msg != "" {
		return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, "InvalidTransport", msg, true)
	}

	trainNS := defaultNamespace(ch.Spec.TrainTaskRef.Namespace, ch.Namespace)
	svcNS, targetSvc, faultReason, faultMsg, deleteCM, err := r.resolveAndAuthorizeRolloutTargets(ctx, &ch, trainNS)
	if err != nil {
		return ctrl.Result{}, err
	}
	if faultReason != "" {
		return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, faultReason, faultMsg, deleteCM)
	}

	protocol := ch.Spec.Transport.Protocol
	if protocol == "" {
		protocol = rolloutProtocolNCCL
	}
	sleepLevel := ch.Spec.Transport.SleepLevel
	if sleepLevel == 0 {
		sleepLevel = 1
	}

	endpoints, err := r.resolveRolloutEndpoints(ctx, svcNS, &targetSvc)
	if err != nil {
		return ctrl.Result{}, err
	}

	if ch.Spec.TargetPolicyVersion != "" && ch.Spec.TargetPolicyVersion != ch.Status.ActivePolicyVersion {
		res, done, err := r.advanceRolloutSync(ctx, &ch, origStatus, svcNS, protocol, sleepLevel, endpoints)
		if err != nil || !done {
			return res, err
		}
	}

	channelDoc := map[string]any{
		"trainTask":     v1.ObjectRef{Namespace: trainNS, Name: ch.Spec.TrainTaskRef.Name},
		"rolloutPool":   v1.ObjectRef{Namespace: svcNS, Name: ch.Spec.RolloutServiceRef.Name},
		"protocol":      protocol,
		"sleepLevel":    sleepLevel,
		"policyVersion": ch.Status.ActivePolicyVersion,
		"endpoints":     endpoints,
	}
	if ch.Spec.CheckpointPath != "" {
		channelDoc["checkpointPath"] = ch.Spec.CheckpointPath
	}
	if ch.Spec.Transport.Rendezvous != nil {
		channelDoc["rendezvous"] = ch.Spec.Transport.Rendezvous
	}
	payload, _ := json.Marshal(channelDoc)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ch.Name + "-rollout",
			Namespace: ch.Namespace,
			Labels:    map[string]string{v1.LabelManagedBy: v1.ManagedBy},
		},
		Data: map[string]string{"channel.json": string(payload)},
	}
	if err := applyConfigMapIfChanged(ctx, r.Client, r.Scheme, &ch, cm); err != nil {
		return ctrl.Result{}, err
	}

	ch.Status.Phase = v1.RolloutChannelServing
	ch.Status.Message = ""
	meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Serving",
		Message: "Rollout channel synchronized", ObservedGeneration: ch.Generation,
	})
	if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
		return ctrl.Result{}, r.Status().Update(ctx, &ch)
	}
	return ctrl.Result{}, nil
}

func validateRolloutChannelTransport(ch *v1.RolloutChannel) string {
	if ch.Spec.Transport.DrainTimeoutSeconds < 0 {
		return "spec.transport.drainTimeoutSeconds must be non-negative"
	}
	if p := ch.Spec.Transport.Protocol; p != "" && p != rolloutProtocolNCCL && p != rolloutProtocolNIXL {
		return fmt.Sprintf("Unsupported rollout transport protocol %q", p)
	}
	if lvl := ch.Spec.Transport.SleepLevel; lvl != 0 && lvl != 1 && lvl != 2 {
		return fmt.Sprintf("spec.transport.sleepLevel must be 1 or 2, got %d", lvl)
	}
	if rdzv := ch.Spec.Transport.Rendezvous; rdzv != nil && rdzv.MasterPort != 0 && (rdzv.MasterPort < 1 || rdzv.MasterPort > 65535) {
		return fmt.Sprintf("spec.transport.rendezvous.masterPort %d must be in [1, 65535]", rdzv.MasterPort)
	}
	return ""
}

func (r *RolloutChannelReconciler) resolveAndAuthorizeRolloutTargets(
	ctx context.Context,
	ch *v1.RolloutChannel,
	trainNS string,
) (svcNS string, targetSvc v1.InferenceService, faultReason, faultMsg string, deleteCM bool, err error) {
	if trainNS != ch.Namespace {
		trainGroup := ch.Spec.TrainTaskAPIGroup
		if trainGroup == "" {
			trainGroup = r.DefaultTrainTaskGroup
		}
		if trainGroup == "" {
			trainGroup = trainJobAPIGroup
		}
		trainKind := ch.Spec.TrainTaskKind
		if trainKind == "" {
			trainKind = r.DefaultTrainTaskKind
		}
		if trainKind == "" {
			trainKind = "TrainTask"
		}
		allowed, authErr := checkReferenceGrants(ctx, r.reader(), ch.Namespace, v1.GroupVersion.Group,
			kindRolloutChannel, trainGroup, trainKind, trainNS, ch.Spec.TrainTaskRef.Name)
		if authErr != nil {
			return "", targetSvc, "", "", false, authErr
		}
		if !allowed {
			return "", targetSvc, crossNamespaceDeniedReason,
				fmt.Sprintf("Cross-namespace TrainTaskRef %s/%s is not authorized by target policy",
					trainNS, ch.Spec.TrainTaskRef.Name), true, nil
		}
	}

	svcNS = defaultNamespace(ch.Spec.RolloutServiceRef.Namespace, ch.Namespace)
	if getErr := r.Get(ctx, types.NamespacedName{Namespace: svcNS, Name: ch.Spec.RolloutServiceRef.Name}, &targetSvc); getErr != nil {
		if !apierrors.IsNotFound(getErr) {
			return "", targetSvc, "", "", false, getErr
		}
		if svcNS != ch.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, r.reader(), ch.Namespace, v1.GroupVersion.Group,
				kindRolloutChannel, v1.GroupVersion.Group, "InferenceService", svcNS, ch.Spec.RolloutServiceRef.Name)
			if authErr != nil {
				return "", targetSvc, "", "", false, authErr
			}
			if !allowed {
				return "", targetSvc, crossNamespaceDeniedReason,
					fmt.Sprintf("Cross-namespace RolloutServiceRef %s/%s is not authorized by target policy",
						svcNS, ch.Spec.RolloutServiceRef.Name), true, nil
			}
		}
		return "", targetSvc, "TargetNotFound",
			fmt.Sprintf("Rollout InferenceService %s/%s not found", svcNS, ch.Spec.RolloutServiceRef.Name), true, nil
	}

	if svcNS != ch.Namespace {
		allowed, authErr := authorizeCrossNamespace(ctx, r.reader(), ch.Namespace, v1.GroupVersion.Group,
			kindRolloutChannel, &targetSvc, v1.GroupVersion.Group, "InferenceService", svcNS, targetSvc.Name)
		if authErr != nil {
			return "", targetSvc, "", "", false, authErr
		}
		if !allowed {
			return "", targetSvc, crossNamespaceDeniedReason,
				fmt.Sprintf("Cross-namespace RolloutServiceRef %s/%s is not authorized by target policy",
					svcNS, targetSvc.Name), true, nil
		}
	}
	if targetSvc.Spec.PoolMode != v1.PoolModeRLRollout {
		return "", targetSvc, "InvalidPoolMode", "Target InferenceService poolMode must be RLRollout", true, nil
	}
	return svcNS, targetSvc, "", "", false, nil
}

// resolveRolloutEndpoints collects all Ready Pod IP endpoints for targetSvc from
// EndpointSlices, validating IPv4/IPv6 addresses (rejecting FQDN/external addresses
// to prevent SSRF) so multi-replica rollout pools receive per-Pod barrier broadcasts.
func (r *RolloutChannelReconciler) resolveRolloutEndpoints(
	ctx context.Context,
	svcNS string,
	targetSvc *v1.InferenceService,
) ([]string, error) {
	port := inferpack.EffectiveServingPort(targetSvc)
	scheme := "http://"
	if r.UseTLS {
		scheme = "https://"
	}

	var slicesList discoveryv1.EndpointSliceList
	if err := r.reader().List(ctx, &slicesList,
		client.InNamespace(svcNS),
		client.MatchingLabels{discoveryv1.LabelServiceName: targetSvc.Name},
	); err != nil && !isCRDNotInstalled(err) {
		return nil, fmt.Errorf("list EndpointSlices for %s/%s: %w", svcNS, targetSvc.Name, err)
	}

	seen := map[string]struct{}{}
	var out []string
	for i := range slicesList.Items {
		es := &slicesList.Items[i]
		// Reject FQDN EndpointSlices so external hostnames cannot be targeted by rollout HTTP calls.
		if es.AddressType != "" &&
			es.AddressType != discoveryv1.AddressTypeIPv4 &&
			es.AddressType != discoveryv1.AddressTypeIPv6 {
			continue
		}
		epPort := port
		for _, p := range es.Ports {
			if p.Port != nil && (p.Name == nil || *p.Name == "http") {
				epPort = *p.Port
				break
			}
		}
		for _, ep := range es.Endpoints {
			if ep.Conditions.Ready != nil && !*ep.Conditions.Ready {
				continue
			}
			// If TargetRef is present, only target Pods.
			if ep.TargetRef != nil && ep.TargetRef.Kind != "" && ep.TargetRef.Kind != "Pod" {
				continue
			}
			for _, addr := range ep.Addresses {
				if net.ParseIP(addr) == nil {
					continue
				}
				u := scheme + net.JoinHostPort(addr, strconv.Itoa(int(epPort)))
				if _, dup := seen[u]; !dup {
					seen[u] = struct{}{}
					out = append(out, u)
				}
			}
		}
	}
	slices.Sort(out)
	if len(out) == 0 {
		// Verify backing Service is managed by infersvc before falling back to ClusterIP DNS.
		var backingSvc corev1.Service
		if err := r.Get(ctx, types.NamespacedName{Namespace: svcNS, Name: targetSvc.Name}, &backingSvc); err == nil {
			if backingSvc.Labels[v1.LabelManagedBy] != v1.ManagedBy && backingSvc.Labels[v1.LabelService] != targetSvc.Name {
				return nil, nil
			}
		}
		out = []string{fmt.Sprintf("%s%s.%s.svc:%d", scheme, targetSvc.Name, svcNS, port)}
	}
	return out, nil
}

func (r *RolloutChannelReconciler) advanceRolloutSync(
	ctx context.Context,
	ch *v1.RolloutChannel,
	origStatus *v1.RolloutChannelStatus,
	svcNS, protocol string,
	sleepLevel int32,
	endpoints []string,
) (ctrl.Result, bool, error) {
	coord := r.Coordinator
	if coord == nil {
		coord = rollout.NoopCoordinator{}
	}
	flushKV := true
	if ch.Spec.Transport.FlushEPPAndEngineKVCache != nil {
		flushKV = *ch.Spec.Transport.FlushEPPAndEngineKVCache
	}
	syncReq := rollout.SyncRequest{
		Namespace:                svcNS,
		RolloutServiceName:       ch.Spec.RolloutServiceRef.Name,
		EngineEndpoints:          endpoints,
		Protocol:                 protocol,
		SleepLevel:               sleepLevel,
		TargetPolicyVersion:      ch.Spec.TargetPolicyVersion,
		CheckpointPath:           ch.Spec.CheckpointPath,
		Rendezvous:               ch.Spec.Transport.Rendezvous,
		DrainTimeout:             time.Duration(ch.Spec.Transport.DrainTimeoutSeconds) * time.Second,
		AbortInFlightOnTimeout:   ch.Spec.Transport.AbortInFlightOnTimeout,
		FlushEPPAndEngineKVCache: flushKV,
	}
	now := time.Now()
	_, isNoop := coord.(rollout.NoopCoordinator)
	if !isNoop {
		switch ch.Status.Phase {
		case "", v1.RolloutChannelIdle, v1.RolloutChannelServing, v1.RolloutChannelFaulted:
			startedAt := metav1.NewTime(now)
			ch.Status.SyncStartedAt = &startedAt
			ch.Status.Phase = v1.RolloutChannelDraining
			ch.Status.Message = fmt.Sprintf("Draining %d rollout endpoint(s) (sleepLevel=%d)", len(endpoints), sleepLevel)
			if err := coord.Drain(ctx, syncReq); err != nil {
				// Preserve channel ConfigMap on transient transport errors and retry after backoff.
				if fErr := r.faultChannel(ctx, ch, origStatus, "DrainFailed", err.Error(), false); fErr != nil {
					return ctrl.Result{}, false, fErr
				}
				return ctrl.Result{RequeueAfter: rolloutTransientRetryDelay}, false, nil
			}
			ch.Status.Phase = v1.RolloutChannelSyncingWeights
			ch.Status.Message = fmt.Sprintf("Syncing weights to %d rollout endpoint(s)", len(endpoints))
			if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
				if err := r.Status().Update(ctx, ch); err != nil {
					return ctrl.Result{}, false, err
				}
			}
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, false, nil
		case v1.RolloutChannelDraining, v1.RolloutChannelSyncingWeights:
			if err := coord.SyncWeights(ctx, syncReq); err != nil {
				if fErr := r.faultChannel(ctx, ch, origStatus, "WeightSyncFailed", err.Error(), false); fErr != nil {
					return ctrl.Result{}, false, fErr
				}
				return ctrl.Result{RequeueAfter: rolloutTransientRetryDelay}, false, nil
			}
			ch.Status.Phase = v1.RolloutChannelFlushingCache
			ch.Status.Message = fmt.Sprintf("Flushing KV cache and waking %d rollout endpoint(s)", len(endpoints))
			if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
				if err := r.Status().Update(ctx, ch); err != nil {
					return ctrl.Result{}, false, err
				}
			}
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, false, nil
		case v1.RolloutChannelFlushingCache:
			if err := coord.FlushCache(ctx, syncReq); err != nil {
				if fErr := r.faultChannel(ctx, ch, origStatus, "CacheFlushFailed", err.Error(), false); fErr != nil {
					return ctrl.Result{}, false, fErr
				}
				return ctrl.Result{RequeueAfter: rolloutTransientRetryDelay}, false, nil
			}
		}
	} else {
		startedAt := metav1.NewTime(now)
		ch.Status.SyncStartedAt = &startedAt
		if err := coord.Drain(ctx, syncReq); err != nil {
			return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "DrainFailed", err.Error(), false)
		}
		if err := coord.SyncWeights(ctx, syncReq); err != nil {
			return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "WeightSyncFailed", err.Error(), false)
		}
		if err := coord.FlushCache(ctx, syncReq); err != nil {
			return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "CacheFlushFailed", err.Error(), false)
		}
	}

	started := now
	if ch.Status.SyncStartedAt != nil && !ch.Status.SyncStartedAt.IsZero() {
		started = ch.Status.SyncStartedAt.Time
	}
	ch.Status.ActivePolicyVersion = ch.Spec.TargetPolicyVersion
	ch.Status.SyncedEndpoints = int32(len(endpoints))
	ch.Status.TotalSyncCount++
	ch.Status.LastSyncDurationMilliseconds = max(time.Since(started).Milliseconds(), 0)
	ch.Status.SyncStartedAt = nil
	recordEvent(r.Recorder, ch, corev1.EventTypeNormal, "PolicySynced", "SyncWeights",
		fmt.Sprintf("Synchronized rollout policy version %s across %d endpoint(s)", ch.Status.ActivePolicyVersion, len(endpoints)))
	return ctrl.Result{}, true, nil
}

func (r *RolloutChannelReconciler) faultChannel(
	ctx context.Context,
	ch *v1.RolloutChannel,
	origStatus *v1.RolloutChannelStatus,
	reason, msg string,
	deleteConfigMap bool,
) error {
	if deleteConfigMap {
		var existing corev1.ConfigMap
		err := r.Get(ctx, types.NamespacedName{Namespace: ch.Namespace, Name: ch.Name + "-rollout"}, &existing)
		if err == nil && metav1.IsControlledBy(&existing, ch) {
			if delErr := client.IgnoreNotFound(r.Delete(ctx, &existing)); delErr != nil {
				return delErr
			}
		} else if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}

	ch.Status.Phase = v1.RolloutChannelFaulted
	ch.Status.Message = msg
	meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: reason,
		Message: msg, ObservedGeneration: ch.Generation,
	})
	recordEvent(r.Recorder, ch, corev1.EventTypeWarning, reason, "Reconcile", msg)
	metrics.ReconcileErrors.WithLabelValues("rolloutchannel", reason).Inc()
	if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
		return r.Status().Update(ctx, ch)
	}
	return nil
}

func (r *RolloutChannelReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}

func indexRolloutChannelService(obj client.Object) []string {
	ch, ok := obj.(*v1.RolloutChannel)
	if !ok {
		return nil
	}
	ns := defaultNamespace(ch.Spec.RolloutServiceRef.Namespace, ch.Namespace)
	return []string{ns + "/" + ch.Spec.RolloutServiceRef.Name}
}

func (r *RolloutChannelReconciler) channelsForService(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.channelsForServiceKey(ctx, obj.GetNamespace()+"/"+obj.GetName())
}

func (r *RolloutChannelReconciler) channelsForEndpointSlice(ctx context.Context, obj client.Object) []reconcile.Request {
	svcName := obj.GetLabels()[discoveryv1.LabelServiceName]
	if svcName == "" {
		return nil
	}
	return r.channelsForServiceKey(ctx, obj.GetNamespace()+"/"+svcName)
}

func (r *RolloutChannelReconciler) channelsForServiceKey(ctx context.Context, key string) []reconcile.Request {
	list := &v1.RolloutChannelList{}
	if err := r.List(ctx, list, client.MatchingFields{rolloutChannelServiceIndex: key}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: list.Items[i].Namespace, Name: list.Items[i].Name,
		}})
	}
	return filterRequestsByShard(reqs, r.ShardID, r.TotalShards)
}

func (r *RolloutChannelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.RolloutChannel{}, rolloutChannelServiceIndex, indexRolloutChannelService); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.RolloutChannel{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicate(r.ShardID, r.TotalShards),
		)).
		Owns(&corev1.ConfigMap{}, builder.WithPredicates(configMapChangedPredicate())).
		Watches(&v1.InferenceService{},
			handler.EnqueueRequestsFromMapFunc(r.channelsForService),
			builder.WithPredicates(specOrMetaChangedPredicate())).
		Watches(&discoveryv1.EndpointSlice{},
			handler.EnqueueRequestsFromMapFunc(r.channelsForEndpointSlice)).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("rolloutchannel").
		Complete(r)
}
