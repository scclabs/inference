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

package e2e

import (
	"context"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

// TestE2E_LWSGroupHardwareFaultIsolationAndDiagnosis verifies that when a Node hosting an LWS
// Worker Pod develops a hardware fault (GPUProblem=True), the controller isolates BOTH the faulty
// Worker Pod AND its co-grouped Leader Pod on a healthy node (removing serving=true and setting
// isolated=true so EPP immediately stops routing traffic to the broken TP/PP replica group),
// leaves other replica groups untouched, evicts when autoEvict=true, and surfaces OOMKilled diagnosis.
func TestE2E_LWSGroupHardwareFaultIsolationAndDiagnosis(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "heal")

	healthyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-healthy-%s", ns)},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	faultyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-faulty-%s", ns)},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	sharedSuite.createNode(t, healthyNode)
	sharedSuite.createNode(t, faultyNode)

	fa := false
	tr := true
	rep2 := int32(2)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "lws-heal", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:      "decode",
				Replicas:  &rep2,
				GroupSize: 2,
				Image:     e2eEngineImage,
				Resources: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
			}},
			EPP: &v1.EPPSpec{Enabled: &fa},
			Availability: &v1.AvailabilitySpec{
				HardwareFaultHealing: &v1.HardwareFaultHealingSpec{
					AutoIsolate: &tr,
					AutoEvict:   false,
				},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create lws-heal: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}
	lwsName := svc.Name + "-lws"

	eventually(t, defaultE2ETimeout, "LWS created", func() error {
		_, err := getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, lwsName)
		return err
	})

	// Create 2 LWS replica groups:
	// - Group 0: Leader on healthyNode (serving=true), Worker on faultyNode
	// - Group 1: Leader on healthyNode (serving=true), Worker on healthyNode
	mkPod := func(name, nodeName, groupIdx string, isLeader bool) *corev1.Pod {
		labels := map[string]string{
			v1.LabelManagedBy:                      v1.ManagedBy,
			v1.LabelDeployment:                     svc.Name,
			v1.LabelRole:                           "decode",
			"leaderworkerset.x-k8s.io/name":        lwsName,
			"leaderworkerset.x-k8s.io/group-index": groupIdx,
		}
		if isLeader {
			labels[v1.LabelServing] = v1.LabelServingValue
			labels[v1.LabelLWSNode] = v1.LabelLWSNodeLeader
		} else {
			labels[v1.LabelLWSNode] = v1.LabelLWSNodeWorker
		}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
			Spec: corev1.PodSpec{
				NodeName:   nodeName,
				Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}},
			},
		}
		if err := sharedSuite.cl.Create(ctx, p); err != nil {
			t.Fatalf("create pod %s: %v", name, err)
		}
		p.Status = corev1.PodStatus{Phase: corev1.PodRunning}
		if err := sharedSuite.cl.Status().Update(ctx, p); err != nil {
			t.Fatalf("update pod %s status: %v", name, err)
		}
		return p
	}

	g0Leader := mkPod("lws-heal-0", healthyNode.Name, "0", true)
	g0Worker := mkPod("lws-heal-0-1", faultyNode.Name, "0", false)
	g1Leader := mkPod("lws-heal-1", healthyNode.Name, "1", true)
	_ = mkPod("lws-heal-1-1", healthyNode.Name, "1", false)

	// Inject GPUProblem=True on faultyNode (which ONLY hosts g0Worker!).
	eventually(t, defaultE2ETimeout, "inject GPUProblem on faultyNode", func() error {
		var n corev1.Node
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Name: faultyNode.Name}, &n); err != nil {
			return err
		}
		n.Status.Conditions = []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			{Type: "GPUProblem", Status: corev1.ConditionTrue, Reason: "XID79"},
		}
		return sharedSuite.cl.Status().Update(ctx, &n)
	})

	// Verify BOTH g0Worker AND g0Leader (on healthyNode!) are isolated, while g1Leader stays serving=true!
	eventually(t, defaultE2ETimeout, "group-0 Leader and Worker both isolated, group-1 untouched", func() error {
		var pLeader0, pWorker0, pLeader1 corev1.Pod
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: g0Leader.Name}, &pLeader0); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: g0Worker.Name}, &pWorker0); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: g1Leader.Name}, &pLeader1); err != nil {
			return err
		}
		if pWorker0.Labels[v1.LabelIsolate] != "true" {
			return fmt.Errorf("g0Worker not isolated: %+v", pWorker0.Labels)
		}
		if pLeader0.Labels[v1.LabelIsolate] != "true" || pLeader0.Labels[v1.LabelServing] != "" {
			return fmt.Errorf("co-grouped g0Leader on healthyNode not isolated: %+v", pLeader0.Labels)
		}
		if pLeader1.Labels[v1.LabelServing] != v1.LabelServingValue || pLeader1.Labels[v1.LabelIsolate] != "" {
			return fmt.Errorf("unrelated g1Leader was wrongly affected: %+v", pLeader1.Labels)
		}
		val, ok := sharedSuite.metricValue(t, "inference_hardware_fault_isolations_total", map[string]string{
			"namespace": ns, "action": "isolate", "reason": "GPUProblem",
		})
		if !ok || val < 1 {
			return fmt.Errorf("isolate metric=%v (found=%v)", val, ok)
		}
		return nil
	})

	// Enable autoEvict -> faulty Worker Pod on faultyNode is evicted!
	eventually(t, defaultE2ETimeout, "enable autoEvict", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Availability.HardwareFaultHealing.AutoEvict = true
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "faulty Worker Pod evicted", func() error {
		var p corev1.Pod
		err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: g0Worker.Name}, &p)
		if err == nil && p.DeletionTimestamp.IsZero() {
			return fmt.Errorf("g0Worker not yet evicted")
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return nil
	})

	// Verify OOMKilled Pod failure diagnosis surfaces in status.failureDiagnosis & WorkloadDiagnosis.
	oomPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-heal-oom",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "decode",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}}},
	}
	if err := sharedSuite.cl.Create(ctx, oomPod); err != nil {
		t.Fatalf("create oomPod: %v", err)
	}
	oomPod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
			},
		}},
	}
	if err := sharedSuite.cl.Status().Update(ctx, oomPod); err != nil {
		t.Fatalf("update oomPod status: %v", err)
	}
	eventually(t, defaultE2ETimeout, "OOMKilled failure diagnosis reported", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "WorkloadDiagnosis")
		if c == nil || c.Reason != "OOMKilled" || cur.Status.FailureDiagnosis == "" {
			return fmt.Errorf("diagnosis=%q cond=%+v", cur.Status.FailureDiagnosis, c)
		}
		return nil
	})
}

// TestE2E_FeatureToggleOrphanPruningAndForeignProtection verifies 100% orphan pruning when
// disabling all optional features, strict preservation of unowned foreign objects, and zero
// Prometheus metric residue upon CR deletion.
func TestE2E_FeatureToggleOrphanPruningAndForeignProtection(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "prune")

	const name = "full-prune"
	foreignName := name + "-foreign"
	foreignDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foreignName,
			Namespace: ns,
			Labels: map[string]string{
				"foreign":          "yes",
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: name,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"foreign": "yes"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"foreign": "yes"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: e2eEngineImage}}},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, foreignDep); err != nil {
		t.Fatalf("create foreign deployment: %v", err)
	}

	tr := true
	fa := false
	prio := int32(100)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: e2eEngineImage,
				Ports: []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, Expose: true}},
				Autoscaling: &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "80"}}},
				},
			}},
			EPP: &v1.EPPSpec{Enabled: &tr, Priority: &prio},
			Expose: &v1.ExposeSpec{
				ModelNames: []string{"prune-model"},
				Match:      &v1.RouteMatchSpec{EmitInferenceModelRewrite: true},
			},
			HeadlessService: true,
			GangScheduling:  &v1.GangSchedulingSpec{Provider: "volcano"},
			Availability:    &v1.AvailabilitySpec{PDB: &v1.PDBSpec{MinAvailable: "1"}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create full-prune: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: name}

	eventually(t, defaultE2ETimeout, "all optional resources created with OwnerReferences", func() error {
		var owner v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &owner); err != nil {
			return err
		}
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		assertOwnedBy(t, &dep, owner.UID, owner.Name)
		for _, pair := range []struct {
			gvk  schema.GroupVersionKind
			name string
		}{
			{compiler.InferencePoolGVK, compiler.InferencePoolName(name)},
			{compiler.InferenceObjectiveGVK, "iobj-" + name},
			{compiler.HTTPRouteGVK, "ideploy-route-" + name},
			{compiler.InferenceModelRewriteGVK, "ideploy-rewrite-" + name},
			{compiler.VolcanoPodGroupGVK, compiler.PodGroupName(name)},
			{compiler.ScaledObjectGVK, name + "-keda"},
		} {
			u, err := getUnstructured(ctx, sharedSuite.cl, pair.gvk, ns, pair.name)
			if err != nil {
				return err
			}
			assertOwnedBy(t, u, owner.UID, owner.Name)
		}
		return nil
	})

	// Disable all optional features -> verify 100% orphan pruning.
	eventually(t, defaultE2ETimeout, "disable all optional features", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.EPP = &v1.EPPSpec{Enabled: &fa}
		cur.Spec.Expose = nil
		cur.Spec.Roles[0].Ports = nil
		cur.Spec.Roles[0].Autoscaling = nil
		cur.Spec.HeadlessService = false
		cur.Spec.GangScheduling = nil
		cur.Spec.Availability = nil
		return sharedSuite.cl.Update(ctx, &cur)
	})

	eventually(t, defaultE2ETimeout, "every disabled child resource pruned with zero orphans", func() error {
		for _, check := range []error{
			mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.ServiceAccount{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &rbacv1.Role{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &rbacv1.RoleBinding{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, name+"-metrics"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, name+"-workers"),
			mustBeNotFound(ctx, sharedSuite.cl, &policyv1.PodDisruptionBudget{}, ns, name+"-pdb"),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferencePoolGVK, ns, compiler.InferencePoolName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferenceObjectiveGVK, ns, "iobj-"+name),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, "ideploy-route-"+name),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferenceModelRewriteGVK, ns, "ideploy-rewrite-"+name),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, name+"-keda"),
		} {
			if check != nil {
				return check
			}
		}
		return nil
	})

	// Foreign unowned Deployment must still exist.
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: foreignName}, &appsv1.Deployment{}); err != nil {
		t.Fatalf("unowned foreign Deployment %s was wrongly deleted: %v", foreignName, err)
	}

	// Delete parent InferenceDeployment -> verify zero metric residue.
	if err := sharedSuite.cl.Delete(ctx, &v1.InferenceDeployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}); err != nil {
		t.Fatalf("delete full-prune: %v", err)
	}
	eventually(t, defaultE2ETimeout, "metrics cleaned up with zero residue after parent deletion", func() error {
		val, ok := sharedSuite.metricValue(t, "inference_deployments_by_phase", map[string]string{"namespace": ns})
		if ok && val > 0 {
			return fmt.Errorf("metric residue remains for deleted namespace %s: %v", ns, val)
		}
		return nil
	})
}

// TestE2E_ConcurrentMutationsTTLAndManagerCrashRecovery verifies concurrent update convergence,
// ttlSecondsAfterReady auto-stop via persistent status.readySince, and real manager OS process
// SIGKILL crash -> offline drift tampering -> restart Lease handoff + self-healing + SIGTERM exit.
func TestE2E_ConcurrentMutationsTTLAndManagerCrashRecovery(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "resil")

	fa := false
	// 1. Concurrent burst creation + mutation storm across 6 deployments.
	const total = 6
	var wg sync.WaitGroup
	errCh := make(chan error, total)
	for i := range total {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			d := &v1.InferenceDeployment{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("burst-%d", idx), Namespace: ns},
				Spec: v1.InferenceDeploymentSpec{
					Roles: []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}},
					EPP:   &v1.EPPSpec{Enabled: &fa},
				},
			}
			if err := sharedSuite.cl.Create(ctx, d); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	hotKey := types.NamespacedName{Namespace: ns, Name: "burst-0"}
	eventually(t, defaultE2ETimeout, "burst-0 Deployment created", func() error {
		return sharedSuite.cl.Get(ctx, hotKey, &appsv1.Deployment{})
	})

	rep3 := int32(3)
	eventually(t, defaultE2ETimeout, "update burst-0 to replicas=3", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, hotKey, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Replicas = &rep3
		cur.Spec.Roles[0].Image = "vllm/vllm-openai:v0.9.4"
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "burst-0 converged", func() error {
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, hotKey, &dep); err != nil {
			return err
		}
		if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 3 ||
			dep.Spec.Template.Spec.Containers[0].Image != "vllm/vllm-openai:v0.9.4" {
			return fmt.Errorf("burst-0 not converged: replicas=%v image=%s", dep.Spec.Replicas, dep.Spec.Template.Spec.Containers[0].Image)
		}
		return nil
	})

	// 2. ttlSecondsAfterReady=1 auto-stops deployment after entering Ready.
	ttl1 := int64(1)
	ttlSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "ttl-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Roles:                []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}},
			EPP:                  &v1.EPPSpec{Enabled: &fa},
			TTLSecondsAfterReady: &ttl1,
		},
	}
	if err := sharedSuite.cl.Create(ctx, ttlSvc); err != nil {
		t.Fatalf("create ttl-svc: %v", err)
	}
	ttlKey := types.NamespacedName{Namespace: ns, Name: ttlSvc.Name}
	eventually(t, defaultE2ETimeout, "mark ttl-svc Deployment Ready", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, ttlKey, &d); err != nil {
			return err
		}
		d.Status.ObservedGeneration = d.Generation
		d.Status.Replicas, d.Status.ReadyReplicas, d.Status.UpdatedReplicas = 1, 1, 1
		return sharedSuite.cl.Status().Update(ctx, &d)
	})
	eventually(t, defaultE2ETimeout, "ttl-svc auto-stopped by TTLSecondsAfterReady", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, ttlKey, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "LifecycleAutoStopped")
		if cur.Status.Phase != v1.DeploymentPhaseStopped || c == nil || c.Reason != compiler.ReasonAutoStoppedByTTL {
			return fmt.Errorf("phase=%q cond=%+v", cur.Status.Phase, c)
		}
		return nil
	})

	// 3. Manager SIGKILL crash -> offline drift tampering -> restart Lease handoff + self-healing -> SIGTERM exit.
	var oldLease coordinationv1.Lease
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: "inference.scclabs.dev"}, &oldLease); err != nil {
		t.Fatalf("get initial Lease: %v", err)
	}
	oldHolder := *oldLease.Spec.HolderIdentity

	sharedSuite.procMu.Lock()
	oldProc := sharedSuite.proc
	sharedSuite.proc = nil
	sharedSuite.procMu.Unlock()
	_ = oldProc.stop(syscall.SIGKILL, 5*time.Second)

	// Tamper burst-0 replicas (3 -> 99) and delete its Service while manager is dead.
	var tampered appsv1.Deployment
	if err := sharedSuite.cl.Get(ctx, hotKey, &tampered); err != nil {
		t.Fatalf("get burst-0 while dead: %v", err)
	}
	tampered.Spec.Replicas = new(int32(99))
	if err := sharedSuite.cl.Update(ctx, &tampered); err != nil {
		t.Fatalf("tamper burst-0 while dead: %v", err)
	}
	if err := sharedSuite.cl.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "burst-0", Namespace: ns}}); err != nil {
		t.Fatalf("delete Service while dead: %v", err)
	}

	if err := sharedSuite.startPrimaryManager(); err != nil {
		t.Fatalf("restart manager after SIGKILL: %v", err)
	}
	eventually(t, 30*time.Second, "new manager acquired Lease and healed offline drift", func() error {
		var lease coordinationv1.Lease
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: "inference.scclabs.dev"}, &lease); err != nil {
			return err
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" || *lease.Spec.HolderIdentity == oldHolder {
			return fmt.Errorf("waiting for Lease handoff from %q", oldHolder)
		}
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, hotKey, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 3 {
			return fmt.Errorf("tampered replicas=%v, want 3", d.Spec.Replicas)
		}
		return sharedSuite.cl.Get(ctx, hotKey, &corev1.Service{})
	})

	// Graceful SIGTERM exit and fast restart.
	sharedSuite.procMu.Lock()
	gracefulProc := sharedSuite.proc
	sharedSuite.proc = nil
	sharedSuite.procMu.Unlock()
	if err := gracefulProc.stop(syscall.SIGTERM, 10*time.Second); err != nil {
		t.Errorf("expected graceful SIGTERM exit code 0, got: %v", err)
	}
	if err := sharedSuite.startPrimaryManager(); err != nil {
		t.Fatalf("restart manager after SIGTERM: %v", err)
	}
}
