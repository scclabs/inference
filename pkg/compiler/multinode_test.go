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
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// multiNodeVLLMService is a 2-node × 8-GPU vLLM group, the configuration #74 targets.
func multiNodeVLLMService() *v1.InferenceDeployment {
	svc := multiNodeService()
	svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 8, PP: 2}
	svc.Spec.Roles[0].Resources["nvidia.com/gpu"] = resource.MustParse("8")
	return svc
}

// The MultiNode vLLM group runs on Ray (#74): the leader starts a Ray head node,
// waits until every Pod of the group joined, then execs the OpenAI server with the
// ray executor backend; workers only join the cluster and run no vLLM at all.
func TestMultiNodeRayLeaderAndWorkerCommands(t *testing.T) {
	svc := multiNodeVLLMService()
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	leader := lwsContainers(t, lws, "leaderTemplate")[0]
	worker := lwsContainers(t, lws, "workerTemplate")[0]

	for name, c := range map[string]map[string]any{"leader": leader, "worker": worker} {
		if got := containerCommand(t, c); !slices.Equal(got, []string{"/bin/sh", "-c"}) {
			t.Errorf("%s command = %v, want [/bin/sh -c]", name, got)
		}
		if got := len(containerArgs(t, c)); got != 1 {
			t.Errorf("%s has %d args, want exactly one shell script: %v", name, got, containerArgs(t, c))
		}
	}

	script := containerArgs(t, leader)[0]
	for _, want := range []string{
		"ray start --head --port=6379",
		"${LWS_GROUP_SIZE}",
		"exec vllm serve --model=/models",
		"--served-model-name=" + svc.Name,
		"--port=8000",
		"--tensor-parallel-size=8",
		"--pipeline-parallel-size=2",
		"--distributed-executor-backend=ray",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("leader script miss %q:\n%s", want, script)
		}
	}
	// The head node must exist before the server starts, and the server must replace
	// the shell so the kubelet's SIGTERM reaches vLLM.
	headAt := strings.Index(script, "ray start --head --port=6379")
	serveAt := strings.Index(script, "exec vllm serve")
	if headAt < 0 || serveAt < 0 || headAt > serveAt {
		t.Errorf("leader script must start Ray before exec'ing vllm serve:\n%s", script)
	}
	// kubelet expands $(VAR) anywhere in command/args; only $(LWS_LEADER_ADDRESS) may
	// appear in that form, so the wait loop uses shell variables and backticks instead.
	if strings.Contains(script, "$(") {
		t.Errorf("leader script contains a $(...) placeholder kubelet would expand:\n%s", script)
	}

	// The worker address stays literal: LWS injects LWS_LEADER_ADDRESS into env and the
	// kubelet expands the placeholder when it starts the container.
	if want := "ray start --address=$(LWS_LEADER_ADDRESS):6379 --block"; containerArgs(t, worker)[0] != want {
		t.Errorf("worker script = %q, want %q", containerArgs(t, worker)[0], want)
	}
	if strings.Contains(strings.ToLower(containerArgs(t, worker)[0]), "vllm") {
		t.Errorf("worker script must not start vLLM: %q", containerArgs(t, worker)[0])
	}
	for _, key := range []string{"readinessProbe", "startupProbe"} {
		if _, ok := worker[key]; ok {
			t.Errorf("worker container has %s, want none (it serves no HTTP)", key)
		}
	}
}

// #72's mp multi-node flags must be gone from every rendered container: vLLM only
// supports TP×PP across nodes through Ray.
func TestMultiNodeDropsMpFlags(t *testing.T) {
	svc := multiNodeVLLMService()
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	forbidden := []string{"--nnodes", "--node-rank", "--master-addr", "--headless", "distributed-executor-backend=mp"}
	for _, template := range []string{"leaderTemplate", "workerTemplate"} {
		c := lwsContainers(t, lws, template)[0]
		for _, text := range [][]string{containerCommand(t, c), containerArgs(t, c)} {
			joined := strings.Join(text, " ")
			for _, f := range forbidden {
				if strings.Contains(joined, f) {
					t.Errorf("%s still renders %q: %s", template, f, joined)
				}
			}
		}
	}
}

// User engine.extraArgs still land on the vllm serve command line, after the
// operator's own flags.
func TestMultiNodeExtraArgsAppendToServe(t *testing.T) {
	svc := multiNodeVLLMService()
	svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=64"}
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	script := containerArgs(t, lwsContainers(t, lws, "leaderTemplate")[0])[0]

	if !strings.Contains(script, "exec vllm serve --model=/models ") ||
		!strings.HasSuffix(script, "--distributed-executor-backend=ray --enable-prefix-caching --max-num-seqs=64") {
		t.Errorf("leader script must exec vllm serve and append extraArgs after the ray backend flag:\n%s", script)
	}
	// extraArgs belong to the server, not to the Ray worker.
	if got := containerArgs(t, lwsContainers(t, lws, "workerTemplate")[0])[0]; strings.Contains(got, "--max-num-seqs") {
		t.Errorf("worker script must not carry engine extraArgs: %q", got)
	}
}

// Only vLLM implements the Ray multi-node shell wrapper. Other engines keep their
// declarative DefaultCommand (not wrapped in /bin/sh -c) and engine arguments.
func TestMultiNodeOtherEnginesKeepSingleNodeArgs(t *testing.T) {
	wantCmds := map[v1.EngineType][]string{
		v1.EngineSGLang: {"python3", "-m", "sglang.launch_server"},
		v1.EngineTriton: {"tritonserver"},
	}
	for _, engine := range []v1.EngineType{v1.EngineSGLang, v1.EngineTriton} {
		t.Run(string(engine), func(t *testing.T) {
			svc := multiNodeService()
			svc.Spec.Engine.Type = engine

			lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
			for _, template := range []string{"leaderTemplate", "workerTemplate"} {
				c := lwsContainers(t, lws, template)[0]
				if got := containerCommand(t, c); !slices.Equal(got, wantCmds[engine]) {
					t.Errorf("%s command = %v, want %v for %s", template, got, wantCmds[engine], engine)
				}
				if args := containerArgs(t, c); len(args) == 0 {
					t.Errorf("%s has no args, want engine args", template)
				}
			}
		})
	}
}

// SingleNode and Disaggregated pods are independent replicas and never take the
// multi-node flags or the Ray wrapper.
func TestSingleNodeKeepsReplicaArgs(t *testing.T) {
	svc := baseService()
	c := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0]
	if c.Command != nil {
		t.Errorf("SingleNode command = %v, want none", c.Command)
	}
	for _, forbidden := range []string{
		"--nnodes", "--node-rank", "--master-addr", "--headless",
		"--distributed-executor-backend=mp", "--distributed-executor-backend=ray",
	} {
		if slices.Contains(c.Args, forbidden) {
			t.Errorf("SingleNode args %v must not contain %q", c.Args, forbidden)
		}
	}
}

// A headless worker serves no HTTP, so it must not be selected by the user Service or
// the InferencePool. The leader keeps LabelServing; the worker must not carry it.
func TestMultiNodeLabelsSelectOnlyTheLeader(t *testing.T) {
	svc := multiNodeService()
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	templates := lwsTemplateLabels(t, lws)

	leader := labels.Set(templates["leader"])
	worker := labels.Set(templates["worker"])

	if leader.Get(v1.LabelLWSNode) != v1.LabelLWSNodeLeader {
		t.Errorf("leader %s = %q, want %q", v1.LabelLWSNode, leader.Get(v1.LabelLWSNode), v1.LabelLWSNodeLeader)
	}
	if worker.Get(v1.LabelLWSNode) != v1.LabelLWSNodeWorker {
		t.Errorf("worker %s = %q, want %q", v1.LabelLWSNode, worker.Get(v1.LabelLWSNode), v1.LabelLWSNodeWorker)
	}
	if leader.Get(v1.LabelServing) != v1.LabelServingValue {
		t.Errorf("leader labels %v miss %s=%s", leader, v1.LabelServing, v1.LabelServingValue)
	}
	if worker.Has(v1.LabelServing) {
		t.Errorf("worker labels %v must not carry %s", worker, v1.LabelServing)
	}

	serviceSel := labels.SelectorFromSet(testRenderServingService(svc).Spec.Selector)
	if !serviceSel.Matches(leader) {
		t.Errorf("serving Service selector %v does not match leader %v", serviceSel, leader)
	}
	if serviceSel.Matches(worker) {
		t.Errorf("serving Service selector %v must not match worker %v", serviceSel, worker)
	}

	poolLabels, found, err := unstructured.NestedStringMap(testRenderInferencePool(svc, v1.EPPModeDedicated).Object, "spec", "selector", "matchLabels")
	if err != nil || !found {
		t.Fatalf("InferencePool matchLabels: found=%v err=%v", found, err)
	}
	poolSel := labels.SelectorFromSet(poolLabels)
	if !poolSel.Matches(leader) {
		t.Errorf("InferencePool selector %v does not match leader %v", poolSel, leader)
	}
	if poolSel.Matches(worker) {
		t.Errorf("InferencePool selector %v must not match worker %v", poolSel, worker)
	}
}

// The EPP takes its endpoint set from the InferencePool CR it watches, so there is no
// separate --endpoint-selector flag to keep in sync. Guard that assumption: if a
// selector flag is ever added to the EPP args, this test reminds the author to share
// the same label set as the pool.
func TestEPPArgsHaveNoIndependentEndpointSelector(t *testing.T) {
	for _, arg := range testRenderEPPDeployment(baseService()).Spec.Template.Spec.Containers[0].Args {
		if len(arg) > 0 && (arg == "--endpoint-selector" || arg == "--pod-selector") {
			t.Fatalf("EPP arg %q introduces a selector independent of the InferencePool", arg)
		}
	}
}

// containerCommand decodes an unstructured container's command into a string slice.
// An absent command decodes to nil.
func containerCommand(t *testing.T, container map[string]any) []string {
	t.Helper()
	raw, ok := container["command"]
	if !ok {
		return nil
	}
	list, ok := raw.([]any)
	if !ok {
		t.Fatalf("container command has unexpected shape: %T", raw)
	}
	out := make([]string, 0, len(list))
	for _, a := range list {
		s, ok := a.(string)
		if !ok {
			t.Fatalf("command item has unexpected shape: %T", a)
		}
		out = append(out, s)
	}
	return out
}

// The LeaderWorkerSet object name must differ from the serving Service name.
// LeaderWorkerSet publishes <lws>-<idx>.<lws>.<ns> Pod DNS through a headless
// Service named after itself, and LWS_LEADER_ADDRESS resolves to that name. The
// serving ClusterIP Service already holds the InferenceDeployment name, so an LWS
// named the same is rejected with a controller-owner conflict (#73).
func TestLeaderWorkerSetObjectNameDiffersFromServingService(t *testing.T) {
	svc := multiNodeService()
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	serving := testRenderServingService(svc)

	if want := svc.Name + "-lws"; lws.GetName() != want {
		t.Errorf("LeaderWorkerSet name = %q, want %q", lws.GetName(), want)
	}
	if serving.Name != svc.Name {
		t.Errorf("serving Service name = %q, want %q (user-facing DNS contract)", serving.Name, svc.Name)
	}
	if lws.GetName() == serving.Name {
		t.Errorf("LeaderWorkerSet and serving Service share name %q; the LWS headless Service would collide", lws.GetName())
	}
	if got := lws.GetNamespace(); got != svc.Namespace {
		t.Errorf("LeaderWorkerSet namespace = %q, want %q", got, svc.Namespace)
	}
}
