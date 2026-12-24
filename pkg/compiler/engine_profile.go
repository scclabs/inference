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
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// MultiNodeRole identifies whether a MultiNode Pod template represents the group
// leader or a headless worker.
type MultiNodeRole string

const (
	// MultiNodeRoleLeader marks the LWS leader Pod template.
	MultiNodeRoleLeader MultiNodeRole = v1.LabelLWSNodeLeader
	// MultiNodeRoleWorker marks LWS worker Pod templates.
	MultiNodeRoleWorker MultiNodeRole = v1.LabelLWSNodeWorker
)

// EngineCapabilities declares which high-level InferenceDeployment fields an EngineProfile
// translates into CLI arguments or environment variables.
type EngineCapabilities struct {
	MaxModelLen          bool
	GPUMemoryUtilization bool
	PreciseKVCacheEvents bool
	CPUOffload           bool
	ExpertParallel       bool
}

// EngineRenderContext supplies resolved role and model inputs to an EngineProfile.
type EngineRenderContext struct {
	Service        *v1.InferenceDeployment
	ModelPath      string
	ServingPort    int32
	TP             int32
	PP             int32
	ExpertParallel bool
	Role           MultiNodeRole
	ExtraArgs      []string
}

// EngineProfile describes how a concrete inference engine maps InferenceDeployment fields
// into container command/args, health probe paths, tenant cache salt env, KV PromQL,
// and default request activity PromQL.
type EngineProfile struct {
	Name                  string
	DefaultCommand        []string
	BuildArgs             func(ctx EngineRenderContext) []string
	BuildMultiNodeSpec    func(ctx EngineRenderContext, baseArgs []string) (command []string, args []string, err error)
	DefaultReadinessPath  string
	DefaultLivenessPath   string
	CacheSaltEnvVar       string
	DefaultKVCachePromQL  func(svcName, namespace string) string
	DefaultActivityPromQL func(window string) string
	Capabilities          EngineCapabilities
	// Custom indicates user-supplied command/args/script mode where capability checks are skipped.
	Custom bool
}

// EngineProfileRegistry maps EngineType names to declarative EngineProfile definitions.
type EngineProfileRegistry struct {
	mu       sync.RWMutex
	profiles map[string]EngineProfile
}

// NewEngineProfileRegistry returns an empty registry.
func NewEngineProfileRegistry() *EngineProfileRegistry {
	return &EngineProfileRegistry{profiles: make(map[string]EngineProfile)}
}

// DefaultEngineProfileRegistry returns a new registry preloaded with built-in profiles
// for vllm, vllm-mp, sglang, triton, and custom.
func DefaultEngineProfileRegistry() *EngineProfileRegistry {
	reg := NewEngineProfileRegistry()
	reg.Register(vllmProfile())
	reg.Register(vllmMPProfile())
	reg.Register(sglangProfile())
	reg.Register(tritonProfile())
	reg.Register(customProfile())
	return reg
}

// Register adds or replaces an EngineProfile by lowercase Name.
func (r *EngineProfileRegistry) Register(profile EngineProfile) {
	if r == nil {
		return
	}
	key := normalizeEngineName(profile.Name)
	if key == "" {
		return
	}
	profile.Name = key
	r.mu.Lock()
	if r.profiles == nil {
		r.profiles = make(map[string]EngineProfile)
	}
	r.profiles[key] = profile
	r.mu.Unlock()
}

// EngineProfileDescriptor provides a JSON-serializable capability summary of an
// EngineProfile so upper-layer platforms can introspect supported engine capabilities.
type EngineProfileDescriptor struct {
	Name                 string             `json:"name"`
	DefaultCommand       []string           `json:"defaultCommand,omitempty"`
	DefaultReadinessPath string             `json:"defaultReadinessPath,omitempty"`
	DefaultLivenessPath  string             `json:"defaultLivenessPath,omitempty"`
	CacheSaltEnvVar      string             `json:"cacheSaltEnvVar,omitempty"`
	Capabilities         EngineCapabilities `json:"capabilities"`
	Custom               bool               `json:"custom,omitempty"`
}

// Get returns the EngineProfile registered under name.
func (r *EngineProfileRegistry) Get(name string) (EngineProfile, bool) {
	if r == nil {
		return EngineProfile{}, false
	}
	r.mu.RLock()
	p, ok := r.profiles[normalizeEngineName(name)]
	r.mu.RUnlock()
	return p, ok
}

// ListDescriptors returns sorted capability descriptors for every registered EngineProfile.
func (r *EngineProfileRegistry) ListDescriptors() []EngineProfileDescriptor {
	reg := effectiveEngineRegistry(r)
	reg.mu.RLock()
	names := make([]string, 0, len(reg.profiles))
	for name := range reg.profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]EngineProfileDescriptor, 0, len(names))
	for _, name := range names {
		p := reg.profiles[name]
		out = append(out, EngineProfileDescriptor{
			Name:                 p.Name,
			DefaultCommand:       slices.Clone(p.DefaultCommand),
			DefaultReadinessPath: p.DefaultReadinessPath,
			DefaultLivenessPath:  p.DefaultLivenessPath,
			CacheSaltEnvVar:      p.CacheSaltEnvVar,
			Capabilities:         p.Capabilities,
			Custom:               p.Custom,
		})
	}
	reg.mu.RUnlock()
	return out
}

// ActivityBatchQueries returns the deduplicated set of aggregated PromQL vector queries
// (grouping by namespace, service) registered across all EngineProfiles for background activity probing.
func (r *EngineProfileRegistry) ActivityBatchQueries(window string) []string {
	reg := effectiveEngineRegistry(r)
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	names := make([]string, 0, len(reg.profiles))
	for name := range reg.profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	var out []string
	for _, name := range names {
		p := reg.profiles[name]
		if p.DefaultActivityPromQL == nil {
			continue
		}
		q := strings.TrimSpace(p.DefaultActivityPromQL(window))
		if q != "" && !slices.Contains(out, q) {
			out = append(out, q)
		}
	}
	return out
}

// Clone returns a shallow copy of the registry so callers can add custom profiles
// without mutating shared defaults.
func (r *EngineProfileRegistry) Clone() *EngineProfileRegistry {
	cp := NewEngineProfileRegistry()
	if r == nil {
		return cp
	}
	r.mu.RLock()
	maps.Copy(cp.profiles, r.profiles)
	r.mu.RUnlock()
	return cp
}

var defaultEngineProfiles = DefaultEngineProfileRegistry()

func effectiveEngineRegistry(reg *EngineProfileRegistry) *EngineProfileRegistry {
	if reg != nil {
		return reg
	}
	return defaultEngineProfiles
}

func resolveEngineProfile(svc *v1.InferenceDeployment, reg *EngineProfileRegistry) (EngineProfile, bool) {
	engineType := string(effectiveEngineType(svc))
	return effectiveEngineRegistry(reg).Get(engineType)
}

func normalizeEngineName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

// ValidateEngineProfileCapabilities ensures that high-level engine/cache fields are not
// silently ignored when the selected EngineProfile does not support them and the user
// has not explicitly overridden spec.engine.args or spec.engine.script.
func ValidateEngineProfileCapabilities(svc *v1.InferenceDeployment, reg *EngineProfileRegistry) error {
	if svc == nil || len(svc.Spec.Engine.Args) > 0 || strings.TrimSpace(svc.Spec.Engine.Script) != "" {
		return nil
	}
	profile, ok := resolveEngineProfile(svc, reg)
	if !ok {
		if len(svc.Spec.Engine.Command) == 0 && len(svc.Spec.Engine.Args) == 0 &&
			strings.TrimSpace(svc.Spec.Engine.Script) == "" {
			return fmt.Errorf(
				"spec.engine.type %q is not a registered EngineProfile; register it or specify explicit command/args/script",
				svc.Spec.Engine.Type)
		}
		return nil
	}
	if profile.Custom {
		return nil
	}
	caps := profile.Capabilities
	if svc.Spec.Engine.MaxModelLen > 0 && !caps.MaxModelLen {
		return fmt.Errorf(
			"spec.engine.maxModelLen is not supported by engine profile %q (override spec.engine.args if needed)",
			profile.Name)
	}
	if strings.TrimSpace(svc.Spec.Engine.GPUMemoryUtilization) != "" && !caps.GPUMemoryUtilization {
		return fmt.Errorf(
			"spec.engine.gpuMemoryUtilization is not supported by engine profile %q (override spec.engine.args if needed)",
			profile.Name)
	}
	if svc.Spec.RoutingAndCache.KVCacheRoutingMode == v1.KVCacheRoutingPreciseEvents && !caps.PreciseKVCacheEvents {
		return fmt.Errorf(
			"spec.routingAndCache.kvCacheRoutingMode=PreciseEvents is not supported by engine profile %q",
			profile.Name)
	}
	if svc.Spec.RoutingAndCache.CPUOffloadGiB > 0 && !caps.CPUOffload {
		return fmt.Errorf("spec.routingAndCache.cpuOffloadGiB is not supported by engine profile %q", profile.Name)
	}
	for i, r := range svc.Spec.Roles {
		if r.Parallelism != nil && r.Parallelism.ExpertParallel && !caps.ExpertParallel {
			return fmt.Errorf("spec.roles[%d].parallelism.expertParallel is not supported by engine profile %q",
				i, profile.Name)
		}
	}
	return nil
}

func hasCLIFlag(args []string, names ...string) bool {
	for _, arg := range args {
		for _, name := range names {
			if arg == name || strings.HasPrefix(arg, name+"=") {
				return true
			}
		}
	}
	return false
}

func buildVLLMCommonArgs(ctx EngineRenderContext) []string {
	svc := ctx.Service
	args := make([]string, 0, 10)
	if !hasCLIFlag(ctx.ExtraArgs, "--model") {
		args = append(args, "--model="+ctx.ModelPath)
	}
	if !hasCLIFlag(ctx.ExtraArgs, "--served-model-name") {
		args = append(args, "--served-model-name="+svc.Name)
	}
	args = append(args,
		"--port="+strconv.Itoa(int(ctx.ServingPort)),
		"--tensor-parallel-size="+strconv.Itoa(int(ctx.TP)),
		"--pipeline-parallel-size="+strconv.Itoa(int(ctx.PP)),
	)
	if ctx.ExpertParallel {
		args = append(args, "--enable-expert-parallel")
	}
	if svc.Spec.Engine.MaxModelLen > 0 {
		args = append(args, "--max-model-len="+strconv.Itoa(int(svc.Spec.Engine.MaxModelLen)))
	}
	if svc.Spec.Engine.GPUMemoryUtilization != "" {
		args = append(args, "--gpu-memory-utilization="+svc.Spec.Engine.GPUMemoryUtilization)
	}
	if svc.Spec.RoutingAndCache.KVCacheRoutingMode == v1.KVCacheRoutingPreciseEvents {
		args = append(args, `--kv-events-config={"enable_kv_cache_events":true}`)
	}
	if svc.Spec.RoutingAndCache.CPUOffloadGiB > 0 {
		args = append(args, "--cpu-offload-gb="+strconv.Itoa(int(svc.Spec.RoutingAndCache.CPUOffloadGiB)))
	}
	return args
}

func vllmKVCachePromQL(svcName, namespace string) string {
	return fmt.Sprintf(`avg(vllm:kv_cache_usage_perc{service=%q,namespace=%q}) * 100`, svcName, namespace)
}

func vllmActivityBatchPromQL(window string) string {
	return fmt.Sprintf(`sum by (namespace, service) (increase(vllm:request_success_total[%s])) > 0`, window)
}

func vllmProfile() EngineProfile {
	return EngineProfile{
		Name:                  string(v1.EngineVLLM),
		DefaultReadinessPath:  engineHealthPath,
		DefaultLivenessPath:   engineHealthPath,
		CacheSaltEnvVar:       "VLLM_CACHE_SALT",
		DefaultKVCachePromQL:  vllmKVCachePromQL,
		DefaultActivityPromQL: vllmActivityBatchPromQL,
		Capabilities: EngineCapabilities{
			MaxModelLen:          true,
			GPUMemoryUtilization: true,
			PreciseKVCacheEvents: true,
			CPUOffload:           true,
			ExpertParallel:       true,
		},
		BuildArgs: func(ctx EngineRenderContext) []string {
			if ctx.Role == MultiNodeRoleWorker {
				return nil
			}
			args := buildVLLMCommonArgs(ctx)
			if ctx.Role == MultiNodeRoleLeader {
				args = append(args, rayExecutorBackendArg)
			}
			return args
		},
		BuildMultiNodeSpec: func(ctx EngineRenderContext, baseArgs []string) ([]string, []string, error) {
			if ctx.Role == MultiNodeRoleWorker {
				return []string{defaultShellBin, "-c"}, []string{rayWorkerScript}, nil
			}
			script, err := rayLeaderScript(baseArgs)
			if err != nil {
				return nil, nil, err
			}
			return []string{defaultShellBin, "-c"}, []string{script}, nil
		},
	}
}

func vllmMPProfile() EngineProfile {
	return EngineProfile{
		Name:                  string(v1.EngineVLLMMP),
		DefaultReadinessPath:  engineHealthPath,
		DefaultLivenessPath:   engineHealthPath,
		CacheSaltEnvVar:       "VLLM_CACHE_SALT",
		DefaultKVCachePromQL:  vllmKVCachePromQL,
		DefaultActivityPromQL: vllmActivityBatchPromQL,
		Capabilities: EngineCapabilities{
			MaxModelLen:          true,
			GPUMemoryUtilization: true,
			PreciseKVCacheEvents: true,
			CPUOffload:           true,
			ExpertParallel:       true,
		},
		BuildArgs: func(ctx EngineRenderContext) []string {
			args := buildVLLMCommonArgs(ctx)
			if ctx.Role != "" {
				args = append(args,
					"--distributed-executor-backend=mp",
					"--nnodes=$(LWS_GROUP_SIZE)",
					"--node-rank=$(LWS_WORKER_INDEX)",
					"--master-addr=$(LWS_LEADER_ADDRESS)",
				)
				if ctx.Role == MultiNodeRoleWorker {
					args = append(args, "--headless")
				}
			}
			return args
		},
	}
}

func sglangProfile() EngineProfile {
	return EngineProfile{
		Name:                 string(v1.EngineSGLang),
		DefaultCommand:       []string{"python3", "-m", "sglang.launch_server"},
		DefaultReadinessPath: engineHealthPath,
		DefaultLivenessPath:  engineHealthPath,
		DefaultKVCachePromQL: func(svcName, namespace string) string {
			return fmt.Sprintf(`avg(sglang:token_usage{service=%q,namespace=%q}) * 100`, svcName, namespace)
		},
		DefaultActivityPromQL: func(window string) string {
			return fmt.Sprintf(`sum by (namespace, service) (increase(sglang:num_requests_total[%s])) > 0`, window)
		},
		Capabilities: EngineCapabilities{
			MaxModelLen:          true,
			GPUMemoryUtilization: true,
		},
		BuildArgs: func(ctx EngineRenderContext) []string {
			svc := ctx.Service
			args := make([]string, 0, 10)
			if !hasCLIFlag(ctx.ExtraArgs, "--model-path", "--model") {
				args = append(args, "--model-path="+ctx.ModelPath)
			}
			if !hasCLIFlag(ctx.ExtraArgs, "--served-model-name") {
				args = append(args, "--served-model-name="+svc.Name)
			}
			args = append(args,
				"--host=0.0.0.0",
				"--port="+strconv.Itoa(int(ctx.ServingPort)),
				"--tp-size="+strconv.Itoa(int(ctx.TP)),
				"--pp-size="+strconv.Itoa(int(ctx.PP)),
			)
			if svc.Spec.Engine.MaxModelLen > 0 {
				args = append(args, "--context-length="+strconv.Itoa(int(svc.Spec.Engine.MaxModelLen)))
			}
			if svc.Spec.Engine.GPUMemoryUtilization != "" {
				args = append(args, "--mem-fraction-static="+svc.Spec.Engine.GPUMemoryUtilization)
			}
			if ctx.Role != "" {
				args = append(args,
					"--dist-init-addr=$(LWS_LEADER_ADDRESS):"+strconv.Itoa(int(sglangDistPort)),
					"--nnodes=$(LWS_GROUP_SIZE)",
					"--node-rank=$(LWS_WORKER_INDEX)",
				)
			}
			return args
		},
	}
}

func tritonProfile() EngineProfile {
	return EngineProfile{
		Name:                 string(v1.EngineTriton),
		DefaultCommand:       []string{"tritonserver"},
		DefaultReadinessPath: tritonReadyPath,
		DefaultLivenessPath:  tritonLivePath,
		DefaultActivityPromQL: func(window string) string {
			return fmt.Sprintf(`sum by (namespace, service) (increase(nv_inference_request_success[%s])) > 0`, window)
		},
		BuildArgs: func(ctx EngineRenderContext) []string {
			args := make([]string, 0, 2)
			if !hasCLIFlag(ctx.ExtraArgs, "--model-repository") {
				args = append(args, "--model-repository="+ctx.ModelPath)
			}
			return append(args, "--http-port="+strconv.Itoa(int(ctx.ServingPort)))
		},
	}
}

func customProfile() EngineProfile {
	return EngineProfile{
		Name:                 string(v1.EngineCustom),
		DefaultReadinessPath: engineHealthPath,
		DefaultLivenessPath:  engineHealthPath,
		Custom:               true,
		BuildArgs: func(ctx EngineRenderContext) []string {
			return slices.Clone(ctx.Service.Spec.Engine.Args)
		},
	}
}
