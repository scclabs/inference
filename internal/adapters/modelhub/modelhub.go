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

// Package modelhub implements optional ModelHub (modelhub.scclabs.dev/v1alpha1)
// ClusterModel/Model/ClusterModelPool and legacy ModelArtifact/ModelCache resolution,
// plus LoRA adapter compatibility checks.
package modelhub

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/builtin"
	"github.com/scclabs/infersvc/internal/ports"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	// APIGroup is the optional ModelHub CRD API group.
	APIGroup = "modelhub.scclabs.dev"
	// APIVersion is the optional ModelHub CRD API version.
	APIVersion = "v1alpha1"
	// KindClusterModel is the ModelHub v0.3+ cluster-scoped public model resource kind.
	KindClusterModel = "ClusterModel"
	// KindModel is the ModelHub v0.3+ namespace-scoped tenant model resource kind.
	KindModel = "Model"
	// KindClusterModelPool is the ModelHub v0.3+ cluster-scoped storage pool resource kind.
	KindClusterModelPool = "ClusterModelPool"
	// KindModelArtifact is the legacy ModelHub artifact resource kind.
	KindModelArtifact = "ModelArtifact"
	// KindModelCacheList is the list kind for legacy ModelHub caches.
	KindModelCacheList = "ModelCacheList"

	// ShadowPVCClaimPrefix prefixes ModelHub Shadow PVC names projected into tenant namespaces.
	ShadowPVCClaimPrefix = "modelhub-pool-"

	phaseReady             = "Ready"
	versionStateReady      = "Ready"
	versionStateDeprecated = "Deprecated"
	versionStatePreparing  = "Preparing"
	reservedVersionCurrent = "current"
	poolPurposePublic      = "Public"
	poolPurposeTenant      = "TenantManaged"
	annotationAcceptLic    = "modelhub.scclabs.dev/accept-license"
)

// ShadowPVCName returns the ModelHub Shadow PVC claim name for a ClusterModelPool.
func ShadowPVCName(pool string) string {
	return ShadowPVCClaimPrefix + pool
}

// Resolver implements ports.ModelSourceResolver and ports.AdapterArtifactResolver
// against an optional ModelHub installation.
type Resolver struct {
	Reader    client.Reader
	Authorize ports.AuthorizeCrossNamespaceFunc
}

type modelVersionInfo struct {
	Version string
	State   string
	Digest  string
}

func defaultNS(ns, fallback string) string {
	if s := strings.TrimSpace(ns); s != "" {
		return s
	}
	return fallback
}

func isKindUnavailable(err error) bool {
	return meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err)
}

func (r *Resolver) getModelHubObject(
	ctx context.Context,
	kind, namespace, name string,
) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{
		Group: APIGroup, Version: APIVersion, Kind: kind,
	})
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, obj); err != nil {
		return nil, err
	}
	return obj, nil
}

// ResolveModel resolves spec.modelRef via ModelHub v0.3+ Model/ClusterModel
// (with ClusterModelPool Shadow PVC projection) or legacy ModelArtifact/ModelCache,
// falling back to direct PVC/StorageURI when spec.modelRef.name is empty.
func (r *Resolver) ResolveModel(ctx context.Context, svc *v1.InferenceService) (ports.ModelMountResult, error) {
	if svc.Spec.ModelRef.Name == "" {
		return (builtin.ModelSourceResolver{}).ResolveModel(ctx, svc)
	}
	mount := inferpack.ModelMountSpec{
		PVCName:   svc.Spec.ModelRef.PVCName,
		SubPath:   svc.Spec.ModelRef.SubPath,
		MountPath: svc.Spec.ModelRef.MountPath,
	}
	if mount.MountPath == "" {
		mount.MountPath = inferpack.DefaultModelMountPath
	}

	refNS := defaultNS(svc.Spec.ModelRef.Namespace, svc.Namespace)
	crossNS := refNS != svc.Namespace
	v03Installed := false

	// ModelHub v0.3+ namespaced Models are strictly namespace-local (their TenantManaged
	// Shadow PVCs are isolated per namespace) and ClusterModels are cluster-scoped, so
	// only query v0.3+ resources when the reference does not target another namespace.
	if !crossNS {
		if nm, err := r.getModelHubObject(ctx, KindModel, refNS, svc.Spec.ModelRef.Name); err == nil {
			return r.resolveModelHubModel(ctx, svc, nm, mount, KindModel, poolPurposeTenant)
		} else if apierrors.IsNotFound(err) {
			v03Installed = true
		} else if !isKindUnavailable(err) {
			return ports.ModelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
		}

		if cm, err := r.getModelHubObject(ctx, KindClusterModel, "", svc.Spec.ModelRef.Name); err == nil {
			return r.resolveModelHubModel(ctx, svc, cm, mount, KindClusterModel, poolPurposePublic)
		} else if apierrors.IsNotFound(err) {
			v03Installed = true
		} else if !isKindUnavailable(err) {
			return ports.ModelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
		}
	}

	return r.resolveLegacyModelArtifact(ctx, svc, mount, refNS, v03Installed)
}

func (r *Resolver) resolveModelHubModel(
	ctx context.Context,
	svc *v1.InferenceService,
	obj *unstructured.Unstructured,
	mount inferpack.ModelMountSpec,
	kind string,
	expectedPoolPurpose string,
) (ports.ModelMountResult, error) {
	poolRef, _, _ := unstructured.NestedString(obj.Object, "spec", "poolRef")
	poolRef = strings.TrimSpace(poolRef)
	if poolRef == "" {
		return ports.ModelMountResult{
			Mount:   mount,
			Ready:   false,
			Reason:  ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("%s %q has empty spec.poolRef", kind, obj.GetName()),
		}, nil
	}

	defaultVersion, _, _ := unstructured.NestedString(obj.Object, "spec", "defaultVersion")
	defaultVersion = strings.TrimSpace(defaultVersion)
	versions := parseModelVersions(obj)

	ver, blocked := selectModelVersion(
		kind, obj.GetName(), defaultVersion, versions,
		svc.Spec.ModelRef.Version, svc.Spec.ModelRef.SubPath, mount,
	)
	if blocked != nil {
		return *blocked, nil
	}

	if denied, err := r.validatePoolAndAccess(ctx, svc, obj, mount, kind, poolRef, expectedPoolPurpose); err != nil {
		return ports.ModelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
	} else if denied != nil {
		return *denied, nil
	}

	// Both Public (ClusterModel) and TenantManaged (Model) pools project a namespace-local
	// Shadow PVC named modelhub-pool-<poolRef> whose PV root is already scoped to the pool
	// (or tenant namespace for TenantManaged), so version subPath is always <modelName>/<version>.
	mount.PVCName = ShadowPVCName(poolRef)
	mount.BoundCache = mount.PVCName
	mount.ActiveDigest = ver.Digest

	if explicitSubPath := strings.TrimSpace(svc.Spec.ModelRef.SubPath); explicitSubPath != "" {
		mount.SubPath = explicitSubPath
	} else {
		subPath := obj.GetName() + "/" + ver.Version
		if err := validateResolvedSubPath(subPath); err != nil {
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   false,
				Reason:  ports.ReasonModelSourceUnavailable,
				Message: fmt.Sprintf("%s %q resolved invalid subPath %q: %v", kind, obj.GetName(), subPath, err),
			}, nil
		}
		mount.SubPath = subPath
	}

	if ver.State == versionStateDeprecated {
		logf.FromContext(ctx).Info("Resolved deprecated ModelHub model version",
			"kind", kind, "model", obj.GetName(), "version", ver.Version, "pool", poolRef)
		return ports.ModelMountResult{
			Mount: mount,
			Ready: true,
			Message: fmt.Sprintf("Warning: %s %q version %q is Deprecated; bound Shadow PVC %s",
				kind, obj.GetName(), ver.Version, mount.PVCName),
		}, nil
	}

	return ports.ModelMountResult{
		Mount: mount,
		Ready: true,
		Message: fmt.Sprintf("Bound %s %q version %q via Shadow PVC %s",
			kind, obj.GetName(), ver.Version, mount.PVCName),
	}, nil
}

func parseModelVersions(obj *unstructured.Unstructured) []modelVersionInfo {
	rawVersions, found, _ := unstructured.NestedSlice(obj.Object, "spec", "versions")
	if !found || len(rawVersions) == 0 {
		return nil
	}
	out := make([]modelVersionInfo, 0, len(rawVersions))
	for _, raw := range rawVersions {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		ver, _ := m["version"].(string)
		if strings.TrimSpace(ver) == "" {
			continue
		}
		state, _ := m["state"].(string)
		state = strings.TrimSpace(state)
		if state == "" {
			state = versionStatePreparing
		}
		digest, _ := m["digest"].(string)
		out = append(out, modelVersionInfo{
			Version: strings.TrimSpace(ver),
			State:   state,
			Digest:  strings.TrimSpace(digest),
		})
	}
	return out
}

func findModelVersion(versions []modelVersionInfo, name string) (modelVersionInfo, bool) {
	for _, v := range versions {
		if v.Version == name {
			return v, true
		}
	}
	return modelVersionInfo{}, false
}

func selectModelVersion(
	kind, modelName, defaultVersion string,
	versions []modelVersionInfo,
	modelRefVersion, modelRefSubPath string,
	mount inferpack.ModelMountSpec,
) (modelVersionInfo, *ports.ModelMountResult) {
	selected, strictExplicit, blocked := resolveTargetVersionName(
		kind, modelName, defaultVersion, versions, modelRefVersion, modelRefSubPath, mount,
	)
	if blocked != nil {
		return modelVersionInfo{}, blocked
	}

	ver, ok := findModelVersion(versions, selected)
	if !ok {
		msg := fmt.Sprintf("%s %q defaultVersion %q is not listed in spec.versions", kind, modelName, selected)
		if strictExplicit {
			msg = fmt.Sprintf("%s %q has no version %q", kind, modelName, selected)
		}
		return modelVersionInfo{}, &ports.ModelMountResult{
			Mount:   mount,
			Ready:   false,
			Reason:  ports.ReasonModelSourceUnavailable,
			Message: msg,
		}
	}

	switch ver.State {
	case versionStateReady, versionStateDeprecated:
		return ver, nil
	case versionStatePreparing:
		return modelVersionInfo{}, &ports.ModelMountResult{
			Mount: mount,
			Ready: false,
			Message: fmt.Sprintf("Waiting for %s %q version %q to become Ready (state: %s)",
				kind, modelName, ver.Version, ver.State),
		}
	default:
		return modelVersionInfo{}, &ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("%s %q version %q is in non-mountable state %q",
				kind, modelName, ver.Version, ver.State),
		}
	}
}

func resolveTargetVersionName(
	kind, modelName, defaultVersion string,
	versions []modelVersionInfo,
	modelRefVersion, modelRefSubPath string,
	mount inferpack.ModelMountSpec,
) (selected string, strictExplicit bool, blocked *ports.ModelMountResult) {
	if explicitVer := strings.TrimSpace(modelRefVersion); explicitVer != "" {
		if explicitVer == reservedVersionCurrent {
			return "", false, &ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonModelSourceUnavailable,
				Message: fmt.Sprintf("Version %q is reserved by ModelHub; omit spec.modelRef.version to use defaultVersion",
					reservedVersionCurrent),
			}
		}
		return explicitVer, true, nil
	}

	if explicitSub := strings.Trim(strings.TrimSpace(modelRefSubPath), "/"); explicitSub != "" {
		prefix := modelName + "/"
		if rest, ok := strings.CutPrefix(explicitSub, prefix); ok {
			seg, _, _ := strings.Cut(rest, "/")
			if seg != "" && seg != reservedVersionCurrent {
				return seg, true, nil
			}
		} else if !strings.Contains(explicitSub, "/") && explicitSub != reservedVersionCurrent {
			if _, ok := findModelVersion(versions, explicitSub); ok {
				return explicitSub, true, nil
			}
		}
	}

	if defaultVersion != "" {
		return defaultVersion, false, nil
	}

	hasPreparing := false
	hasMountable := false
	for _, v := range versions {
		switch v.State {
		case versionStatePreparing:
			hasPreparing = true
		case versionStateReady, versionStateDeprecated:
			hasMountable = true
		}
	}
	if hasPreparing && !hasMountable {
		return "", false, &ports.ModelMountResult{
			Mount: mount,
			Ready: false,
			Message: fmt.Sprintf("Waiting for %s %q to publish a Ready version (no defaultVersion set; versions are Preparing)",
				kind, modelName),
		}
	}
	return "", false, &ports.ModelMountResult{
		Mount:  mount,
		Ready:  false,
		Reason: ports.ReasonModelSourceUnavailable,
		Message: fmt.Sprintf("%s %q has no spec.defaultVersion; specify spec.modelRef.version or set defaultVersion",
			kind, modelName),
	}
}

func (r *Resolver) validatePoolAndAccess(
	ctx context.Context,
	svc *v1.InferenceService,
	obj *unstructured.Unstructured,
	mount inferpack.ModelMountSpec,
	kind, poolRef, expectedPoolPurpose string,
) (*ports.ModelMountResult, error) {
	var cachedNS *corev1.Namespace
	loadNS := func() (*corev1.Namespace, bool, error) {
		if cachedNS != nil {
			return cachedNS, true, nil
		}
		ns := &corev1.Namespace{}
		if err := r.Reader.Get(ctx, types.NamespacedName{Name: svc.Namespace}, ns); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		cachedNS = ns
		return cachedNS, true, nil
	}

	pool, err := r.getModelHubObject(ctx, KindClusterModelPool, "", poolRef)
	switch {
	case err == nil:
		if denied, checkErr := checkPoolUsable(pool, svc.Namespace, kind, obj.GetName(), expectedPoolPurpose, mount, loadNS); checkErr != nil || denied != nil {
			return denied, checkErr
		}
	case apierrors.IsNotFound(err):
		return &ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ClusterModelPool %q referenced by %s %q does not exist",
				poolRef, kind, obj.GetName()),
		}, nil
	case !isKindUnavailable(err):
		return nil, err
	}

	if kind == KindClusterModel {
		return checkClusterModelAccessPolicy(obj, svc, mount, loadNS)
	}
	return nil, nil
}

func checkPoolUsable(
	pool *unstructured.Unstructured,
	svcNS, kind, modelName, expectedPurpose string,
	mount inferpack.ModelMountSpec,
	loadNS func() (*corev1.Namespace, bool, error),
) (*ports.ModelMountResult, error) {
	if !pool.GetDeletionTimestamp().IsZero() {
		return &ports.ModelMountResult{
			Mount:   mount,
			Ready:   false,
			Reason:  ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ClusterModelPool %q is being deleted", pool.GetName()),
		}, nil
	}
	purpose, _, _ := unstructured.NestedString(pool.Object, "spec", "purpose")
	purpose = strings.TrimSpace(purpose)
	if purpose == "" {
		purpose = poolPurposePublic
	}
	if purpose != expectedPurpose {
		return &ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ClusterModelPool %q has purpose %q, expected %q for %s %q",
				pool.GetName(), purpose, expectedPurpose, kind, modelName),
		}, nil
	}
	selMap, found, _ := unstructured.NestedMap(pool.Object, "spec", "namespaceSelector")
	if !found || len(selMap) == 0 {
		return nil, nil
	}
	matched, err := matchesNamespaceSelector(selMap, loadNS)
	if err != nil {
		return nil, err
	}
	if !matched {
		return &ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ClusterModelPool %q is not projected into namespace %q (namespace does not match namespaceSelector)",
				pool.GetName(), svcNS),
		}, nil
	}
	return nil, nil
}

func checkClusterModelAccessPolicy(
	cm *unstructured.Unstructured,
	svc *v1.InferenceService,
	mount inferpack.ModelMountSpec,
	loadNS func() (*corev1.Namespace, bool, error),
) (*ports.ModelMountResult, error) {
	apMap, found, _ := unstructured.NestedMap(cm.Object, "spec", "accessPolicy")
	if !found || len(apMap) == 0 {
		return nil, nil
	}
	if selMap, ok, _ := unstructured.NestedMap(apMap, "namespaceSelector"); ok && len(selMap) > 0 {
		matched, err := matchesNamespaceSelector(selMap, loadNS)
		if err != nil {
			return nil, err
		}
		if !matched {
			return &ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonModelSourceUnavailable,
				Message: fmt.Sprintf("ClusterModel %q accessPolicy forbids mounting in namespace %q",
					cm.GetName(), svc.Namespace),
			}, nil
		}
	}
	if reqLic, _, _ := unstructured.NestedBool(apMap, "requireLicenseAcceptance"); reqLic {
		if !isLicenseAccepted(svc.Annotations, cm.GetName()) {
			return &ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonModelSourceUnavailable,
				Message: fmt.Sprintf("ClusterModel %q requires license acceptance via annotation %s",
					cm.GetName(), annotationAcceptLic),
			}, nil
		}
	}
	return nil, nil
}

func matchesNamespaceSelector(
	selMap map[string]any,
	loadNS func() (*corev1.Namespace, bool, error),
) (bool, error) {
	var ls metav1.LabelSelector
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(selMap, &ls); err != nil {
		return false, fmt.Errorf("decode namespaceSelector: %w", err)
	}
	if len(ls.MatchLabels) == 0 && len(ls.MatchExpressions) == 0 {
		return true, nil
	}
	sel, err := metav1.LabelSelectorAsSelector(&ls)
	if err != nil {
		return false, fmt.Errorf("invalid namespaceSelector: %w", err)
	}
	ns, ok, err := loadNS()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	return sel.Matches(labels.Set(ns.Labels)), nil
}

func isLicenseAccepted(annotations map[string]string, modelName string) bool {
	val := strings.TrimSpace(annotations[annotationAcceptLic])
	if val == "true" {
		return true
	}
	for item := range strings.SplitSeq(val, ",") {
		if strings.TrimSpace(item) == modelName {
			return true
		}
	}
	return false
}

func validateResolvedSubPath(subPath string) error {
	if subPath == "" || strings.HasPrefix(subPath, "/") || strings.ContainsAny(subPath, "\\\x00\r\n") {
		return fmt.Errorf("must be a clean relative path")
	}
	for seg := range strings.SplitSeq(subPath, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("contains invalid path segment %q", seg)
		}
	}
	return nil
}

func (r *Resolver) resolveLegacyModelArtifact(
	ctx context.Context,
	svc *v1.InferenceService,
	mount inferpack.ModelMountSpec,
	refNS string,
	v03Installed bool,
) (ports.ModelMountResult, error) {
	art, err := r.getModelHubObject(ctx, KindModelArtifact, refNS, svc.Spec.ModelRef.Name)
	switch {
	case isKindUnavailable(err):
		if mount.PVCName != "" {
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration",
			}, nil
		}
		if denied, authErr := r.checkCrossNS(ctx, svc.Namespace, "InferenceService", nil, refNS, svc.Spec.ModelRef.Name); authErr != nil {
			return ports.ModelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
		} else if denied {
			return ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonCrossNamespaceDenied,
				Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
					refNS, svc.Spec.ModelRef.Name),
			}, nil
		}
		if v03Installed {
			return ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonModelSourceUnavailable,
				Message: fmt.Sprintf("Model %s/%s and ClusterModel %q do not exist and spec.modelRef.pvcName is empty; "+
					"nothing can be mounted for modelRef.name %q",
					refNS, svc.Spec.ModelRef.Name, svc.Spec.ModelRef.Name, svc.Spec.ModelRef.Name),
			}, nil
		}
		return ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ModelHub API %s/%s is not installed and spec.modelRef.pvcName is empty; "+
				"ModelArtifact/ClusterModel %q cannot be resolved, so no model volume can be mounted",
				APIGroup, APIVersion, svc.Spec.ModelRef.Name),
		}, nil
	case apierrors.IsNotFound(err):
		if denied, authErr := r.checkCrossNS(ctx, svc.Namespace, "InferenceService", nil, refNS, svc.Spec.ModelRef.Name); authErr != nil {
			return ports.ModelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
		} else if denied {
			return ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonCrossNamespaceDenied,
				Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
					refNS, svc.Spec.ModelRef.Name),
			}, nil
		}
		if mount.PVCName != "" {
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration",
			}, nil
		}
		return ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ModelArtifact %s/%s does not exist and spec.modelRef.pvcName is empty; "+
				"nothing can be mounted for modelRef.name %q",
				refNS, svc.Spec.ModelRef.Name, svc.Spec.ModelRef.Name),
		}, nil
	case err != nil:
		return ports.ModelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
	}

	if denied, authErr := r.checkCrossNS(ctx, svc.Namespace, "InferenceService", art, refNS, svc.Spec.ModelRef.Name); authErr != nil {
		return ports.ModelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
	} else if denied {
		return ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonCrossNamespaceDenied,
			Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
				refNS, svc.Spec.ModelRef.Name),
		}, nil
	}

	digest, _, _ := unstructured.NestedString(art.Object, "spec", "ociDigest")
	mount.ActiveDigest = digest

	caches := &unstructured.UnstructuredList{}
	caches.SetGroupVersionKind(schema.GroupVersionKind{
		Group: APIGroup, Version: APIVersion, Kind: KindModelCacheList,
	})
	if err := r.Reader.List(ctx, caches, client.InNamespace(refNS)); err == nil {
		for i := range caches.Items {
			c := &caches.Items[i]
			artRef, _, _ := unstructured.NestedString(c.Object, "spec", "artifactRef", "name")
			if artRef != svc.Spec.ModelRef.Name {
				continue
			}
			mount.BoundCache = c.GetName()
			phase, _, _ := unstructured.NestedString(c.Object, "status", "phase")
			claimName, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "claimName")
			subPath, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "subPath")
			if claimName == "" {
				claimName, _, _ = unstructured.NestedString(c.Object, "spec", "sharedFilesystem", "pvcName")
			}
			if phase == phaseReady && claimName != "" {
				mount.PVCName = claimName
				mount.SubPath = subPath
				return ports.ModelMountResult{
					Mount:   mount,
					Ready:   true,
					Message: "Bound ready ModelCache " + c.GetName(),
				}, nil
			}
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   false,
				Message: "Waiting for ModelCache " + c.GetName() + " to become Ready",
			}, nil
		}
	}
	return ports.ModelMountResult{Mount: mount, Ready: true, Message: "ModelArtifact resolved"}, nil
}

// LookupAdapterArtifact fetches the ModelArtifact named by binding.Spec.AdapterArtifactRef.
// Returns (nil, nil) when AdapterArtifactRef.Name is empty, ModelHub CRD is absent,
// or the artifact does not exist.
func LookupAdapterArtifact(
	ctx context.Context,
	reader client.Reader,
	binding *v1.LoRABinding,
) (*unstructured.Unstructured, error) {
	if strings.TrimSpace(binding.Spec.AdapterArtifactRef.Name) == "" {
		return nil, nil
	}
	artNS := defaultNS(binding.Spec.AdapterArtifactRef.Namespace, binding.Namespace)
	art := &unstructured.Unstructured{}
	art.SetGroupVersionKind(schema.GroupVersionKind{
		Group: APIGroup, Version: APIVersion, Kind: KindModelArtifact,
	})
	err := reader.Get(ctx, types.NamespacedName{Namespace: artNS, Name: binding.Spec.AdapterArtifactRef.Name}, art)
	if isKindUnavailable(err) || apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return art, nil
}

// ValidateAdapter checks cross-namespace authorization, adapter rank, and base model
// digest compatibility when AdapterArtifactRef is set.
func (r *Resolver) ValidateAdapter(
	ctx context.Context,
	binding *v1.LoRABinding,
	baseSvc *v1.InferenceService,
) (string, error) {
	if err := inferpack.ValidateLoRABinding(binding); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	if strings.TrimSpace(binding.Spec.AdapterArtifactRef.Name) == "" {
		return "", nil
	}
	artNS := defaultNS(binding.Spec.AdapterArtifactRef.Namespace, binding.Namespace)
	art, err := LookupAdapterArtifact(ctx, r.Reader, binding)
	if err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	if denied, authErr := r.checkCrossNS(ctx, binding.Namespace, "LoRABinding", art, artNS, binding.Spec.AdapterArtifactRef.Name); authErr != nil {
		return ports.ReasonCrossNamespaceDenied, authErr
	} else if denied {
		return ports.ReasonCrossNamespaceDenied, fmt.Errorf(
			"cross-namespace AdapterArtifactRef %s/%s is not authorized by target policy",
			artNS, binding.Spec.AdapterArtifactRef.Name)
	}
	if art == nil {
		return "", nil
	}
	if err := CheckAdapterRank(art, baseSvc); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	if err := CheckAdapterBaseDigest(art, baseSvc); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	return "", nil
}

// CheckAdapterRank rejects an adapter whose spec.loraSpec.rank exceeds base maxLoRARank.
func CheckAdapterRank(art *unstructured.Unstructured, baseSvc *v1.InferenceService) error {
	if baseSvc == nil || baseSvc.Spec.MultiLoRA == nil {
		return nil
	}
	if maxRank := baseSvc.Spec.MultiLoRA.MaxLoRARank; maxRank > 0 {
		rank, found, _ := unstructured.NestedInt64(art.Object, "spec", "loraSpec", "rank")
		if found && int32(rank) > maxRank {
			return fmt.Errorf("adapter lora rank %d exceeds base maxLoRARank %d", rank, maxRank)
		}
	}
	return nil
}

// CheckAdapterBaseDigest rejects an adapter whose baseModelRef.ociDigest differs
// from baseSvc.Status.ActiveModelDigest.
func CheckAdapterBaseDigest(art *unstructured.Unstructured, baseSvc *v1.InferenceService) error {
	if baseSvc == nil {
		return nil
	}
	adapterDigest, _, _ := unstructured.NestedString(art.Object, "spec", "baseModelRef", "ociDigest")
	running := baseSvc.Status.ActiveModelDigest
	if adapterDigest == "" || running == "" || adapterDigest == running {
		return nil
	}
	return fmt.Errorf("adapter base digest %s does not match base running digest %s", adapterDigest, running)
}

func (r *Resolver) checkCrossNS(
	ctx context.Context,
	srcNS, srcKind string,
	targetObj client.Object,
	targetNS, targetName string,
) (denied bool, err error) {
	if targetNS == srcNS || r.Authorize == nil {
		return false, nil
	}
	allowed, authErr := r.Authorize(ctx, r.Reader, srcNS, v1.GroupVersion.Group,
		srcKind, targetObj, APIGroup, KindModelArtifact, targetNS, targetName)
	if authErr != nil {
		return false, authErr
	}
	return !allowed, nil
}
