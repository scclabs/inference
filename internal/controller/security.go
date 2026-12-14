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
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	crossNamespaceDeniedReason = "CrossNamespaceDenied"
	gatewayAPIGroup            = "gateway.networking.k8s.io"
	gatewayAPIV1Beta1          = "v1beta1"
	trainJobAPIGroup           = "trainjob.scclabs.dev"
)

var referenceGrantGVKs = []schema.GroupVersionKind{
	{Group: gatewayAPIGroup, Version: gatewayAPIV1Beta1, Kind: "ReferenceGrantList"},
	{Group: gatewayAPIGroup, Version: "v1", Kind: "ReferenceGrantList"},
}

var referenceGrantObjectGVKs = []schema.GroupVersionKind{
	{Group: gatewayAPIGroup, Version: gatewayAPIV1Beta1, Kind: "ReferenceGrant"},
	{Group: gatewayAPIGroup, Version: "v1", Kind: "ReferenceGrant"},
}

// defaultNamespace returns ns if non-empty, otherwise fallback.
func defaultNamespace(ns, fallback string) string {
	if s := strings.TrimSpace(ns); s != "" {
		return s
	}
	return fallback
}

// authorizeCrossNamespace verifies whether a resource of (srcGroup, srcKind) in srcNS
// is authorized to reference a target object of (targetGroup, targetKind) named
// targetName in targetNS. Same-namespace references are always allowed. Cross-namespace
// references fail closed unless the target object carries an explicit opt-in annotation
// (infer.scclabs.dev/allow-cross-namespace: "true" or infer.scclabs.dev/allowed-namespaces)
// or a Gateway API ReferenceGrant in targetNS permits the reference.
func authorizeCrossNamespace(
	ctx context.Context,
	reader client.Reader,
	srcNS, srcGroup, srcKind string,
	targetObj client.Object,
	targetGroup, targetKind, targetNS, targetName string,
) (bool, error) {
	resolvedNS := defaultNamespace(targetNS, srcNS)
	if resolvedNS == srcNS {
		return true, nil
	}
	if hasCrossNamespaceOptInAnnotation(targetObj, srcNS) {
		return true, nil
	}
	if reader == nil {
		return false, nil
	}
	return checkReferenceGrants(ctx, reader, srcNS, srcGroup, srcKind, targetGroup, targetKind, resolvedNS, targetName)
}

func hasCrossNamespaceOptInAnnotation(obj client.Object, srcNS string) bool {
	if obj == nil {
		return false
	}
	ann := obj.GetAnnotations()
	if len(ann) == 0 {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(ann[v1.AnnotationAllowCrossNamespace]), "true") {
		return true
	}
	if allowed := strings.TrimSpace(ann[v1.AnnotationAllowedNamespaces]); allowed != "" {
		for item := range strings.SplitSeq(allowed, ",") {
			ns := strings.TrimSpace(item)
			if ns == "*" || ns == srcNS {
				return true
			}
		}
	}
	return false
}

func checkReferenceGrants(
	ctx context.Context,
	reader client.Reader,
	srcNS, srcGroup, srcKind string,
	targetGroup, targetKind, targetNS, targetName string,
) (bool, error) {
	for _, listGVK := range referenceGrantGVKs {
		grants := &unstructured.UnstructuredList{}
		grants.SetGroupVersionKind(listGVK)
		err := reader.List(ctx, grants, client.InNamespace(targetNS))
		if meta.IsNoMatchError(err) {
			continue
		}
		if err != nil {
			return false, err
		}
		for i := range grants.Items {
			if referenceGrantMatches(&grants.Items[i], srcNS, srcGroup, srcKind, targetGroup, targetKind, targetName) {
				return true, nil
			}
		}
		return false, nil
	}
	return false, nil
}

func referenceGrantMatches(
	grant *unstructured.Unstructured,
	srcNS, srcGroup, srcKind string,
	targetGroup, targetKind, targetName string,
) bool {
	fromList, found, _ := unstructured.NestedSlice(grant.Object, "spec", "from")
	if !found {
		return false
	}
	fromMatch := false
	for _, raw := range fromList {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		fg, _ := m["group"].(string)
		fk, _ := m["kind"].(string)
		fn, _ := m["namespace"].(string)
		if fg == srcGroup && fk == srcKind && fn == srcNS {
			fromMatch = true
			break
		}
	}
	if !fromMatch {
		return false
	}
	toList, found, _ := unstructured.NestedSlice(grant.Object, "spec", "to")
	if !found {
		return false
	}
	for _, raw := range toList {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		tg, _ := m["group"].(string)
		tk, _ := m["kind"].(string)
		tn, _ := m["name"].(string)
		if tg == targetGroup && tk == targetKind && (tn == "" || tn == targetName) {
			return true
		}
	}
	return false
}

// watchFirstInstalledGVK attaches a Watches clause for the first GVK installed
// in mgr's RESTMapper, skipping cleanly when optional CRDs are absent.
func watchFirstInstalledGVK(
	mgr ctrl.Manager,
	bldr *builder.Builder,
	gvks []schema.GroupVersionKind,
	mapFn handler.MapFunc,
) *builder.Builder {
	mapper := mgr.GetRESTMapper()
	for _, gvk := range gvks {
		if _, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version); err == nil {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(gvk)
			return bldr.Watches(u, handler.EnqueueRequestsFromMapFunc(mapFn))
		}
	}
	return bldr
}
