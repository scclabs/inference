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

import "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

const (
	fieldMetadata  = "metadata"
	fieldName      = "name"
	fieldKind      = "kind"
	fieldPort      = "port"
	fieldNamespace = "namespace"
	fieldLabels    = "labels"
	fieldSpec      = "spec"
	fieldType      = "type"
	portNameHTTP   = "http"
	portNameGRPC   = "grpc"
)

func newNamespacedUnstructured(
	apiVersion, kind, name, namespace string,
	labels any,
	spec map[string]any,
) *unstructured.Unstructured {
	metaMap := map[string]any{
		fieldName:      name,
		fieldNamespace: namespace,
	}
	switch l := labels.(type) {
	case map[string]any:
		if len(l) > 0 {
			metaMap[fieldLabels] = l
		}
	case map[string]string:
		if len(l) > 0 {
			lm := make(map[string]any, len(l))
			for k, v := range l {
				lm[k] = v
			}
			metaMap[fieldLabels] = lm
		}
	}
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion":  apiVersion,
			fieldKind:     kind,
			fieldMetadata: metaMap,
			fieldSpec:     spec,
		},
	}
}
