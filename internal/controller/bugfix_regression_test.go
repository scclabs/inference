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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

func regressionScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestUnownedPDRouterCleanupSkipsForeignDeployment(t *testing.T) {
	s := regressionScheme(t)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "llm", Namespace: "team-a", UID: types.UID("uid-llm")},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
	}
	foreignRouterName := compiler.RoleDeploymentName("llm", "pd-router", false)
	foreignRouter := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foreignRouterName,
			Namespace: "team-a",
			Labels:    map[string]string{v1.LabelDeployment: "llm"},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc, foreignRouter).Build()
	r := &InferenceDeploymentReconciler{Client: cl, Scheme: s}

	plan, err := compiler.Compile(svc, compiler.CompileInput{
		IncludeWorkloads: true,
		DefaultEPPMode:   v1.EPPModeDisabled,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if _, err := r.applyCompiledPlan(context.Background(), svc, plan, true, false); err != nil {
		t.Fatalf("applyCompiledPlan: %v", err)
	}
	var stillThere appsv1.Deployment
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: foreignRouterName}, &stillThere); err != nil {
		t.Fatalf("unowned Deployment %s must not be deleted: %v", foreignRouterName, err)
	}
}
