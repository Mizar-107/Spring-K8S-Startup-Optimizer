// Package controller implements the Pod CPU scale-down reconciler for
// optimizing Spring Boot startup times via Kubernetes In-Place Pod Vertical
// Scaling (KEP-1287). Only CPU resources are modified; memory is never touched
// to avoid Linux OOM-kill risks with the JVM.
package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	// AnnotationTargetCPU is the annotation that opts a Pod into CPU
	// scale-down. Its value is the target CPU quantity (e.g. "0.5", "500m").
	AnnotationTargetCPU = "optimize.startup/target-cpu"

	// AnnotationScaledDown records that the operator has already resized
	// the Pod so we don't patch it on every reconcile.
	AnnotationScaledDown = "optimize.startup/scaled-down"
)

// PodCPUScaleDownReconciler watches Pods annotated with AnnotationTargetCPU.
// Once a Pod becomes Ready it patches the CPU requests/limits in-place to the
// target value. Memory is never modified.
//
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods/status,verbs=get
type PodCPUScaleDownReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// Reconcile handles a single Pod event.
func (r *PodCPUScaleDownReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// ── 1. Fetch the Pod ────────────────────────────────────────────────
	var pod corev1.Pod
	if err := r.Get(ctx, req.NamespacedName, &pod); err != nil {
		// Pod was deleted; nothing to do.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// ── 2. Check for the opt-in annotation ──────────────────────────────
	targetCPUStr, ok := pod.Annotations[AnnotationTargetCPU]
	if !ok {
		// Not our concern — skip.
		return ctrl.Result{}, nil
	}

	// ── 3. Skip if we already resized this Pod ──────────────────────────
	if _, done := pod.Annotations[AnnotationScaledDown]; done {
		return ctrl.Result{}, nil
	}

	// ── 4. Parse the target CPU quantity ────────────────────────────────
	targetCPU, err := resource.ParseQuantity(targetCPUStr)
	if err != nil {
		logger.Error(err, "invalid target-cpu annotation value", "value", targetCPUStr)
		// Don't requeue; a bad annotation won't fix itself.
		return ctrl.Result{}, nil
	}

	// ── 5. Wait until the Pod is Ready ──────────────────────────────────
	if !isPodReady(&pod) {
		logger.V(1).Info("pod not ready yet, requeueing", "pod", req.NamespacedName)
		// The watch will re-trigger when status changes, but an explicit
		// requeue provides a safety-net.
		return ctrl.Result{Requeue: true}, nil
	}

	// ── 6. Build the in-place CPU-only resize patch ─────────────────────
	logger.Info("pod is Ready — scaling down CPU",
		"pod", req.NamespacedName,
		"targetCPU", targetCPU.String(),
	)

	patch, err := buildCPUResizePatch(&pod, targetCPU)
	if err != nil {
		logger.Error(err, "failed to build resize patch")
		return ctrl.Result{}, err
	}

	if err := r.Patch(ctx, &pod, patch); err != nil {
		logger.Error(err, "failed to apply CPU resize patch")
		return ctrl.Result{}, err
	}

	// ── 7. Stamp the "done" annotation so we don't patch again ──────────
	markPatch := client.MergeFrom(pod.DeepCopy())
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[AnnotationScaledDown] = "true"
	if err := r.Patch(ctx, &pod, markPatch); err != nil {
		logger.Error(err, "failed to set scaled-down annotation")
		return ctrl.Result{}, err
	}

	logger.Info("CPU scale-down complete", "pod", req.NamespacedName)
	return ctrl.Result{}, nil
}

// SetupWithManager registers the reconciler with the controller-runtime
// manager. An annotation-changed predicate is used so the controller only
// enqueues Pods that carry our annotation.
func (r *PodCPUScaleDownReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		WithEventFilter(predicate.NewPredicateFuncs(func(o client.Object) bool {
			annotations := o.GetAnnotations()
			_, has := annotations[AnnotationTargetCPU]
			return has
		})).
		Complete(r)
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// isPodReady returns true when the Pod has condition Ready=True.
func isPodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// buildCPUResizePatch creates a strategic-merge-patch that sets the CPU
// requests and limits for every container in the Pod to the target value.
// Memory fields are deliberately omitted so they are left untouched by the
// API server.
func buildCPUResizePatch(pod *corev1.Pod, targetCPU resource.Quantity) (client.Patch, error) {
	// We build a minimal JSON patch against the current object.
	// Using MergeFrom ensures we only send the diff.
	patched := pod.DeepCopy()

	if len(patched.Spec.Containers) == 0 {
		return nil, fmt.Errorf("pod %s/%s has no containers", pod.Namespace, pod.Name)
	}

	for i := range patched.Spec.Containers {
		c := &patched.Spec.Containers[i]

		// Ensure maps exist.
		if c.Resources.Requests == nil {
			c.Resources.Requests = corev1.ResourceList{}
		}
		if c.Resources.Limits == nil {
			c.Resources.Limits = corev1.ResourceList{}
		}

		c.Resources.Requests[corev1.ResourceCPU] = targetCPU.DeepCopy()
		c.Resources.Limits[corev1.ResourceCPU] = targetCPU.DeepCopy()
	}

	return client.MergeFrom(pod), nil
}

// PodNamespacedName is a small helper used in tests and logging.
func PodNamespacedName(pod *corev1.Pod) types.NamespacedName {
	return types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
}
