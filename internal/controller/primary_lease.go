/*
Copyright © contributors to CloudNativePG, established as
CloudNativePG a Series of LF Projects, LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

SPDX-License-Identifier: Apache-2.0
*/

package controller

import (
	"context"
	"fmt"

	"github.com/cloudnative-pg/machinery/pkg/log"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrs "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	apiv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/cloudnative-pg/cloudnative-pg/pkg/utils"
)

// primaryLeasePredicate enqueues the parent Cluster only when the owned Lease
// is deleted. Renew/holder updates happen every few seconds and would otherwise
// trigger a reconcile storm.
var primaryLeasePredicate = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	UpdateFunc:  func(event.UpdateEvent) bool { return false },
	DeleteFunc:  func(event.DeleteEvent) bool { return true },
	GenericFunc: func(event.GenericEvent) bool { return false },
}

// reconcilePrimaryLease ensures a Lease object named after the cluster exists and is owned by it.
// The instance manager uses this lease as a primary-election mutex.
func (r *ClusterReconciler) reconcilePrimaryLease(ctx context.Context, cluster *apiv1.Cluster) error {
	contextLogger := log.FromContext(ctx)

	lease := coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cluster.Namespace,
			Name:      cluster.Name,
		},
	}
	cluster.SetInheritedDataAndOwnership(&lease.ObjectMeta)

	err := r.Create(ctx, &lease)
	switch {
	case err == nil:
		contextLogger.Info("Created primary lease", "leaseName", lease.Name)
		return nil
	case !apierrs.IsAlreadyExists(err):
		return err
	}

	// A lease with our name already exists. Either we already own it (common
	// path, every reconcile) or it is a leftover from a previous incarnation
	// of this cluster that Kubernetes GC has not yet cleaned up. In the second
	// case we adopt it so the current Cluster's deletion eventually cascades
	// to it; if it is controlled by anything else we refuse to take over.
	existing := &coordinationv1.Lease{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(&lease), existing); err != nil {
		return err
	}
	switch classifyLeaseAdoption(existing, cluster) {
	case adoptAlreadyOurs:
		return r.removeStaleLeasePosition(ctx, client.ObjectKeyFromObject(existing))
	case adoptRefuseForeign:
		owner := metav1.GetControllerOf(existing)
		err := fmt.Errorf("primary lease %s/%s is controlled by %s %q, refusing to adopt",
			existing.Namespace, existing.Name, owner.Kind, owner.Name)
		r.Recorder.Eventf(cluster, "Warning", "PrimaryLeaseConflict", "%v", err)
		return err
	case adoptOrphan:
		cluster.SetInheritedDataAndOwnership(&existing.ObjectMeta)
		if err := r.Update(ctx, existing); err != nil {
			return err
		}
		contextLogger.Info("Adopted orphan primary lease", "leaseName", existing.Name)
	}
	return nil
}

// leasePositionAnnotationName is the annotation in which a CloudNativePG 1.31
// primary publishes its WAL position. This version never updates it.
const leasePositionAnnotationName = utils.MetadataNamespace + "/position"

// removeStaleLeasePosition drops the position left behind by a CloudNativePG
// 1.31 primary after a rollback. A failover on this version moves the cluster
// to a later timeline without updating the annotation. After upgrading again, a
// 1.31 replica would compare itself to that old position and refuse to promote.
func (r *ClusterReconciler) removeStaleLeasePosition(ctx context.Context, key client.ObjectKey) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		lease := &coordinationv1.Lease{}
		if err := r.Get(ctx, key, lease); err != nil {
			return client.IgnoreNotFound(err)
		}
		if _, found := lease.Annotations[leasePositionAnnotationName]; !found {
			return nil
		}
		delete(lease.Annotations, leasePositionAnnotationName)
		if err := r.Update(ctx, lease); err != nil {
			return err
		}
		log.FromContext(ctx).Info("Removed the primary position left by a newer operator", "leaseName", lease.Name)
		return nil
	})
}

// leaseAdoption is the decision made about an existing Lease named after the
// cluster but not (yet) controlled by it.
type leaseAdoption int

const (
	// adoptAlreadyOurs means the lease is already controlled by this cluster
	// (UID match). No write is needed.
	adoptAlreadyOurs leaseAdoption = iota
	// adoptOrphan means the lease has no controllerRef, or its controllerRef
	// points at a previous incarnation of this same cluster (same Kind, same
	// APIVersion, same name, different UID). Safe to rewrite ownership.
	adoptOrphan
	// adoptRefuseForeign means the lease is genuinely controlled by something
	// else (different kind, different apiVersion, or different name). We must
	// not take it over.
	adoptRefuseForeign
)

// classifyLeaseAdoption decides what to do with an existing Lease named after
// the cluster. It is pure so the three branches can be unit-tested without an
// apiserver.
func classifyLeaseAdoption(existing *coordinationv1.Lease, cluster *apiv1.Cluster) leaseAdoption {
	if metav1.IsControlledBy(existing, cluster) {
		return adoptAlreadyOurs
	}
	owner := metav1.GetControllerOf(existing)
	if owner == nil {
		return adoptOrphan
	}
	if owner.Kind == apiv1.ClusterKind &&
		owner.APIVersion == apiv1.SchemeGroupVersion.String() &&
		owner.Name == cluster.Name {
		return adoptOrphan
	}
	return adoptRefuseForeign
}
