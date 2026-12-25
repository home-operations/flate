package reach

import (
	"fmt"
	"slices"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	sharedInput     = "shared-component"
	scheduledInput  = "schedule-component"
	fileEdit        = "generator"
	fileRename      = "rename"
	crdEdit         = "crd"
	intervalEdit    = "interval"
	timeoutEdit     = "timeout"
	globalEdit      = "global-configmap"
	applicationRoot = "packages"
	system          = fluxopv1.DefaultNamespace
	cluster         = "cluster"
	variables       = "settings"
	workload        = "workload"
	chartSource     = "charts"
	globalUsers     = 7
	unavailable     = 4
	independent     = 58
	globalReleases  = 60
	individual      = 34
	connectionSets  = 7
	registryOwners  = 9
	installer       = 7
	changed         = 8
	twoChildren     = 1
	groupWidth      = 8
	scheduledWidth  = 17
	untouched       = 62
	unrelated       = 184
)

func appName(index int) string { return fmt.Sprintf("app-%03d", index) }

func componentOwner(index int) manifest.NamedResource {
	namespace := workload
	const additionalNamespaces = 2
	if index >= scheduledWidth-additionalNamespaces {
		namespace = system
	}
	return testutil.KustomizationID(namespace, appName(index))
}

func registryOwner(index int) manifest.NamedResource {
	namespace := fmt.Sprintf("ancestor-%d", index)
	switch index {
	case installer:
		namespace = system
	case changed:
		namespace = workload
	}
	return testutil.KustomizationID(namespace, appName(index))
}

func appRelease(owner manifest.NamedResource) manifest.NamedResource {
	return testutil.HelmReleaseID(owner.Namespace, owner.Name)
}

func appSetting(index int) manifest.NamedResource {
	return testutil.KustomizationID(system, appName(index))
}

func settingRelease(index int) manifest.NamedResource {
	namespace := appName(index)
	if index >= individual {
		namespace = workload
	}
	return testutil.HelmReleaseID(namespace, appName(index))
}

func connection(index int) manifest.NamedResource {
	return manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      fluxopv1.ResourceSetKind,
		Namespace: appName(index),
		Name:      appName(index),
	}
}

func (c *reachCase) build(id manifest.NamedResource) {
	c.admissions = append(c.admissions, id.String())
	c.builders = append(c.builders, id.String())
	c.outputOwners = append(c.outputOwners, id.String())
}

func (c *reachCase) release(id manifest.NamedResource, n uint64) {
	c.admissions = append(c.admissions, id.String())
	c.templates[id.String()] = n
}

func reachCases() []reachCase {
	edits := []string{timeoutEdit, scheduledInput, sharedInput, fileEdit, intervalEdit, fileRename, globalEdit, crdEdit}
	cases := make([]reachCase, len(edits))
	for i, edit := range edits {
		c := &cases[i]
		c.name, c.entry, c.templates = edit, applicationRoot, make(map[string]uint64)
		switch edit {
		case timeoutEdit, intervalEdit:
			c.registryWork()
		case globalEdit:
			c.entry = cluster
			c.globalWork()
		case crdEdit:
			c.entry = cluster
			c.build(testutil.KustomizationID(system, applicationRoot))
			c.build(componentOwner(0))
			c.admissions = append(c.admissions, appRelease(componentOwner(0)).String())
			c.siblings(unrelated)
		case scheduledInput, sharedInput:
			width := groupWidth
			if edit == scheduledInput {
				width = scheduledWidth
			}
			for j := range width {
				owner := componentOwner(j)
				c.build(owner)
				c.admissions = append(c.admissions, appRelease(owner).String())
			}
		case fileEdit, fileRename:
			owner := componentOwner(0)
			c.build(owner)
			c.release(appRelease(owner), 1)
			c.outputOwners = append(c.outputOwners, appRelease(owner).String())
		}
	}
	return cases
}

func (c *reachCase) siblings(n int) {
	for i := range n {
		c.admissions = append(c.admissions, testutil.KustomizationID("unrelated", appName(i)).String())
	}
}

func (c *reachCase) registryWork() {
	c.build(testutil.KustomizationID(system, cluster))
	c.siblings(untouched)
	for i := range registryOwners {
		owner := registryOwner(i)
		c.build(owner)
		c.release(appRelease(owner), 1)
		if i != changed {
			c.prerequisiteParents = append(c.prerequisiteParents, owner.String())
		}
		if i == installer || i == changed {
			c.outputOwners = append(c.outputOwners, appRelease(owner).String())
		}
	}
	pair := registryOwner(twoChildren)
	c.release(testutil.HelmReleaseID(pair.Namespace, pair.Name+"-second"), 1)
}

func (c *reachCase) globalWork() {
	for _, name := range []string{variables, applicationRoot, chartSource, workload} {
		c.build(testutil.KustomizationID(system, name))
	}
	for i := range independent {
		c.build(appSetting(i))
	}
	// One active Kustomization produces only a filtered Secret.
	c.outputOwners = c.outputOwners[:len(c.outputOwners)-1]
	c.admissions = append(c.admissions, appSetting(independent).String())
	for i := range globalReleases {
		id := settingRelease(i)
		switch {
		case i < globalUsers:
			c.release(id, 2)
		case i < globalUsers+unavailable:
			c.admissions = append(c.admissions, id.String())
			c.failures = append(c.failures, id.String())
			continue
		default:
			c.release(id, 1)
		}
		c.outputOwners = append(c.outputOwners, id.String())
	}
	slices.Sort(c.failures)
	for i := range connectionSets {
		c.admissions = append(c.admissions, connection(i).String())
	}
}

func globalVariableUsers() []string {
	users := make([]string, globalUsers)
	for i := range users {
		users[i] = appSetting(i).String()
	}
	return users
}
