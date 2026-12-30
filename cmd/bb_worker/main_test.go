package main

import (
	"testing"

	virtual_configuration "github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/configuration"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_worker"
	"github.com/stretchr/testify/require"
)

func TestGetChildDirectoriesAttributeCaching(t *testing.T) {
	regular := &bb_worker.RunnerConfiguration{}
	persistent := &bb_worker.RunnerConfiguration{EnablePersistentWorkers: true}

	t.Run("Disabled", func(t *testing.T) {
		require.Equal(
			t,
			virtual_configuration.LongAttributeCaching,
			getChildDirectoriesAttributeCaching([]*bb_worker.RunnerConfiguration{regular, regular}),
		)
	})

	t.Run("EnabledOnOneRunner", func(t *testing.T) {
		// Runners share the mount, so a single one suffices.
		require.Equal(
			t,
			virtual_configuration.NoAttributeCaching,
			getChildDirectoriesAttributeCaching([]*bb_worker.RunnerConfiguration{regular, persistent, regular}),
		)
	})
}
