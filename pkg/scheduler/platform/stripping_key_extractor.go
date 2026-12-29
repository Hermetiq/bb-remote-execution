package platform

import (
	"context"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/digest"

	"google.golang.org/protobuf/proto"
)

type strippingKeyExtractor struct {
	base          KeyExtractor
	propertyNames map[string]struct{}
}

// NewStrippingKeyExtractor creates a decorator for KeyExtractor that
// ignores platform properties having certain names.
//
// Actions are only assigned to workers whose platform properties are
// identical. This means that properties that don't describe the environment
// in which the action needs to run would cause the action to not match any
// worker. An example of this is "persistentWorkerKey", whose value is a
// hash of the tool that is used by the action.
//
// StaticKeyExtractor can also be used to make such actions match a worker,
// but it discards all of the action's properties. This implementation keeps
// the remaining ones, so that they can still be used to select workers. For
// example, actions that request different container images can be sent to
// different workers, even though all of them use persistent workers.
//
// This only affects the selection of workers. The action that is provided
// to the worker still contains the properties.
func NewStrippingKeyExtractor(base KeyExtractor, propertyNames []string) KeyExtractor {
	propertyNamesMap := make(map[string]struct{}, len(propertyNames))
	for _, propertyName := range propertyNames {
		propertyNamesMap[propertyName] = struct{}{}
	}
	return &strippingKeyExtractor{
		base:          base,
		propertyNames: propertyNamesMap,
	}
}

func (ke *strippingKeyExtractor) ExtractKey(ctx context.Context, digestFunction digest.Function, action *remoteexecution.Action) (Key, error) {
	properties := action.GetPlatform().GetProperties()
	strippedProperties := make([]*remoteexecution.Platform_Property, 0, len(properties))
	for _, property := range properties {
		if _, ok := ke.propertyNames[property.Name]; !ok {
			strippedProperties = append(strippedProperties, property)
		}
	}
	if len(strippedProperties) < len(properties) {
		// Leave the original action unmodified, as it still needs
		// to be provided to the worker.
		action = proto.Clone(action).(*remoteexecution.Action)
		action.Platform.Properties = strippedProperties
	}
	return ke.base.ExtractKey(ctx, digestFunction, action)
}
