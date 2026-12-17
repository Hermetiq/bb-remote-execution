package invocation

import (
	"context"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"

	"google.golang.org/protobuf/types/known/anypb"
)

type platformPropertyKeyExtractor struct {
	propertyName string
}

// NewPlatformPropertyKeyExtractor creates a KeyExtractor that returns a Key
// that is based on the platform properties of the action having a given
// name. Actions that don't have such a property are grouped together.
//
// This can be used to let InMemoryBuildQueue prefer assigning actions that
// use the same tool to the same worker, by using the property
// "persistentWorkerKey".
func NewPlatformPropertyKeyExtractor(propertyName string) KeyExtractor {
	return &platformPropertyKeyExtractor{
		propertyName: propertyName,
	}
}

func (ke *platformPropertyKeyExtractor) ExtractKey(ctx context.Context, action *remoteexecution.Action, requestMetadata *remoteexecution.RequestMetadata) (Key, error) {
	var platform remoteexecution.Platform
	for _, property := range action.GetPlatform().GetProperties() {
		if property.Name == ke.propertyName {
			platform.Properties = append(platform.Properties, property)
		}
	}
	any, err := anypb.New(&platform)
	if err != nil {
		return "", err
	}
	return NewKey(any)
}
