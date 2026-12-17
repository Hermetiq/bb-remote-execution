package invocation

import (
	"context"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/buildqueuestate"
	"github.com/buildbarn/bb-storage/pkg/digest"

	"google.golang.org/protobuf/types/known/anypb"
)

type platformPropertyKeyExtractor struct {
	propertyName string
}

// NewPlatformPropertyKeyExtractor creates a KeyExtractor that returns a Key
// that is based on the platform properties of the action having a given
// name, and the instance name. Actions that don't have such a property are
// grouped together.
//
// This can be used to let InMemoryBuildQueue prefer assigning actions that
// use the same tool to the same worker, by using the property
// "persistentWorkerKey". The instance name is included, because persistent
// workers are not reused for actions having a different one.
func NewPlatformPropertyKeyExtractor(propertyName string) KeyExtractor {
	return &platformPropertyKeyExtractor{
		propertyName: propertyName,
	}
}

func (ke *platformPropertyKeyExtractor) ExtractKey(ctx context.Context, digestFunction digest.Function, action *remoteexecution.Action, requestMetadata *remoteexecution.RequestMetadata) (Key, error) {
	var key buildqueuestate.PlatformQueueName
	for _, property := range action.GetPlatform().GetProperties() {
		if property.Name == ke.propertyName {
			if key.Platform == nil {
				key.InstanceNamePrefix = digestFunction.GetInstanceName().String()
				key.Platform = &remoteexecution.Platform{}
			}
			key.Platform.Properties = append(key.Platform.Properties, property)
		}
	}
	any, err := anypb.New(&key)
	if err != nil {
		return "", err
	}
	return NewKey(any)
}
