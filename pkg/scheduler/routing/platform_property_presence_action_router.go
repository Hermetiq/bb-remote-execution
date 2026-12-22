package routing

import (
	"context"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/invocation"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/platform"
	"github.com/buildbarn/bb-storage/pkg/digest"
)

type platformPropertyPresenceActionRouter struct {
	propertyNames       map[string]struct{}
	presentActionRouter ActionRouter
	absentActionRouter  ActionRouter
}

// NewPlatformPropertyPresenceActionRouter creates an ActionRouter that
// forwards requests to one of two other ActionRouters, depending on whether
// the action has a platform property with one of the provided names. The
// value of the property is not considered.
//
// DemultiplexingActionRouter can only be used if all platform properties of
// the action are known up front. This is not the case for actions that use
// persistent workers, as the value of "persistentWorkerKey" is a hash of the
// tool that is used by the action.
//
// This router only determines that an action needs to be sent to workers
// that run persistent workers. To let the action's other platform
// properties determine which of those workers are used, forward such
// actions to a DemultiplexingActionRouter that uses
// platform.StrippingKeyExtractor.
func NewPlatformPropertyPresenceActionRouter(propertyNames []string, presentActionRouter, absentActionRouter ActionRouter) ActionRouter {
	propertyNamesMap := make(map[string]struct{}, len(propertyNames))
	for _, propertyName := range propertyNames {
		propertyNamesMap[propertyName] = struct{}{}
	}
	return &platformPropertyPresenceActionRouter{
		propertyNames:       propertyNamesMap,
		presentActionRouter: presentActionRouter,
		absentActionRouter:  absentActionRouter,
	}
}

func (ar *platformPropertyPresenceActionRouter) RouteAction(ctx context.Context, digestFunction digest.Function, action *remoteexecution.Action, requestMetadata *remoteexecution.RequestMetadata) (*remoteexecution.Action, platform.Key, []invocation.Key, initialsizeclass.Selector, error) {
	for _, property := range action.GetPlatform().GetProperties() {
		if _, ok := ar.propertyNames[property.Name]; ok {
			return ar.presentActionRouter.RouteAction(ctx, digestFunction, action, requestMetadata)
		}
	}
	return ar.absentActionRouter.RouteAction(ctx, digestFunction, action, requestMetadata)
}
