package scheduler_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/buildqueuestate"
	pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/routing"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	"go.uber.org/mock/gomock"
)

// TestInMemoryBuildQueuePersistentWorkers checks that a pool of workers can be
// dedicated to actions that use persistent workers, while being shared by all
// tenants. Actions should be assigned to the worker that most recently used
// the same tool for the same tenant, as that worker can reuse its process.
// Other actions should be sent to ordinary workers.
func TestInMemoryBuildQueuePersistentWorkers(t *testing.T) {
	toolInvocationID := &pb.InvocationKeyExtractorConfiguration{
		Kind: &pb.InvocationKeyExtractorConfiguration_ToolInvocationId{ToolInvocationId: &emptypb.Empty{}},
	}
	persistentWorkerKey := &pb.InvocationKeyExtractorConfiguration{
		Kind: &pb.InvocationKeyExtractorConfiguration_PlatformPropertyName{PlatformPropertyName: "persistentWorkerKey"},
	}
	simpleRouter := func(platformKeyExtractor *pb.PlatformKeyExtractorConfiguration, invocationKeyExtractors []*pb.InvocationKeyExtractorConfiguration) *pb.ActionRouterConfiguration {
		return &pb.ActionRouterConfiguration{
			Kind: &pb.ActionRouterConfiguration_Simple{
				Simple: &pb.SimpleActionRouterConfiguration{
					PlatformKeyExtractor:    platformKeyExtractor,
					InvocationKeyExtractors: invocationKeyExtractors,
					InitialSizeClassAnalyzer: &pb.InitialSizeClassAnalyzerConfiguration{
						DefaultExecutionTimeout: durationpb.New(time.Minute),
						MaximumExecutionTimeout: durationpb.New(time.Hour),
					},
				},
			},
		}
	}
	dedicatedPlatform := &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{{Name: "pool", Value: "persistent-workers"}},
	}
	for _, test := range []struct {
		name                    string
		invocationKeyExtractors []*pb.InvocationKeyExtractorConfiguration
		separateBuilds          bool
	}{
		{"WithinBuild", []*pb.InvocationKeyExtractorConfiguration{toolInvocationID, persistentWorkerKey}, false},
		{"AcrossBuilds", []*pb.InvocationKeyExtractorConfiguration{persistentWorkerKey, toolInvocationID}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl, ctx := gomock.WithContext(context.Background(), t)
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()

			actionRouter, err := routing.NewActionRouterFromConfiguration(&pb.ActionRouterConfiguration{
				Kind: &pb.ActionRouterConfiguration_PlatformPropertyPresence{
					PlatformPropertyPresence: &pb.PlatformPropertyPresenceActionRouterConfiguration{
						PlatformPropertyNames: []string{"persistentWorkerKey"},
						PresentActionRouter: simpleRouter(&pb.PlatformKeyExtractorConfiguration{
							Kind: &pb.PlatformKeyExtractorConfiguration_Static{Static: dedicatedPlatform},
						}, test.invocationKeyExtractors),
						AbsentActionRouter: simpleRouter(&pb.PlatformKeyExtractorConfiguration{
							Kind: &pb.PlatformKeyExtractorConfiguration_Action{Action: &emptypb.Empty{}},
						}, nil),
					},
				},
			}, nil, nil, nil)
			require.NoError(t, err)

			actions := map[string]*remoteexecution.Action{}
			actionReader := mock.NewMockReader[*remoteexecution.Action](ctrl)
			actionReader.EXPECT().Read(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, actionDigest digest.Digest) (*remoteexecution.Action, error) {
				return actions[actionDigest.GetHashString()], nil
			}).AnyTimes()
			buildQueue := scheduler.NewInMemoryBuildQueue(actionReader, clock.SystemClock, uuid.NewRandom, &buildQueueConfigurationForTesting, actionRouter, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer, allowAllAuthorizer)
			for _, platform := range []*remoteexecution.Platform{dedicatedPlatform, platformForTesting} {
				require.NoError(t, buildQueue.RegisterPredeclaredPlatformQueue(digest.EmptyInstanceName, platform, nil, 0, 0, []uint32{0}))
			}
			executionClient := getExecutionClient(t, buildQueue)

			// Let workers wait for actions to execute.
			type assignment struct {
				workerName string
				executing  *remoteworker.DesiredState_Executing
			}
			assignments := make(chan assignment)
			const ordinaryWorkerName = "ordinary"
			getPlatform := func(workerName string) *remoteexecution.Platform {
				if workerName == ordinaryWorkerName {
					return platformForTesting
				}
				return dedicatedPlatform
			}
			waitForAction := func(workerName string, currentState *remoteworker.CurrentState) {
				go func() {
					response, err := buildQueue.Synchronize(ctx, &remoteworker.SynchronizeRequest{
						WorkerId:     map[string]string{"name": workerName},
						Platform:     getPlatform(workerName),
						CurrentState: currentState,
					})
					if err == nil {
						assignments <- assignment{workerName: workerName, executing: response.GetDesiredState().GetExecuting()}
					}
				}()
			}
			requireIdleWorkers := func() {
				require.Eventually(t, func() bool {
					idleCount := 0
					for _, platform := range []*remoteexecution.Platform{dedicatedPlatform, platformForTesting} {
						response, err := buildQueue.ListWorkers(ctx, &buildqueuestate.ListWorkersRequest{
							Filter: &buildqueuestate.ListWorkersRequest_Filter{
								Type: &buildqueuestate.ListWorkersRequest_Filter_All{
									All: &buildqueuestate.SizeClassQueueName{
										PlatformQueueName: &buildqueuestate.PlatformQueueName{Platform: platform},
									},
								},
							},
							PageSize: 1000,
						})
						require.NoError(t, err)
						for _, worker := range response.Workers {
							// The timeout is only set if the
							// worker is not synchronizing.
							if worker.CurrentOperation == nil && worker.Timeout == nil {
								idleCount++
							}
						}
					}
					return idleCount == 4
				}, 10*time.Second, time.Millisecond)
			}

			executionsCount := 0
			execute := func(tenant, tool string) assignment {
				executionsCount++
				hash := sha256.Sum256([]byte(fmt.Sprint(executionsCount)))
				actionDigest := &remoteexecution.Digest{Hash: hex.EncodeToString(hash[:]), SizeBytes: 123}
				action := &remoteexecution.Action{
					CommandDigest: actionDigest,
					Platform:      &remoteexecution.Platform{Properties: slices.Clone(platformForTesting.Properties)},
				}
				if tool != "" {
					action.Platform.Properties = append(action.Platform.Properties, &remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: tool})
				}
				expectedPlatform := proto.Clone(action.Platform)
				actions[actionDigest.Hash] = action
				requestMetadata := &remoteexecution.RequestMetadata{ToolInvocationId: "build of " + tenant}
				if test.separateBuilds {
					requestMetadata.ToolInvocationId = fmt.Sprintf("build %d", executionsCount)
				}
				requestMetadataBytes, err := proto.Marshal(requestMetadata)
				require.NoError(t, err)
				stream, err := executionClient.Execute(
					metadata.AppendToOutgoingContext(ctx, "build.bazel.remote.execution.v2.requestmetadata-bin", string(requestMetadataBytes)),
					&remoteexecution.ExecuteRequest{
						InstanceName:   tenant,
						ActionDigest:   actionDigest,
						DigestFunction: remoteexecution.DigestFunction_SHA256,
					},
				)
				require.NoError(t, err)
				_, err = stream.Recv()
				require.NoError(t, err)
				a := <-assignments

				// The worker needs to know which tool to use.
				testutil.RequireEqualProto(t, expectedPlatform, a.executing.GetAction().GetPlatform())
				require.Equal(t, tenant, a.executing.GetInstanceNameSuffix())
				return a
			}
			complete := func(a assignment) {
				waitForAction(a.workerName, &remoteworker.CurrentState{
					WorkerState: &remoteworker.CurrentState_Executing_{
						Executing: &remoteworker.CurrentState_Executing{
							ActionDigest: a.executing.ActionDigest,
							ExecutionState: &remoteworker.CurrentState_Executing_Completed{
								Completed: &remoteexecution.ExecuteResponse{Result: &remoteexecution.ActionResult{}},
							},
						},
					},
				})
			}

			tools := []struct{ tenant, tool string }{
				{"tenant1", "javac"},
				{"tenant1", "kotlinc"},
				{"tenant2", "javac"},
			}
			for _, workerName := range []string{"dedicated0", "dedicated1", "dedicated2", ordinaryWorkerName} {
				waitForAction(workerName, &remoteworker.CurrentState{
					WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}},
				})
			}
			requireIdleWorkers()

			// Let every dedicated worker use a different tool.
			var initialAssignments []assignment
			for _, t := range tools {
				initialAssignments = append(initialAssignments, execute(t.tenant, t.tool))
			}
			for _, a := range initialAssignments {
				require.NotEqual(t, ordinaryWorkerName, a.workerName)
				complete(a)
			}
			requireIdleWorkers()

			// Subsequent actions should be assigned to the worker that
			// already used the tool for the same tenant. Actions that
			// can't use a persistent worker should not be sent there.
			for _, toolIndex := range []int{2, 2, 0, 1, 0, 2, 1, 1, 0} {
				a := execute(tools[toolIndex].tenant, tools[toolIndex].tool)
				require.Equal(t, initialAssignments[toolIndex].workerName, a.workerName)
				complete(a)
				requireIdleWorkers()

				a = execute(tools[toolIndex].tenant, "")
				require.Equal(t, ordinaryWorkerName, a.workerName)
				complete(a)
				requireIdleWorkers()
			}
		})
	}
}
