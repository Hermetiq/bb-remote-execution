package scheduler_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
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
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	"go.uber.org/mock/gomock"
)

// TestInMemoryBuildQueuePersistentWorkers checks that the configuration
// that is recommended for persistent workers causes actions to be assigned
// to workers that don't announce "persistentWorkerKey", and that a worker is
// selected that most recently used the same tool.
func TestInMemoryBuildQueuePersistentWorkers(t *testing.T) {
	toolInvocationID := &pb.InvocationKeyExtractorConfiguration{
		Kind: &pb.InvocationKeyExtractorConfiguration_ToolInvocationId{ToolInvocationId: &emptypb.Empty{}},
	}
	persistentWorkerKey := &pb.InvocationKeyExtractorConfiguration{
		Kind: &pb.InvocationKeyExtractorConfiguration_PlatformPropertyName{PlatformPropertyName: "persistentWorkerKey"},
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
				Kind: &pb.ActionRouterConfiguration_Simple{
					Simple: &pb.SimpleActionRouterConfiguration{
						PlatformKeyExtractor: &pb.PlatformKeyExtractorConfiguration{
							Kind: &pb.PlatformKeyExtractorConfiguration_Stripping{
								Stripping: &pb.StrippingPlatformKeyExtractorConfiguration{
									PropertyNames: []string{"persistentWorkerKey", "persistentWorkerProtocol"},
									Base: &pb.PlatformKeyExtractorConfiguration{
										Kind: &pb.PlatformKeyExtractorConfiguration_Action{Action: &emptypb.Empty{}},
									},
								},
							},
						},
						InvocationKeyExtractors: test.invocationKeyExtractors,
						InitialSizeClassAnalyzer: &pb.InitialSizeClassAnalyzerConfiguration{
							DefaultExecutionTimeout: durationpb.New(time.Minute),
							MaximumExecutionTimeout: durationpb.New(time.Hour),
						},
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
			require.NoError(t, buildQueue.RegisterPredeclaredPlatformQueue(digest.EmptyInstanceName, platformForTesting, nil, 0, 0, []uint32{0}))
			executionClient := getExecutionClient(t, buildQueue)

			// Let workers wait for actions to execute.
			type assignment struct {
				workerName string
				executing  *remoteworker.DesiredState_Executing
			}
			assignments := make(chan assignment)
			waitForAction := func(workerName string, currentState *remoteworker.CurrentState) {
				go func() {
					response, err := buildQueue.Synchronize(ctx, &remoteworker.SynchronizeRequest{
						WorkerId:     map[string]string{"name": workerName},
						Platform:     platformForTesting,
						CurrentState: currentState,
					})
					if err == nil {
						assignments <- assignment{workerName: workerName, executing: response.GetDesiredState().GetExecuting()}
					}
				}()
			}
			requireIdleWorkers := func(count int) {
				require.Eventually(t, func() bool {
					response, err := buildQueue.ListWorkers(ctx, &buildqueuestate.ListWorkersRequest{
						Filter: &buildqueuestate.ListWorkersRequest_Filter{
							Type: &buildqueuestate.ListWorkersRequest_Filter_All{
								All: &buildqueuestate.SizeClassQueueName{
									PlatformQueueName: &buildqueuestate.PlatformQueueName{Platform: platformForTesting},
								},
							},
						},
						PageSize: 1000,
					})
					require.NoError(t, err)
					idleCount := 0
					for _, worker := range response.Workers {
						// The timeout is only set if the
						// worker is not synchronizing.
						if worker.CurrentOperation == nil && worker.Timeout == nil {
							idleCount++
						}
					}
					return idleCount == count
				}, 10*time.Second, time.Millisecond)
			}

			executionsCount := 0
			execute := func(tool string) assignment {
				executionsCount++
				hash := sha256.Sum256([]byte(fmt.Sprint(executionsCount)))
				actionDigest := &remoteexecution.Digest{Hash: hex.EncodeToString(hash[:]), SizeBytes: 123}
				action := &remoteexecution.Action{
					CommandDigest: actionDigest,
					Platform: &remoteexecution.Platform{
						Properties: append(
							append([]*remoteexecution.Platform_Property(nil), platformForTesting.Properties...),
							&remoteexecution.Platform_Property{Name: "persistentWorkerKey", Value: tool},
						),
					},
				}
				actions[actionDigest.Hash] = action
				requestMetadata := &remoteexecution.RequestMetadata{ToolInvocationId: "build"}
				if test.separateBuilds {
					requestMetadata.ToolInvocationId = fmt.Sprintf("build %d", executionsCount)
				}
				requestMetadataBytes, err := proto.Marshal(requestMetadata)
				require.NoError(t, err)
				stream, err := executionClient.Execute(
					metadata.AppendToOutgoingContext(ctx, "build.bazel.remote.execution.v2.requestmetadata-bin", string(requestMetadataBytes)),
					&remoteexecution.ExecuteRequest{ActionDigest: actionDigest, DigestFunction: remoteexecution.DigestFunction_SHA256},
				)
				require.NoError(t, err)
				_, err = stream.Recv()
				require.NoError(t, err)
				a := <-assignments

				// The worker needs to know which tool to use.
				require.Equal(t, tool, a.executing.GetAction().GetPlatform().GetProperties()[2].GetValue())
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

			// Let every worker use a different tool.
			tools := []string{"javac", "kotlinc", "jdeps"}
			for i := range tools {
				waitForAction(fmt.Sprintf("worker%d", i), &remoteworker.CurrentState{
					WorkerState: &remoteworker.CurrentState_Idle{Idle: &emptypb.Empty{}},
				})
			}
			requireIdleWorkers(3)
			workerNames := map[string]string{}
			var initialAssignments []assignment
			for _, tool := range tools {
				a := execute(tool)
				workerNames[tool] = a.workerName
				initialAssignments = append(initialAssignments, a)
			}
			for _, a := range initialAssignments {
				complete(a)
			}
			requireIdleWorkers(3)

			// Subsequent actions should be assigned to the worker that
			// already used the tool.
			for _, toolIndex := range []int{2, 2, 0, 1, 0, 2, 1, 1, 0} {
				a := execute(tools[toolIndex])
				require.Equal(t, workerNames[tools[toolIndex]], a.workerName)
				complete(a)
				requireIdleWorkers(3)
			}
		})
	}
}
