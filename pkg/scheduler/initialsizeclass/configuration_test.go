package initialsizeclass_test

import (
	"math"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/scheduler"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.uber.org/mock/gomock"
)

func newPageRankConfiguration(maximumConvergenceError float64) *scheduler.InitialSizeClassPageRankStrategyCalculatorConfiguration {
	return &scheduler.InitialSizeClassPageRankStrategyCalculatorConfiguration{
		AcceptableExecutionTimeIncreaseExponent:    0.7,
		SmallerSizeClassExecutionTimeoutMultiplier: 1.5,
		MinimumExecutionTimeout:                    durationpb.New(10 * time.Second),
		MaximumConvergenceError:                    maximumConvergenceError,
	}
}

func newFeedbackDrivenConfiguration(pageRank *scheduler.InitialSizeClassPageRankStrategyCalculatorConfiguration) *scheduler.InitialSizeClassAnalyzerConfiguration {
	return &scheduler.InitialSizeClassAnalyzerConfiguration{
		DefaultExecutionTimeout: durationpb.New(15 * time.Minute),
		MaximumExecutionTimeout: durationpb.New(time.Hour),
		FeedbackDriven: &scheduler.InitialSizeClassFeedbackDrivenAnalyzerConfiguration{
			FailureCacheDuration: durationpb.New(24 * time.Hour),
			HistorySize:          32,
			PageRank:             pageRank,
		},
	}
}

func TestNewAnalyzerFromConfigurationPageRankMaximumConvergenceError(t *testing.T) {
	invalidCases := []struct {
		name                    string
		maximumConvergenceError float64
	}{
		{name: "OmittedZero", maximumConvergenceError: 0.0},
		{name: "Negative", maximumConvergenceError: -0.002},
		{name: "NaN", maximumConvergenceError: math.NaN()},
	}
	for _, c := range invalidCases {
		t.Run(c.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			store := mock.NewMockPreviousExecutionStatsStore(ctrl)

			_, err := initialsizeclass.NewAnalyzerFromConfiguration(
				newFeedbackDrivenConfiguration(newPageRankConfiguration(c.maximumConvergenceError)),
				store,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum convergence error must be greater than zero"), err)
		})
	}

	t.Run("Valid", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		store := mock.NewMockPreviousExecutionStatsStore(ctrl)

		analyzer, err := initialsizeclass.NewAnalyzerFromConfiguration(
			newFeedbackDrivenConfiguration(newPageRankConfiguration(0.002)),
			store,
		)
		require.NoError(t, err)
		require.NotNil(t, analyzer)
	})
}

// Configurations that do not switch on the PageRank strategy calculator
// must continue to be accepted, as their behavior is unaffected by the
// new validation.
func TestNewAnalyzerFromConfigurationUnaffectedPaths(t *testing.T) {
	t.Run("FeedbackDrivenWithoutPageRank", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		store := mock.NewMockPreviousExecutionStatsStore(ctrl)

		analyzer, err := initialsizeclass.NewAnalyzerFromConfiguration(
			newFeedbackDrivenConfiguration(nil),
			store,
		)
		require.NoError(t, err)
		require.NotNil(t, analyzer)
	})

	t.Run("Fallback", func(t *testing.T) {
		configuration := &scheduler.InitialSizeClassAnalyzerConfiguration{
			DefaultExecutionTimeout: durationpb.New(15 * time.Minute),
			MaximumExecutionTimeout: durationpb.New(time.Hour),
		}
		analyzer, err := initialsizeclass.NewAnalyzerFromConfiguration(configuration, nil)
		require.NoError(t, err)
		require.NotNil(t, analyzer)
	})
}
