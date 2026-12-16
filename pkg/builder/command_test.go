package builder_test

import (
	"strings"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestConvertCommandToShellScript(t *testing.T) {
	t.Run("Valid", func(t *testing.T) {
		var b strings.Builder
		require.NoError(t, builder.ConvertCommandToShellScript(&remoteexecution.Command{
			Arguments: []string{"cc", "-o", "../obj/hello world.o", "hello world.c"},
			EnvironmentVariables: []*remoteexecution.Command_EnvironmentVariable{
				{Name: "LD_LIBRARY_PATH", Value: "/lib"},
				{Name: "PATH", Value: "/bin:/sbin:/usr/bin:/usr/sbin"},
				{Name: "FUNKY_CHARACTERS", Value: "~Hello$world*"},
			},
			OutputPaths:      []string{"../obj/hello world.o", "../obj/notcreated", "other/dir/bar"},
			WorkingDirectory: "src",
		}, &b))
		require.Equal(t, `#!/bin/sh
set -e
mkdir -p obj
mkdir -p src/other/dir
cd src
export LD_LIBRARY_PATH=/lib
export PATH=/bin:/sbin:/usr/bin:/usr/sbin
export FUNKY_CHARACTERS=\~Hello\$world\*
exec cc -o '../obj/hello world.o' 'hello world.c'
`, b.String())
	})

	// Environment variable names are emitted verbatim into "export"
	// statements, so any name that is not a valid POSIX identifier must
	// be rejected to prevent shell injection from untrusted CAS data.
	t.Run("InvalidEnvironmentVariableName", func(t *testing.T) {
		for _, test := range []struct {
			name        string
			envVarName  string
			expectedErr error
		}{
			{
				name:        "Empty",
				envVarName:  "",
				expectedErr: status.Error(codes.InvalidArgument, `Environment variable "" has an invalid name`),
			},
			{
				name:        "ShellInjection",
				envVarName:  "EVIL=1; touch /tmp/pwned; #",
				expectedErr: status.Error(codes.InvalidArgument, `Environment variable "EVIL=1; touch /tmp/pwned; #" has an invalid name`),
			},
			{
				name:        "Space",
				envVarName:  "WITH SPACE",
				expectedErr: status.Error(codes.InvalidArgument, `Environment variable "WITH SPACE" has an invalid name`),
			},
			{
				name:        "LeadingDigit",
				envVarName:  "9VAR",
				expectedErr: status.Error(codes.InvalidArgument, `Environment variable "9VAR" has an invalid name`),
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				var b strings.Builder
				err := builder.ConvertCommandToShellScript(&remoteexecution.Command{
					Arguments: []string{"echo", "hello"},
					EnvironmentVariables: []*remoteexecution.Command_EnvironmentVariable{
						{Name: test.envVarName, Value: "v"},
					},
				}, &b)
				testutil.RequireEqualStatus(t, test.expectedErr, err)
				require.Empty(t, b.String())
			})
		}
	})

	// An invalid name anywhere in the list must be rejected before any
	// script content is emitted, leaving the writer untouched.
	t.Run("InvalidEnvironmentVariableNameAmongValid", func(t *testing.T) {
		var b strings.Builder
		err := builder.ConvertCommandToShellScript(&remoteexecution.Command{
			Arguments: []string{"echo", "hello"},
			EnvironmentVariables: []*remoteexecution.Command_EnvironmentVariable{
				{Name: "PATH", Value: "/bin"},
				{Name: "EVIL=1; touch /tmp/pwned; #", Value: "v"},
				{Name: "CC", Value: "gcc"},
			},
		}, &b)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, `Environment variable "EVIL=1; touch /tmp/pwned; #" has an invalid name`), err)
		require.Empty(t, b.String())
	})

	// Edge-case names that are valid POSIX identifiers must remain
	// accepted, guarding against over-strict validation.
	t.Run("ValidEnvironmentVariableNameEdgeCases", func(t *testing.T) {
		for _, name := range []string{"_", "Z9"} {
			t.Run(name, func(t *testing.T) {
				var b strings.Builder
				require.NoError(t, builder.ConvertCommandToShellScript(&remoteexecution.Command{
					Arguments: []string{"true"},
					EnvironmentVariables: []*remoteexecution.Command_EnvironmentVariable{
						{Name: name, Value: "v"},
					},
				}, &b))
				require.Contains(t, b.String(), "export "+name+"=v\n")
			})
		}
	})
}
