package builder

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	worker_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/worker"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// PersistentWorkerCommand contains the startup configuration,
// compatibility key, and per-request inputs for a persistent compiler.
type PersistentWorkerCommand struct {
	Arguments            []string
	EnvironmentVariables map[string]string
	WorkingDirectory     string
	Protocol             runner_pb.CreateSessionRequest_Protocol
	CompatibilityKey     [sha256.Size]byte
	requestArguments     []string
	inputs               []*worker_pb.Input
	inputPaths           map[string]struct{}
	toolInputPaths       []string
	createScratch        bool
}

// NewPersistentWorkerCommand prepares an REv2 command for singleplex execution.
//
// The caller must resolve the platform. Worker protocols that are not
// supported cause an error to be returned.
// Inputs must contain the complete file manifest, keyed by canonical
// input-root-relative paths. This entry point is for file-only inputs.
// A nil platform returns (nil, nil).
func NewPersistentWorkerCommand(platform *remoteexecution.Platform, command *remoteexecution.Command, digestFunction digest.Function, inputs map[string]*remoteexecution.FileNode, environmentVariables map[string]string) (*PersistentWorkerCommand, error) {
	return newPersistentWorkerCommand(platform, command, digestFunction, persistentWorkerInputs{files: inputs}, environmentVariables)
}

func newPersistentWorkerCommand(platform *remoteexecution.Platform, command *remoteexecution.Command, digestFunction digest.Function, inputs persistentWorkerInputs, environmentVariables map[string]string) (*PersistentWorkerCommand, error) {
	if platform == nil {
		return nil, nil
	}
	protocol, ok := getPersistentWorkerProtocol(platform)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "Unsupported persistent worker protocol")
	}
	if len(command.GetArguments()) == 0 || command.Arguments[0] == "" {
		return nil, status.Error(codes.InvalidArgument, "Missing persistent worker executable")
	}
	workingDirectory := path.Clean(command.WorkingDirectory)
	if path.IsAbs(workingDirectory) || workingDirectory == ".." || strings.HasPrefix(workingDirectory, "../") {
		return nil, status.Error(codes.InvalidArgument, "Working directory is outside the input root")
	}
	if workingDirectory == "." {
		workingDirectory = ""
	}
	prepared := &PersistentWorkerCommand{
		Arguments:            []string{command.Arguments[0]},
		EnvironmentVariables: map[string]string{},
		WorkingDirectory:     workingDirectory,
		Protocol:             protocol,
		inputPaths:           map[string]struct{}{},
	}
	for _, argument := range command.Arguments[1:] {
		if isPersistentWorkerFlagFile(argument) {
			prepared.requestArguments = append(prepared.requestArguments, argument)
		} else {
			prepared.Arguments = append(prepared.Arguments, argument)
		}
	}
	if len(prepared.requestArguments) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Missing persistent worker flag file")
	}
	prepared.Arguments = append(prepared.Arguments, "--persistent_worker")
	for _, variable := range command.EnvironmentVariables {
		if _, ok := prepared.EnvironmentVariables[variable.GetName()]; ok {
			return nil, status.Errorf(codes.InvalidArgument, "Duplicate environment variable %q", variable.GetName())
		}
		prepared.EnvironmentVariables[variable.GetName()] = variable.GetValue()
	}
	maps.Copy(prepared.EnvironmentVariables, environmentVariables)

	toolDirectory := &remoteexecution.Directory{}
	for _, inputPath := range slices.Sorted(maps.Keys(inputs.files)) {
		if !validPersistentWorkerInputPath(inputPath) {
			return nil, status.Errorf(codes.InvalidArgument, "Invalid input path %q", inputPath)
		}
		file := inputs.files[inputPath]
		if _, err := digestFunction.NewDigestFromProto(file.GetDigest()); err != nil {
			return nil, util.StatusWrapf(err, "Invalid digest for input %q", inputPath)
		}
		prepared.inputs = append(prepared.inputs, &worker_pb.Input{
			Path: relativizePersistentWorkerInputPath(workingDirectory, inputPath),
			// Bazel provides workers with the hexadecimal
			// representation of the hash, not the hash itself.
			Digest: []byte(file.Digest.Hash),
		})
		prepared.inputPaths[inputPath] = struct{}{}
		for _, property := range file.GetNodeProperties().GetProperties() {
			if property.GetName() == "bazel_tool_input" {
				prepared.toolInputPaths = append(prepared.toolInputPaths, inputPath)
				toolDirectory.Files = append(toolDirectory.Files, &remoteexecution.FileNode{
					Name:         inputPath,
					Digest:       proto.Clone(file.Digest).(*remoteexecution.Digest),
					IsExecutable: file.IsExecutable,
				})
				break
			}
		}
	}
	if len(prepared.toolInputPaths) == 0 {
		// Buck2 hashes regular tool files, but skips symlinks. A link
		// can select a different compiler or plugin at startup even
		// when all regular files are identical.
		for _, name := range slices.Sorted(maps.Keys(inputs.symlinks)) {
			toolDirectory.Symlinks = append(toolDirectory.Symlinks, &remoteexecution.SymlinkNode{
				Name: name, Target: inputs.symlinks[name],
			})
		}

		// A process has a fixed environment. Give it a stable directory
		// in the input root, recreated for every request. If the name is
		// already in use, retain the action's own path in the key.
		workingRoot, _, _ := strings.Cut(workingDirectory, "/")
		if _, ok := prepared.EnvironmentVariables["BUCK_SCRATCH_PATH"]; ok && !inputs.scratchPathOccupied && workingRoot != persistentWorkerScratchDirectoryComponent.String() {
			scratchPath := persistentWorkerScratchDirectoryComponent.String()
			if workingDirectory != "" {
				scratchPath = strings.Repeat("../", strings.Count(workingDirectory, "/")+1) + scratchPath
			}
			prepared.EnvironmentVariables["BUCK_SCRATCH_PATH"] = scratchPath
			prepared.createScratch = true
		}
	}
	compatibilityKey, err := computePersistentWorkerCompatibilityKey(prepared, platform, digestFunction, toolDirectory)
	if err != nil {
		return nil, err
	}
	prepared.CompatibilityKey = compatibilityKey
	return prepared, nil
}

// getPersistentWorkerProtocol returns the protocol that is used by the
// worker. The second return value is false if it is not supported.
func getPersistentWorkerProtocol(platform *remoteexecution.Platform) (runner_pb.CreateSessionRequest_Protocol, bool) {
	for _, property := range platform.GetProperties() {
		if property.GetName() == "persistentWorkerProtocol" {
			switch property.GetValue() {
			case "", "proto":
				return runner_pb.CreateSessionRequest_PROTO, true
			case "json":
				return runner_pb.CreateSessionRequest_JSON, true
			default:
				return 0, false
			}
		}
	}
	return runner_pb.CreateSessionRequest_PROTO, true
}

// computePersistentWorkerCompatibilityKey computes a key that is identical
// for actions that can be executed by the same process. The protocol is
// covered by the platform.
func computePersistentWorkerCompatibilityKey(prepared *PersistentWorkerCommand, platform *remoteexecution.Platform, digestFunction digest.Function, toolDirectory *remoteexecution.Directory) ([sha256.Size]byte, error) {
	canonicalCommand := &remoteexecution.Command{
		Arguments:        prepared.Arguments,
		WorkingDirectory: prepared.WorkingDirectory,
		Platform:         proto.Clone(platform).(*remoteexecution.Platform),
	}
	slices.SortFunc(canonicalCommand.Platform.Properties, func(first, second *remoteexecution.Platform_Property) int {
		if compared := strings.Compare(first.GetName(), second.GetName()); compared != 0 {
			return compared
		}
		return strings.Compare(first.GetValue(), second.GetValue())
	})
	for _, name := range slices.Sorted(maps.Keys(prepared.EnvironmentVariables)) {
		canonicalCommand.EnvironmentVariables = append(canonicalCommand.EnvironmentVariables, &remoteexecution.Command_EnvironmentVariable{
			Name: name, Value: prepared.EnvironmentVariables[name],
		})
	}
	marshal := proto.MarshalOptions{Deterministic: true}
	commandBytes, err := marshal.Marshal(canonicalCommand)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	toolBytes, err := marshal.Marshal(toolDirectory)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	var keyBytes []byte
	for _, field := range [][]byte{
		[]byte(digestFunction.GetInstanceName().String()),
		[]byte(strconv.FormatInt(int64(digestFunction.GetEnumValue()), 10)),
		commandBytes,
		toolBytes,
	} {
		keyBytes = binary.AppendUvarint(keyBytes, uint64(len(field)))
		keyBytes = append(keyBytes, field...)
	}
	return sha256.Sum256(keyBytes), nil
}

// isPersistentWorkerFlagFile returns whether an argument is part of the
// request, as opposed to being an argument with which the worker is started.
// It is equivalent to FLAG_FILE_PATTERN in Bazel's WorkerParser. This means
// that it also returns true for arguments starting with "@" that are not
// expanded, such as labels. These tend to differ between actions, which
// would prevent workers from being reused if they were startup arguments.
func isPersistentWorkerFlagFile(argument string) bool {
	for _, prefix := range []string{"@", "--flagfile=", "-flagfile="} {
		if len(argument) > len(prefix) && strings.HasPrefix(argument, prefix) {
			return true
		}
	}
	return false
}

func validPersistentWorkerInputPath(inputPath string) bool {
	return inputPath != "" && inputPath != "." && inputPath != ".." &&
		!path.IsAbs(inputPath) && !strings.HasPrefix(inputPath, "../") &&
		path.Clean(inputPath) == inputPath && !strings.ContainsRune(inputPath, '\x00')
}

// relativizePersistentWorkerInputPath computes the path of an input
// relative to the worker's working directory. The Bazel worker protocol
// defines Input.path as relative to the directory the worker process is
// launched in, which is <input_root>/<working_directory>. Input paths
// from the REv2 manifest are input-root-relative, so they must be
// rebased before being placed in WorkRequest.Inputs. Inputs outside the
// working directory are expressed using "../" prefixes, which the
// protocol permits.
func relativizePersistentWorkerInputPath(workingDirectory, inputPath string) string {
	if workingDirectory == "" {
		return inputPath
	}
	wdParts := strings.Split(workingDirectory, "/")
	inputParts := strings.Split(inputPath, "/")
	common := 0
	for common < len(wdParts) && common < len(inputParts) && wdParts[common] == inputParts[common] {
		common++
	}
	var parts []string
	for range len(wdParts) - common {
		parts = append(parts, "..")
	}
	parts = append(parts, inputParts[common:]...)
	return strings.Join(parts, "/")
}

// NewExecuteInPersistentWorkerRequest expands flag files and serializes
// WorkRequest.
// This method constructs the request without sending an RPC.
func (prepared *PersistentWorkerCommand) NewExecuteInPersistentWorkerRequest(ctx context.Context, sessionID string, readFile func(context.Context, string) ([]byte, error)) (*runner_pb.ExecuteInPersistentWorkerRequest, error) {
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "Missing session ID")
	}
	request := &worker_pb.WorkRequest{Inputs: prepared.inputs}
	activeFiles := map[string]bool{}
	var expand func(string) error
	expand = func(argument string) error {
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		if len(argument) <= 1 || !strings.HasPrefix(argument, "@") ||
			strings.HasPrefix(argument, "@@") || strings.Contains(argument, "//") {
			request.Arguments = append(request.Arguments, argument)
			return nil
		}
		if path.IsAbs(argument[1:]) {
			return status.Error(codes.InvalidArgument, "Flag file is outside the input root")
		}
		filePath := path.Join(prepared.WorkingDirectory, argument[1:])
		if _, ok := prepared.inputPaths[filePath]; !ok {
			return status.Errorf(codes.InvalidArgument, "Flag file %q is not a declared input", filePath)
		}
		if activeFiles[filePath] {
			return status.Errorf(codes.InvalidArgument, "Cyclic flag file reference to %q", filePath)
		}
		activeFiles[filePath] = true
		defer delete(activeFiles, filePath)
		contents, err := readFile(ctx, filePath)
		if err != nil {
			return util.StatusWrapf(err, "Failed to read flag file %q", filePath)
		}
		lines := strings.ReplaceAll(strings.ReplaceAll(string(contents), "\r\n", "\n"), "\r", "\n")
		if lines == "" {
			return nil
		}
		for _, line := range strings.Split(strings.TrimSuffix(lines, "\n"), "\n") {
			if err := expand(line); err != nil {
				return err
			}
		}
		return nil
	}
	for _, argument := range prepared.requestArguments {
		if err := expand(argument); err != nil {
			return nil, err
		}
	}
	var serialized []byte
	var err error
	if prepared.Protocol == runner_pb.CreateSessionRequest_JSON {
		// Like Bazel, omit fields that are set to their default value.
		serialized, err = protojson.Marshal(request)
	} else {
		serialized, err = proto.Marshal(request)
	}
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to serialize persistent work request")
	}
	return &runner_pb.ExecuteInPersistentWorkerRequest{SessionId: sessionID, SerializedWorkRequest: serialized}, nil
}

// DecodePersistentWorkerResponse decodes and validates a response to a work request.
// A nonzero compiler exit code is a valid response, not an error.
// The caller must retire the session if decoding or protocol validation fails.
func DecodePersistentWorkerResponse(response *runner_pb.ExecuteInPersistentWorkerResponse, protocol runner_pb.CreateSessionRequest_Protocol) (*worker_pb.WorkResponse, error) {
	if response == nil {
		return nil, status.Error(codes.DataLoss, "Missing persistent work response")
	}
	workResponse := &worker_pb.WorkResponse{}
	var err error
	if protocol == runner_pb.CreateSessionRequest_JSON {
		// Unknown fields must be ignored. See
		// https://bazel.build/remote/creating#work-responses
		err = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(response.SerializedWorkResponse, workResponse)
	} else {
		err = proto.Unmarshal(response.SerializedWorkResponse, workResponse)
	}
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.DataLoss, "Invalid persistent work response")
	}
	if workResponse.RequestId != 0 || workResponse.WasCancelled {
		return nil, status.Error(codes.DataLoss, "Unexpected persistent work response for a singleplex request")
	}
	return workResponse, nil
}
