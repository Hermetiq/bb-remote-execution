package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	worker_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/worker"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// allocatedMemory is global to prevent it from being garbage collected.
var allocatedMemory []byte

// Fake worker binary to process test requests.
func main() {
	mode := flag.String("mode", "echo", "Fake worker behavior")
	persistent := flag.Bool("persistent_worker", false, "Use the persistent worker protocol")
	wrap := flag.Bool("wrap", false, "Run the worker as a child process, like launcher scripts do")
	escape := flag.Bool("escape", false, "Run the child process in a new session, simulating a daemonized process")
	flag.Parse()
	if *wrap {
		command := exec.Command(os.Args[0], "--mode="+*mode, fmt.Sprintf("--persistent_worker=%t", *persistent))
		command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
		if *escape {
			escapeProcessGroup(command)
		}
		if err := command.Start(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "child %d\n", command.Process.Pid)
		if *mode == "wrapper-exit" {
			os.Exit(1)
		}
		if err := command.Wait(); err != nil {
			os.Exit(1)
		}
		return
	}
	if (*mode == "proto" || *mode == "json" || *mode == "buck2") && !*persistent {
		fmt.Fprintln(os.Stderr, "Expected --persistent_worker")
		os.Exit(1)
	}
	if err := run(*mode); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(mode string) error {
	workerID := uuid.NewString()
	var version, scratch string
	switch mode {
	case "buck2":
		scratch = os.Getenv("BUCK_SCRATCH_PATH")
		if scratch == "" || filepath.IsAbs(scratch) {
			return fmt.Errorf("expected relative BUCK_SCRATCH_PATH, got %q", scratch)
		}
		if _, err := os.Stat(scratch); err != nil {
			return err
		}
		// Like a plugin, the tool version is loaded only at startup.
		contents, err := os.ReadFile("current")
		if err != nil {
			return err
		}
		version = string(contents) + ":"
	case "stuck", "wrapper-exit":
		// Ignore that standard input gets closed, like a compiler that
		// is still working on a request.
		time.Sleep(time.Hour)
		return nil
	case "allocate", "echo", "burn-cpu", "json", "proto", "slow", "stderr", "wait", "exit", "exit-259", "truncated", "invalid-length", "oversized", "close-stdin":
	case "exit-idle":
		return nil
	case "exit-startup":
		fmt.Fprintln(os.Stderr, "discarded prefix"+strings.Repeat("x", 8192)+mode)
		os.Exit(23)
	default:
		return fmt.Errorf("unknown fake worker mode %q", mode)
	}
	if mode == "close-stdin" {
		// Close the read end of the protocol pipe before reading any
		// request, signal that this has happened through stderr, then
		// idle forever. The runner's next write to the worker fails with
		// zero bytes (EPIPE on a pipe whose read end is closed), which
		// deterministically exercises the "worker exited before the
		// request was sent" code path that the NOT_FOUND-recovery
		// contract relies on.
		if err := os.Stdin.Close(); err != nil {
			return err
		}
		fmt.Fprintln(os.Stderr, "stdin closed")
		time.Sleep(time.Hour)
		return nil
	}
	stdin := bufio.NewReader(os.Stdin)
	if mode == "json" {
		return runJSON(workerID, stdin)
	}
	for requestIndex := 1; ; requestIndex++ {
		size, err := binary.ReadUvarint(stdin)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		request := make([]byte, int(size))
		if _, err := io.ReadFull(stdin, request); err != nil {
			return err
		}
		response := append(fmt.Appendf(nil, "%s:%d:", workerID, requestIndex), request...)
		switch mode {
		case "allocate":
			// The request contains the number of mebibytes of memory
			// that should be in use after completing the request.
			mebibytes, err := strconv.Atoi(string(request))
			if err != nil {
				return err
			}
			allocatedMemory = nil
			debug.FreeOSMemory()
			allocatedMemory = bytes.Repeat([]byte{1}, mebibytes<<20)
		case "burn-cpu":
			// The request contains the number of milliseconds of CPU
			// time to consume.
			milliseconds, err := strconv.Atoi(string(request))
			if err != nil {
				return err
			}
			// Don't measure elapsed time, as the process may have to
			// share the CPU with others.
			for start := getCPUTime(); getCPUTime()-start < time.Duration(milliseconds)*time.Millisecond; {
			}
		case "proto", "buck2":
			if scratch != "" {
				entries, err := os.ReadDir(scratch)
				if err != nil {
					return err
				}
				if len(entries) != 0 {
					return fmt.Errorf("scratch directory still contains %q", entries[0].Name())
				}
				if err := os.WriteFile(filepath.Join(scratch, "sentinel"), nil, 0o600); err != nil {
					return err
				}
			}
			workRequest := &worker_pb.WorkRequest{}
			if err := proto.Unmarshal(request, workRequest); err != nil {
				return err
			}
			exitCode, output := handleWorkRequest(workerID, version, workRequest.Arguments)
			response, err = proto.Marshal(&worker_pb.WorkResponse{
				RequestId: workRequest.RequestId, ExitCode: int32(exitCode), Output: output,
			})
			if err != nil {
				return err
			}
		case "slow":
			fmt.Fprintln(os.Stderr, "Request received")
			time.Sleep(2 * time.Second)
		case "stderr":
			fmt.Fprintf(os.Stderr, "Output of request %d \xff\n", requestIndex)
			if string(request) == "exit" {
				os.Exit(1)
			}
		case "wait":
			fmt.Fprintln(os.Stderr, "Request received")
			time.Sleep(time.Hour)
			return nil
		case "exit", "exit-259":
			fmt.Fprintln(os.Stderr, "discarded prefix"+strings.Repeat("x", 8192)+mode)
			if mode == "exit-259" {
				os.Exit(259)
			}
			os.Exit(23)
		case "truncated":
			_, err := os.Stdout.Write([]byte{3, 0xff})
			return err
		case "invalid-length":
			if _, err := os.Stdout.Write(bytes.Repeat([]byte{0x80}, binary.MaxVarintLen64)); err != nil {
				return err
			}
			time.Sleep(time.Hour)
			return nil
		case "oversized":
			if _, err := os.Stdout.Write(binary.AppendUvarint(nil, math.MaxUint64)); err != nil {
				return err
			}
			time.Sleep(time.Hour)
			return nil
		}
		if _, err := os.Stdout.Write(binary.AppendUvarint(nil, uint64(len(response)))); err != nil {
			return err
		}
		if _, err := os.Stdout.Write(response); err != nil {
			return err
		}
	}
}

// runJSON implements the JSON worker protocol without using any Protobuf
// libraries, as is the case for workers that are written in JavaScript.
func runJSON(workerID string, stdin *bufio.Reader) error {
	for {
		// Every request must be on a line of its own.
		line, err := stdin.ReadBytes('\n')
		if err == io.EOF && len(line) == 0 {
			return nil
		}
		if err != nil {
			return err
		}
		var request struct {
			Arguments []string `json:"arguments"`
			Inputs    []struct {
				Path   string `json:"path"`
				Digest []byte `json:"digest"`
			} `json:"inputs"`
		}
		if err := json.Unmarshal(line, &request); err != nil {
			return err
		}
		for _, input := range request.Inputs {
			if hash, err := hex.DecodeString(string(input.Digest)); err != nil || input.Path == "" || len(hash) == 0 {
				return fmt.Errorf("invalid input %#v", input)
			}
		}
		exitCode, output := handleWorkRequest(workerID, "", request.Arguments)
		response, err := json.Marshal(map[string]any{"exitCode": exitCode, "output": output, "unknownField": true})
		if err != nil {
			return err
		}
		if _, err := os.Stdout.Write(append(response, '\n')); err != nil {
			return err
		}
	}
}

func handleWorkRequest(workerID, version string, arguments []string) (int, string) {
	if err := compile(version, arguments); err != nil {
		return 1, workerID + "\n" + err.Error()
	}
	return 0, workerID
}

func compile(version string, arguments []string) error {
	if len(arguments) != 2 {
		return fmt.Errorf("expected input and output paths")
	}
	contents, err := os.ReadFile(arguments[0])
	if err != nil {
		return err
	}
	return os.WriteFile(arguments[1], []byte(version+strings.ToUpper(string(contents))), 0o666)
}
