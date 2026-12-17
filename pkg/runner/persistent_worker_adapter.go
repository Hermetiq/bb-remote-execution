package runner

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

// PersistentWorkerAdapter exchanges opaque payloads with a persistent
// worker. Implementations differ in how payloads are delimited.
type PersistentWorkerAdapter interface {
	// WriteRequest writes a request payload. The returned count is the
	// total number of bytes written, which is non-zero once any byte of
	// the request has been handed to the worker. Callers use it to tell
	// apart exchanges that provably reached the worker (non-zero) from
	// ones that did not (zero), so they can decide whether resending is
	// safe.
	WriteRequest(request []byte) (int, error)
	// ReadResponse reads a response and returns its payload. Malformed,
	// oversized and incomplete responses result in an error.
	ReadResponse() ([]byte, error)
}

type protoPersistentWorkerAdapter struct {
	stdin                    io.Writer
	stdout                   *bufio.Reader
	maximumResponseSizeBytes uint64
}

// NewProtoPersistentWorkerAdapter creates an adapter for exchanging opaque
// protobuf payloads over a worker's stdin and stdout. Payloads are preceded
// by their varint-encoded length. Responses larger than the configured limit
// are rejected before allocating a buffer. The adapter must be retained
// across exchanges to preserve buffered data.
func NewProtoPersistentWorkerAdapter(stdin io.Writer, stdout io.Reader, maximumResponseSizeBytes uint64) PersistentWorkerAdapter {
	return &protoPersistentWorkerAdapter{
		stdin:                    stdin,
		stdout:                   bufio.NewReader(stdout),
		maximumResponseSizeBytes: maximumResponseSizeBytes,
	}
}

func (protocol *protoPersistentWorkerAdapter) WriteRequest(request []byte) (int, error) {
	var header [binary.MaxVarintLen64]byte
	headerSize := binary.PutUvarint(header[:], uint64(len(request)))
	written, err := protocol.stdin.Write(header[:headerSize])
	totalWritten := written
	if err != nil {
		return totalWritten, err
	}
	if written != headerSize {
		return totalWritten, io.ErrShortWrite
	}
	if len(request) == 0 {
		return totalWritten, nil
	}
	written, err = protocol.stdin.Write(request)
	totalWritten += written
	if err == nil && written != len(request) {
		return totalWritten, io.ErrShortWrite
	}
	return totalWritten, err
}

func (protocol *protoPersistentWorkerAdapter) ReadResponse() ([]byte, error) {
	size, err := binary.ReadUvarint(protocol.stdout)
	if err != nil {
		return nil, err
	}
	if size > protocol.maximumResponseSizeBytes {
		return nil, fmt.Errorf("persistent worker response size %d exceeds maximum %d bytes", size, protocol.maximumResponseSizeBytes)
	}
	if size > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("persistent worker response size %d exceeds maximum buffer size", size)
	}
	response := make([]byte, int(size))
	if _, err := io.ReadFull(protocol.stdout, response); err != nil {
		return nil, err
	}
	return response, nil
}

// budgetedReader is a decorator for io.Reader that fails once a given number
// of bytes have been read since the budget was last set.
type budgetedReader struct {
	base   io.Reader
	budget int64
	err    error
}

func (r *budgetedReader) Read(p []byte) (int, error) {
	if r.budget <= 0 {
		return 0, r.err
	}
	n, err := r.base.Read(p[:min(int64(len(p)), r.budget)])
	r.budget -= int64(n)
	return n, err
}

type jsonPersistentWorkerAdapter struct {
	stdin                    io.Writer
	stdout                   budgetedReader
	decoder                  *json.Decoder
	maximumResponseSizeBytes uint64
}

// NewJSONPersistentWorkerAdapter creates an adapter for exchanging opaque
// JSON payloads over a worker's stdin and stdout. Requests are terminated by
// a newline. They must therefore not contain any themselves. Responses may
// be separated by any amount of whitespace, including none at all. The
// adapter must be retained across exchanges to preserve buffered data.
func NewJSONPersistentWorkerAdapter(stdin io.Writer, stdout io.Reader, maximumResponseSizeBytes uint64) PersistentWorkerAdapter {
	protocol := &jsonPersistentWorkerAdapter{
		stdin: stdin,
		stdout: budgetedReader{
			base: stdout,
			err:  fmt.Errorf("persistent worker response size exceeds maximum %d bytes", maximumResponseSizeBytes),
		},
		maximumResponseSizeBytes: maximumResponseSizeBytes,
	}
	protocol.decoder = json.NewDecoder(&protocol.stdout)
	return protocol
}

func (protocol *jsonPersistentWorkerAdapter) WriteRequest(request []byte) (int, error) {
	frame := append(append(make([]byte, 0, len(request)+1), request...), '\n')
	written, err := protocol.stdin.Write(frame)
	if err == nil && written != len(frame) {
		return written, io.ErrShortWrite
	}
	return written, err
}

func (protocol *jsonPersistentWorkerAdapter) ReadResponse() ([]byte, error) {
	// As responses are not preceded by their length, bound the amount of
	// data that is buffered. Allow for some whitespace that separates
	// responses, so that it does not matter whether it's part of this
	// response or the previous one.
	const maximumWhitespaceSizeBytes = 1024
	protocol.stdout.budget = int64(min(protocol.maximumResponseSizeBytes, math.MaxInt64-maximumWhitespaceSizeBytes)) + maximumWhitespaceSizeBytes
	var response json.RawMessage
	if err := protocol.decoder.Decode(&response); err != nil {
		return nil, err
	}
	if uint64(len(response)) > protocol.maximumResponseSizeBytes {
		return nil, protocol.stdout.err
	}
	return response, nil
}
