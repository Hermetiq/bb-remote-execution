package runner_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/stretchr/testify/require"
)

func TestProtoPersistentWorkerAdapterWriteRequest(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload []byte
		frame   []byte
	}{
		{
			name:  "Empty",
			frame: []byte{0},
		},
		{
			name:    "OpaquePayload",
			payload: []byte{0xff, 0x00, 0x80},
			frame:   []byte{3, 0xff, 0x00, 0x80},
		},
		{
			name:    "MultibyteLength",
			payload: bytes.Repeat([]byte{0xff}, 300),
			frame:   append([]byte{0xac, 0x02}, bytes.Repeat([]byte{0xff}, 300)...),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var stdin bytes.Buffer
			protocol := runner.NewProtoPersistentWorkerAdapter(&stdin, bytes.NewReader(nil), 0)
			written, err := protocol.WriteRequest(test.payload)
			require.NoError(t, err)
			require.Equal(t, len(test.frame), written)
			require.Equal(t, test.frame, stdin.Bytes())
		})
	}
}

type persistentWorkerWriterFunc func([]byte) (int, error)

func (writer persistentWorkerWriterFunc) Write(data []byte) (int, error) {
	return writer(data)
}

func TestProtoPersistentWorkerAdapterWriteRequestFailure(t *testing.T) {
	writeError := errors.New("write failed")
	// Payload is 3 bytes; its varint length header is a single byte, so a
	// "zero bytes written" failure on the header write yields a total of 0,
	// while a failure mid-payload yields 1 + (len-1) = 3 bytes written.
	for _, test := range []struct {
		name            string
		failedCall      int
		writeError      error
		expected        error
		expectedWritten int
	}{
		{name: "HeaderError", failedCall: 1, writeError: writeError, expected: writeError, expectedWritten: 0},
		{name: "PayloadError", failedCall: 2, writeError: writeError, expected: writeError, expectedWritten: 3},
		{name: "HeaderShortWrite", failedCall: 1, expected: io.ErrShortWrite, expectedWritten: 0},
		{name: "PayloadShortWrite", failedCall: 2, expected: io.ErrShortWrite, expectedWritten: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			stdin := persistentWorkerWriterFunc(func(data []byte) (int, error) {
				calls++
				if calls == test.failedCall {
					return len(data) - 1, test.writeError
				}
				return len(data), nil
			})
			protocol := runner.NewProtoPersistentWorkerAdapter(stdin, bytes.NewReader(nil), 0)
			written, err := protocol.WriteRequest([]byte{0xff, 0x00, 0x80})
			require.ErrorIs(t, err, test.expected)
			require.Equal(t, test.expectedWritten, written)
			require.Equal(t, test.failedCall, calls)
		})
	}
}

func TestProtoPersistentWorkerAdapterReadResponse(t *testing.T) {
	for _, test := range []struct {
		name    string
		frame   []byte
		payload []byte
	}{
		{
			name:    "Empty",
			frame:   []byte{0},
			payload: []byte{},
		},
		{
			name:    "OpaquePayload",
			frame:   []byte{3, 0xff, 0x00, 0x80},
			payload: []byte{0xff, 0x00, 0x80},
		},
		{
			name:    "MultibyteLength",
			frame:   append([]byte{0xac, 0x02}, bytes.Repeat([]byte{0xff}, 300)...),
			payload: bytes.Repeat([]byte{0xff}, 300),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			protocol := runner.NewProtoPersistentWorkerAdapter(io.Discard, iotest.OneByteReader(bytes.NewReader(test.frame)), uint64(len(test.payload)))
			response, err := protocol.ReadResponse()
			require.NoError(t, err)
			require.Equal(t, test.payload, response)
		})
	}
}

func TestProtoPersistentWorkerAdapterConsecutiveFrames(t *testing.T) {
	var stdin bytes.Buffer
	protocol := runner.NewProtoPersistentWorkerAdapter(&stdin, bytes.NewReader([]byte{2, 0xff, 0x00, 0, 1, 0x80}), 2)
	for _, payload := range [][]byte{{0xff, 0x00}, {}, {0x80}} {
		written, err := protocol.WriteRequest(payload)
		require.NoError(t, err)
		require.Equal(t, 1+len(payload), written)
		response, err := protocol.ReadResponse()
		require.NoError(t, err)
		require.Equal(t, payload, response)
	}
	response, err := protocol.ReadResponse()
	require.ErrorIs(t, err, io.EOF)
	require.Nil(t, response)
	require.Equal(t, []byte{2, 0xff, 0x00, 0, 1, 0x80}, stdin.Bytes())
}

func TestProtoPersistentWorkerAdapterReadResponseFailure(t *testing.T) {
	readError := errors.New("read failed")
	for _, test := range []struct {
		name     string
		stdout   io.Reader
		expected error
	}{
		{name: "EOF", stdout: bytes.NewReader(nil), expected: io.EOF},
		{name: "TruncatedHeader", stdout: bytes.NewReader([]byte{0x80}), expected: io.ErrUnexpectedEOF},
		{name: "MissingPayload", stdout: bytes.NewReader([]byte{3}), expected: io.EOF},
		{name: "TruncatedPayload", stdout: bytes.NewReader([]byte{3, 0xff}), expected: io.ErrUnexpectedEOF},
		{name: "HeaderReadError", stdout: iotest.ErrReader(readError), expected: readError},
		{name: "PayloadReadError", stdout: io.MultiReader(bytes.NewReader([]byte{3, 0xff}), iotest.ErrReader(readError)), expected: readError},
	} {
		t.Run(test.name, func(t *testing.T) {
			protocol := runner.NewProtoPersistentWorkerAdapter(io.Discard, test.stdout, 300)
			response, err := protocol.ReadResponse()
			require.ErrorIs(t, err, test.expected)
			require.Nil(t, response)
		})
	}
}

func TestProtoPersistentWorkerAdapterReadResponseInvalidLength(t *testing.T) {
	for _, header := range [][]byte{
		bytes.Repeat([]byte{0x80}, binary.MaxVarintLen64),
		append(bytes.Repeat([]byte{0xff}, binary.MaxVarintLen64-1), 0x02),
	} {
		protocol := runner.NewProtoPersistentWorkerAdapter(io.Discard, bytes.NewReader(header), math.MaxUint64)
		response, err := protocol.ReadResponse()
		require.Error(t, err)
		require.Nil(t, response)
	}
}

func TestProtoPersistentWorkerAdapterReadResponseSizeLimit(t *testing.T) {
	for _, test := range []struct {
		name    string
		size    uint64
		maximum uint64
	}{
		{name: "OverLimit", size: 301, maximum: 300},
		{name: "ZeroLimit", size: 1, maximum: 0},
		{name: "HugeLength", size: math.MaxUint64, maximum: 300},
		{name: "BufferSizeOverflow", size: math.MaxUint64, maximum: math.MaxUint64},
	} {
		t.Run(test.name, func(t *testing.T) {
			stdout := bytes.NewReader(append(binary.AppendUvarint(nil, test.size), 0xff))
			protocol := runner.NewProtoPersistentWorkerAdapter(io.Discard, iotest.OneByteReader(stdout), test.maximum)
			response, err := protocol.ReadResponse()
			require.Error(t, err)
			require.Nil(t, response)
			require.Equal(t, 1, stdout.Len())
		})
	}
}

func TestJSONPersistentWorkerAdapterWriteRequest(t *testing.T) {
	var stdin bytes.Buffer
	protocol := runner.NewJSONPersistentWorkerAdapter(&stdin, bytes.NewReader(nil), 0)
	for _, request := range []string{`{"arguments":["a"]}`, `{}`} {
		written, err := protocol.WriteRequest([]byte(request))
		require.NoError(t, err)
		require.Equal(t, len(request)+1, written)
	}
	require.Equal(t, "{\"arguments\":[\"a\"]}\n{}\n", stdin.String())

	// The number of bytes written should be reported upon failure, as it
	// determines whether the request may be sent to another worker.
	writeError := errors.New("write failed")
	for _, count := range []int{0, 2} {
		protocol := runner.NewJSONPersistentWorkerAdapter(persistentWorkerWriterFunc(func([]byte) (int, error) {
			return count, writeError
		}), bytes.NewReader(nil), 0)
		written, err := protocol.WriteRequest([]byte(`{}`))
		require.ErrorIs(t, err, writeError)
		require.Equal(t, count, written)
	}
}

func TestJSONPersistentWorkerAdapterReadResponse(t *testing.T) {
	// Responses don't need to be formatted in any specific way.
	responses := []string{`{"exitCode":1,"output":"}\n{"}`, `{}`, "{\n  \"exitCode\": 2\n}", `{"output":"last"}`}
	for name, separator := range map[string]string{
		"Newline":        "\n",
		"CarriageReturn": "\r\n",
		"EmptyLines":     "\n\n\n",
		"None":           "",
	} {
		t.Run(name, func(t *testing.T) {
			for _, newReader := range []func(io.Reader) io.Reader{
				func(r io.Reader) io.Reader { return r },
				iotest.OneByteReader,
			} {
				protocol := runner.NewJSONPersistentWorkerAdapter(io.Discard, newReader(strings.NewReader(strings.Join(responses, separator)+separator)), 1000)
				for _, expected := range responses {
					response, err := protocol.ReadResponse()
					require.NoError(t, err)
					require.Equal(t, expected, string(response))
				}
				_, err := protocol.ReadResponse()
				require.Equal(t, io.EOF, err)
			}
		})
	}
}

func TestJSONPersistentWorkerAdapterReadResponseFailure(t *testing.T) {
	for name, stdout := range map[string]string{
		"Empty":     "",
		"Truncated": `{"exitCode":`,
		"NotJSON":   "Compiling source files\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := runner.NewJSONPersistentWorkerAdapter(io.Discard, strings.NewReader(stdout), 1000).ReadResponse()
			require.Error(t, err)
		})
	}
}

func TestJSONPersistentWorkerAdapterReadResponseSizeLimit(t *testing.T) {
	newResponse := func(sizeBytes int) string {
		return `{"output":"` + strings.Repeat("x", sizeBytes-13) + `"}`
	}

	// The limit applies to every response separately, and does not include
	// the whitespace that separates them.
	protocol := runner.NewJSONPersistentWorkerAdapter(io.Discard, strings.NewReader(strings.Repeat(newResponse(5000)+"\n", 3)+newResponse(5001)), 5000)
	for range 3 {
		response, err := protocol.ReadResponse()
		require.NoError(t, err)
		require.Len(t, response, 5000)
	}
	_, err := protocol.ReadResponse()
	require.EqualError(t, err, "persistent worker response size exceeds maximum 5000 bytes")

	// Responses without an end should not be buffered indefinitely.
	var bytesRead int
	protocol = runner.NewJSONPersistentWorkerAdapter(io.Discard, readerFunc(func(p []byte) (int, error) {
		for i := range p {
			p[i] = ' '
			if bytesRead+i == 0 {
				p[i] = '['
			}
		}
		bytesRead += len(p)
		return len(p), nil
	}), 5000)
	_, err = protocol.ReadResponse()
	require.EqualError(t, err, "persistent worker response size exceeds maximum 5000 bytes")
	require.LessOrEqual(t, bytesRead, 5000+1024)
}

type readerFunc func([]byte) (int, error)

func (reader readerFunc) Read(p []byte) (int, error) {
	return reader(p)
}
