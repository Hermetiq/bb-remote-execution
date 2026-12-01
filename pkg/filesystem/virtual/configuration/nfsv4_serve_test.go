//go:build linux || darwin
// +build linux darwin

package configuration

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/buildbarn/go-xdr/pkg/protocols/rpcv2"
	"github.com/buildbarn/go-xdr/pkg/rpcserver"
	"github.com/stretchr/testify/require"
)

type nfsv4AcceptResult struct {
	conn net.Conn
	err  error
}

type nfsv4FakeListener struct {
	results []nfsv4AcceptResult
	idx     int
	closed  bool
	mu      sync.Mutex
	cond    *sync.Cond
}

func newNFSv4FakeListener(results ...nfsv4AcceptResult) *nfsv4FakeListener {
	l := &nfsv4FakeListener{results: results}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *nfsv4FakeListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.idx >= len(l.results) && !l.closed {
		l.cond.Wait()
	}
	if l.idx < len(l.results) {
		r := l.results[l.idx]
		l.idx++
		return r.conn, r.err
	}
	return nil, net.ErrClosed
}

func (l *nfsv4FakeListener) Close() error {
	l.mu.Lock()
	l.closed = true
	l.cond.Broadcast()
	l.mu.Unlock()
	return nil
}

type nfsv4FakeAddr struct{}

func (nfsv4FakeAddr) Network() string { return "fake" }
func (nfsv4FakeAddr) String() string  { return "fake" }

func (*nfsv4FakeListener) Addr() net.Addr { return nfsv4FakeAddr{} }

type nfsv4FakeRPCServer struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (f *nfsv4FakeRPCServer) HandleConnection(r io.Reader, w io.Writer) error {
	conn, _ := r.(net.Conn)
	f.mu.Lock()
	f.conns = append(f.conns, conn)
	f.mu.Unlock()
	return nil
}

func (f *nfsv4FakeRPCServer) receivedConns() []net.Conn {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]net.Conn, len(f.conns))
	copy(out, f.conns)
	return out
}

func startNFSv4ServeLoop(t *testing.T, results []nfsv4AcceptResult, backoff time.Duration) (
	*nfsv4FakeRPCServer,
	*nfsv4FakeListener,
	<-chan struct{},
) {
	t.Helper()
	listener := newNFSv4FakeListener(results...)
	server := &nfsv4FakeRPCServer{}
	loopDone := make(chan struct{})
	go func() {
		nfsv4ServeConnections(listener, server, backoff)
		close(loopDone)
	}()
	t.Cleanup(func() {
		listener.Close()
		select {
		case <-loopDone:
		case <-time.After(5 * time.Second):
			t.Fatalf("serve loop did not terminate within 5s")
		}
	})
	return server, listener, loopDone
}

func waitForConns(t *testing.T, server *nfsv4FakeRPCServer, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(server.receivedConns()) >= want
	}, time.Second, 5*time.Millisecond, "expected at least %d handled connections", want)
}

func TestNFSv4ServeConnections_RecoversAndServesAfterTransientError(t *testing.T) {
	client, serverConn := net.Pipe()
	defer client.Close()

	server, listener, loopDone := startNFSv4ServeLoop(t,
		[]nfsv4AcceptResult{
			{err: errors.New("accept: resource temporarily unavailable")},
			{conn: serverConn},
		},
		0,
	)
	waitForConns(t, server, 1)
	listener.Close()
	<-loopDone

	received := server.receivedConns()
	require.Len(t, received, 1)
	require.NotNil(t, received[0])
	require.Equal(t, serverConn, received[0])
}

func TestNFSv4ServeConnections_ListenerClosedTerminatesLoopWithoutBackoff(t *testing.T) {
	start := time.Now()
	server, listener, loopDone := startNFSv4ServeLoop(t, nil, time.Second)
	listener.Close()
	<-loopDone

	require.Less(t, time.Since(start), time.Second, "ErrClosed must terminate the loop without backoff")
	require.Empty(t, server.receivedConns())
}

func TestNFSv4ServeConnections_AppliesBackoffOnPersistentAcceptErrors(t *testing.T) {
	backoff := 10 * time.Millisecond
	results := []nfsv4AcceptResult{
		{err: errors.New("accept: resource temporarily unavailable")},
		{err: errors.New("accept: resource temporarily unavailable")},
		{err: errors.New("accept: resource temporarily unavailable")},
	}
	start := time.Now()
	server, listener, loopDone := startNFSv4ServeLoop(t, results, backoff)
	listener.Close()
	<-loopDone
	elapsed := time.Since(start)

	require.GreaterOrEqual(t, elapsed, 3*backoff-time.Millisecond, "backoff should be applied between persistent accept errors")
	require.Empty(t, server.receivedConns())
}

// TestNFSv4ServeConnections_RealRPCServerEndToEnd exercises the real
// fixed accept loop with a real TCP listener and the real
// github.com/buildbarn/go-xdr rpcserver. A TCP client issues a valid
// RPCv2 NULL CALL for an unregistered program; the server must accept
// the connection, dispatch it through HandleConnection, and reply with
// PROG_UNAVAIL. This confirms the happy path still serves real
// connections end-to-end (G6) and that closing the listener terminates
// the loop cleanly without panic (G1, G4).
func TestNFSv4ServeConnections_RealRPCServerEndToEnd(t *testing.T) {
	sock, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer sock.Close()

	rpcServer := rpcserver.NewServer(nil, rpcserver.AllowAuthenticator)
	loopDone := make(chan struct{})
	go func() {
		nfsv4ServeConnections(sock, rpcServer, nfsv4AcceptErrorBackoff)
		close(loopDone)
	}()

	conn, err := net.Dial("tcp", sock.Addr().String())
	require.NoError(t, err)
	defer conn.Close()

	// Build a valid RPCv2 NULL CALL for NFS program 100003.
	call := rpcv2.RpcMsg{
		Xid: 0x01020304,
		Body: &rpcv2.RpcMsgBody_CALL{
			Cbody: rpcv2.CallBody{
				Rpcvers: 2,
				Prog:    100003,
				Vers:    4,
				Proc:    0,
				Cred:    rpcv2.OpaqueAuth{Flavor: rpcv2.AUTH_NONE},
				Verf:    rpcv2.OpaqueAuth{Flavor: rpcv2.AUTH_NONE},
			},
		},
	}
	var callBuf bytes.Buffer
	_, err = call.WriteTo(&callBuf)
	require.NoError(t, err)
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, uint32(callBuf.Len())|0x80000000)
	_, err = conn.Write(append(header, callBuf.Bytes()...))
	require.NoError(t, err)

	// Read the record-marked reply.
	var replyHeader [4]byte
	_, err = io.ReadFull(conn, replyHeader[:])
	require.NoError(t, err)
	replyLen := int(binary.BigEndian.Uint32(replyHeader[:]) &^ 0x80000000)
	require.Positive(t, replyLen)
	replyBody := make([]byte, replyLen)
	_, err = io.ReadFull(conn, replyBody)
	require.NoError(t, err)

	var reply rpcv2.RpcMsg
	_, err = reply.ReadFrom(bytes.NewReader(replyBody))
	require.NoError(t, err)
	require.Equal(t, uint32(0x01020304), reply.Xid)
	replyBodyCALL, ok := reply.Body.(*rpcv2.RpcMsgBody_REPLY)
	require.True(t, ok, "expected REPLY, got %T", reply.Body)
	accepted, ok := replyBodyCALL.Rbody.(*rpcv2.ReplyBody_MSG_ACCEPTED)
	require.True(t, ok, "expected MSG_ACCEPTED, got %T", replyBodyCALL.Rbody)
	progUnavail, ok := accepted.Areply.ReplyData.(*rpcv2.AcceptedReplyData_default)
	require.True(t, ok, "expected default reply data, got %T", accepted.Areply.ReplyData)
	require.Equal(t, rpcv2.PROG_UNAVAIL, progUnavail.Stat)

	// Closing the listener must terminate the serve loop without panic.
	sock.Close()
	select {
	case <-loopDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("serve loop did not terminate after listener close")
	}
}
