//go:build linux || darwin
// +build linux darwin

package configuration

import (
	"errors"
	"io"
	"log"
	"net"
	"time"
)

type rpcConnectionHandler interface {
	HandleConnection(r io.Reader, w io.Writer) error
}

const nfsv4AcceptErrorBackoff = time.Second

func nfsv4ServeConnections(sock net.Listener, rpcServer rpcConnectionHandler, acceptErrorBackoff time.Duration) {
	for {
		c, err := sock.Accept()
		if err != nil {
			log.Print("Got accept error: ", err)
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(acceptErrorBackoff)
			continue
		}
		go func() {
			err := rpcServer.HandleConnection(c, c)
			c.Close()
			if err != nil {
				log.Print("Failure handling NFSv4 connection: ", err)
			}
		}()
	}
}
