//: ----------------------------------------------------------------------------
//go:build windows

package mirror

import (
	"errors"
	"net"
)

// errRawUnsupported is returned because raw IP sockets are implemented only for Unix.
var errRawUnsupported = errors.New("raw socket mirroring is not supported on Windows")

// NewRawConn is not supported on Windows.
func NewRawConn(raddr net.IP) (Conn, error) {
	return Conn{}, errRawUnsupported
}

// Send is not supported on Windows.
func (c *Conn) Send(b []byte) error {
	return errRawUnsupported
}

// Close is a no-op on Windows, because no socket is opened.
func (c *Conn) Close(b []byte) error {
	return nil
}
