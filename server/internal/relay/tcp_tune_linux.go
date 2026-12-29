//go:build linux

package relay

import (
	"net"
	"syscall"
)

const (
	wsTCPWriteBufferBytes = 32 * 1024
	wsTCPNotsentLowat     = 16 * 1024
	linuxTCPNotsentLowat  = 0x19 // TCP_NOTSENT_LOWAT on Linux
)

// tuneWebSocketTCPConn disables Nagle and caps kernel send buffering so congestion
// backpressure propagates rapidly to application-layer 0x00 dropping.
func tuneWebSocketTCPConn(conn net.Conn) {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tc.SetNoDelay(true)
	_ = tc.SetWriteBuffer(wsTCPWriteBufferBytes)
	if raw, err := tc.SyscallConn(); err == nil {
		_ = raw.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, linuxTCPNotsentLowat, wsTCPNotsentLowat)
		})
	}
}
