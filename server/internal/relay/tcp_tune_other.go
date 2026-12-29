//go:build !linux

package relay

import "net"

const wsTCPWriteBufferBytes = 32 * 1024

// tuneWebSocketTCPConn disables Nagle and caps kernel send buffering so congestion
// backpressure propagates rapidly to application-layer 0x00 dropping.
func tuneWebSocketTCPConn(conn net.Conn) {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tc.SetNoDelay(true)
	_ = tc.SetWriteBuffer(wsTCPWriteBufferBytes)
}
