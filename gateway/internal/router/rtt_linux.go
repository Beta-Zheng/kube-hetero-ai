package router

import (
	"crypto/tls"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// TCP_INFO 的平滑 RTT 单位为微秒。读不到时由调用方使用 HTTP 探测耗时。
func socketRTT(conn net.Conn) uint32 {
	if c, ok := conn.(*tls.Conn); ok {
		conn = c.NetConn()
	}
	sock, ok := conn.(syscall.Conn)
	if !ok {
		return 0
	}
	raw, err := sock.SyscallConn()
	if err != nil {
		return 0
	}
	var us uint32
	if err := raw.Control(func(fd uintptr) {
		info, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err == nil {
			us = info.Rtt
		}
	}); err != nil {
		return 0
	}
	return us
}
