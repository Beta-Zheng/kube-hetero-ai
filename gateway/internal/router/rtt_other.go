//go:build !linux

package router

import "net"

func socketRTT(net.Conn) uint32 { return 0 }
