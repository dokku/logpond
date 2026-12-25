package main

import (
	"net"
	"strconv"
	"strings"
)

// listenHost is a listen_address without the brackets an IPv6 address
// can be written in.
func listenHost(addr string) string {
	if strings.HasPrefix(addr, "[") && strings.HasSuffix(addr, "]") {
		return addr[1 : len(addr)-1]
	}
	return addr
}

// listenAddr joins a listen_address and a port, with an IPv6 address in
// brackets however it was written (#421).
func listenAddr(addr string, port int) string {
	return net.JoinHostPort(listenHost(addr), strconv.Itoa(port))
}
