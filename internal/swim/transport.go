package swim

import (
	"net"
)

type ReceivedMessage struct {
	Message Message
	Sender  net.Addr
}

func Listen(addr string) (net.PacketConn, error) {
	result, err := net.ListenPacket("udp4", addr)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Milestone 1: define how a node sends and receives messages over UDP.
