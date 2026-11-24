package main

import (
	"flag"
	"fmt"
	"net"
	"swim/internal/swim"
)

func main() {
	node := swim.Node{}

	id := flag.String("id", "node-a", "Unique ID for this node")
	addr := flag.String("addr", "127.0.0.1:9001", "UDP address for this node")
	peer := flag.String("peer","","destination udp address")
	flag.Parse()

	member := swim.Member{
		ID:     *id,
		Addr:   *addr,
		Status: "alive",
	}

	node.Members = make(map[string]swim.Member)
	node.Info = member
	node.Members[member.ID] = member

	conn, err := swim.Listen(node.Info.Addr)
	if err != nil {
		fmt.Printf("connection was not established: %v", err)
		return
	}

	defer conn.Close()

	if *peer != ""{
		addr ,err := net.ResolveUDPAddr("udp4",*peer)

		if err != nil{
			fmt.Printf("Error in converting to udpaddr: %v", err)
			return
		}

		_, err = conn.WriteTo([]byte("hello"), addr)

		if err != nil{
			fmt.Printf("error in sending message: %v", err)
			return
		}
		
	}

	buffer := make([]byte, 1024)
	n, sender, err := conn.ReadFrom(buffer)
	if err != nil {
		fmt.Printf("error: %v", err)
		return
	}


	fmt.Printf("recieved %d bytes from %s\n", n, sender)
	fmt.Printf("%s\n", string(buffer[:n]))

	if *peer == ""{
		_, err = conn.WriteTo([]byte("ack"), sender)
	
		if err != nil{
			fmt.Printf("error in sending message: %v", err)
			return
		}
	}
}
