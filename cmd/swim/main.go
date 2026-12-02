package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"swim/internal/swim"
	"time"
)

func main() {
	node := swim.Node{}

	id := flag.String("id", "node-a", "Unique ID for this node")
	addr := flag.String("addr", "127.0.0.1:9001", "UDP address for this node")
	peer := flag.String("peer", "", "destination udp address")
	peerId := flag.String("peer-id", "", "ID of the peer node")
	flag.Parse()

	if *peerId == "" && *peer != "" {
		fmt.Printf("only peer address supplied")
		return
	}

	if *peerId != "" && *peer == "" {
		fmt.Printf("peer id but peer address not there")
		return
	}

	if *peerId == *id {
		fmt.Printf("local id is equal to peer id supplied")
		return
	}

	if *addr == "" {
		fmt.Printf("address not supplied")
		return
	}

	member := swim.Member{
		ID:     *id,
		Addr:   *addr,
		Status: "alive",
	}

	node.Members = make(map[string]swim.Member)
	node.Info = member
	node.Members[member.ID] = member
	if *peerId != "" && *peerId != *id {
		node.Members[*peerId] = swim.Member{
			ID:     *peerId,
			Addr:   *peer,
			Status: "alive",
		}
	}

	conn, err := swim.Listen(node.Info.Addr)
	if err != nil {
		fmt.Printf("connection was not established: %v", err)
		return
	}

	defer conn.Close()

	message := make(chan swim.ReceivedMessage)
	errorch := make(chan error, 1)

	var pendingSeq uint64
	waiting := false
	var expectedAddr net.Addr

	if *peer != "" {
		addr, err := net.ResolveUDPAddr("udp4", *peer)

		if err != nil {
			fmt.Printf("error in resolving peer address: %v", err)
			return
		}

		msg := swim.Message{
			Type: "ping",
			From: *id,
			Seq:  1,
		}

		jsonData, err := json.Marshal(msg)
		if err != nil {
			fmt.Printf("error in marshalling message: %v", err)
			return
		}

		_, err = conn.WriteTo(jsonData, addr)

		if err != nil {
			fmt.Printf("error in sending message: %v", err)
			return
		}

		pendingSeq = msg.Seq
		expectedAddr = addr
		waiting = true

	}

	go func() {
		buffer := make([]byte, 1024)

		for {

			n, sender, err := conn.ReadFrom(buffer)

			if errors.Is(err, os.ErrDeadlineExceeded) {
				fmt.Printf("read deadline exceeded %v\n", pendingSeq)
				waiting = false
				err = conn.SetReadDeadline(time.Time{})
				if err != nil {
					errorch <- fmt.Errorf("error in setting read deadline: %v", err)
					return
				}
				continue
			}

			if err != nil {
				errorch <- fmt.Errorf("error in setting read deadline: %v", err)
				return
			}

			var msg swim.Message
			err = json.Unmarshal(buffer[:n], &msg)
			if err != nil {
				fmt.Printf("error in unmarshalling message %v", err)
				continue
			}

			// fmt.Printf("recieved %d bytes from %s\n", n, sender)
			// fmt.Printf("%s\n", string(buffer[:n]))

			message <- swim.ReceivedMessage{
				Message: msg,
				Sender:  sender,
			}
		}

	}()

	for {

		select {
		case m := <-message:
			msg := m.Message
			sender := m.Sender

			if msg.Type == "ping" {

				ack := swim.Message{
					Type: "ack",
					From: *id,
					Seq:  msg.Seq,
				}

				jsondata, err := json.Marshal(ack)
				if err != nil {
					fmt.Printf("error in marshalling ack: %v", err)
					continue
				}

				_, err = conn.WriteTo(jsondata, sender)

				if err != nil {
					fmt.Printf("error in sending message: %v", err)
					return
				}
			}

			if msg.Type == "ack" {

				if waiting == false {
					continue
				}

				if msg.Seq != pendingSeq {
					continue
				}

				if msg.From != *peerId {
					continue
				}

				if sender.String() != expectedAddr.String() {
					continue
				}

				fmt.Printf("probe succeeded\n")
				waiting = false

			}

		case err := <-errorch:
			fmt.Printf("error is %v", err)
			return
		}

	}
}
