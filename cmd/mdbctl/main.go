package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/pradhuman2022/mdb/internal/proto"
)

func main() {
	addr := flag.String("addr", "", "server address to connect to (manual mode)")
	zkAddr := flag.String("zk", "", "zookeeper address (auto mode: finds leader/followers itself)")
	flag.Parse()
	args := flag.Args()

	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: mdbctl [-zk host:port | -addr host:port] <get|set|del> <key> [value]")
		os.Exit(1)
	}
	if *addr == "" && *zkAddr == "" {
		fmt.Fprintln(os.Stderr, "either -zk or -addr is required")
		os.Exit(1)
	}

	cmd := args[0]
	key := args[1]

	target := *addr
	if *zkAddr != "" {
		resolved, err := resolveTarget(*zkAddr, cmd)
		if err != nil {
			fmt.Fprintf(os.Stderr, "zookeeper: %v\n", err)
			os.Exit(1)
		}
		target = resolved
		fmt.Fprintf(os.Stderr, "-> %s\n", target)
	}

	var req proto.Request
	switch cmd {
	case "get":
		req = proto.Request{Op: proto.OpGet, Key: key}
	case "set":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: mdbctl [-addr host:port] set <key> <value>")
			os.Exit(1)
		}
		value := strings.Join(args[2:], " ")
		req = proto.Request{Op: proto.OpSet, Key: key, Value: []byte(value)}
	case "del":
		req = proto.Request{Op: proto.OpDelete, Key: key}
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		os.Exit(1)
	}

	conn, err := net.Dial("tcp", target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	if err := proto.WriteMessage(conn, req); err != nil {
		fmt.Fprintf(os.Stderr, "write request: %v\n", err)
		os.Exit(1)
	}

	var resp proto.Response
	if err := proto.ReadMessage(conn, &resp); err != nil {
		fmt.Fprintf(os.Stderr, "read response: %v\n", err)
		os.Exit(1)
	}

	if resp.Error != "" {
		fmt.Fprintf(os.Stderr, "error: %s\n", resp.Error)
		os.Exit(1)
	}

	switch cmd {
	case "get":
		if !resp.Found {
			fmt.Println("(nil)")
		} else {
			fmt.Println(string(resp.Value))
		}
	case "set", "del":
		fmt.Println("OK")
	}
}
