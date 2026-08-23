package main

import (
	"flag"
	"log"
	"net"

	"github.com/pradhuman2022/mdb/internal/engine"
)

func main() {
	configPath := flag.String("config", "", "path to a YAML config file")
	flag.Parse()

	if *configPath == "" {
		log.Fatal("-config is required, e.g. mdbd -config node.yaml")
	}

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	// Open (or create) this node's WAL and replay it into memory. Starts
	// as a non-leader — nothing here decides otherwise until it's elected.
	e, err := engine.Open(cfg.WAL)
	if err != nil {
		log.Fatalf("open engine: %v", err)
	}
	defer e.Close()

	// Every node runs the same candidate state machine: elect, or follow
	// whoever is elected, reacting to leader changes via ZooKeeper watches.
	go runCandidate(cfg.ZK, cfg.Addr, e)

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("mdbd listening on %s (wal: %s, zk: %s, sync_acks: %d)", cfg.Addr, cfg.WAL, cfg.ZK, cfg.SyncAcks)
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		go handleConn(conn, e, cfg.SyncAcks, cfg.SyncTimeout, cfg.ReadTimeout, cfg.WriteTimeout)
	}
}
