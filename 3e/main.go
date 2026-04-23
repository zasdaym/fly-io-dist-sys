package main

import (
	"log/slog"
	"os"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	if err := run(); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	srv := server{
		state: newState(),
	}

	node := maelstrom.NewNode()
	node.Handle("echo", srv.handleEcho(node))
	node.Handle("generate", srv.handleGenerate(node))
	node.Handle("broadcast", srv.handleBroadcast(node))
	node.Handle("gossip", srv.handleGossip(node))
	node.Handle("read", srv.handleRead(node))
	node.Handle("topology", srv.handleTopology(node))

	go srv.gossipLoop(node)
	return node.Run()
}
