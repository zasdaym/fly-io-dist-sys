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
	node := maelstrom.NewNode()
	srv := server{
		kv: maelstrom.NewSeqKV(node),
	}

	node.Handle("add", srv.handleAdd(node))
	node.Handle("read", srv.handleRead(node))
	return node.Run()
}
