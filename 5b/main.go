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
		kv: maelstrom.NewLinKV(node),
	}

	node.Handle("send", srv.handleSend(node))
	node.Handle("poll", srv.handlePoll(node))
	node.Handle("commit_offsets", srv.handleCommitOffsets(node))
	node.Handle("list_committed_offsets", srv.handleListCommittedOffsets(node))
	return node.Run()
}
