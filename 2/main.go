package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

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
	var srv server
	node.Handle("echo", srv.handleEcho(node))
	node.Handle("generate", srv.handleGenerate(node))
	return node.Run()
}

type server struct {
	counter atomic.Uint64
}

func (s *server) handleEcho(node *maelstrom.Node) maelstrom.HandlerFunc {
	return func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		body["type"] = "echo_ok"
		return node.Reply(msg, body)
	}
}

func (s *server) handleGenerate(node *maelstrom.Node) maelstrom.HandlerFunc {
	type response struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}
	return func(msg maelstrom.Message) error {
		return node.Reply(msg, response{
			Type: "generate_ok",
			ID:   s.nextID(node),
		})
	}
}

func (s *server) nextID(node *maelstrom.Node) string {
	n := s.counter.Add(1)
	return fmt.Sprintf("%d-%s-%d", time.Now().Unix(), node.ID(), n)
}
