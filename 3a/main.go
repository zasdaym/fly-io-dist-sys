package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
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
	srv := server{
		messages: make(map[int]bool),
	}
	node.Handle("echo", srv.handleEcho(node))
	node.Handle("generate", srv.handleGenerate(node))
	node.Handle("broadcast", srv.handleBroadcast(node))
	node.Handle("read", srv.handleRead(node))
	node.Handle("topology", srv.handleTopology(node))
	return node.Run()
}

type server struct {
	mu       sync.RWMutex
	counter  atomic.Uint64
	messages map[int]bool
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

func (s *server) handleBroadcast(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Type    string `json:"type"`
		Message int    `json:"message"`
	}

	type response struct {
		Type string `json:"type"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		s.mu.Lock()
		s.messages[req.Message] = true
		s.mu.Unlock()

		return node.Reply(msg, response{Type: "broadcast_ok"})
	}
}

func (s *server) handleRead(node *maelstrom.Node) maelstrom.HandlerFunc {
	type response struct {
		Type     string `json:"type"`
		Messages []int  `json:"messages"`
	}

	return func(msg maelstrom.Message) error {
		s.mu.RLock()
		messages := make([]int, 0, len(s.messages))
		for id := range s.messages {
			messages = append(messages, id)
		}
		s.mu.RUnlock()

		return node.Reply(msg, response{
			Type:     "read_ok",
			Messages: messages,
		})
	}
}

func (s *server) handleTopology(node *maelstrom.Node) maelstrom.HandlerFunc {
	type response struct {
		Type string `json:"type"`
	}

	return func(msg maelstrom.Message) error {
		return node.Reply(msg, response{
			Type: "topology_ok",
		})
	}
}
