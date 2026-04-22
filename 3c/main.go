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
	node.Handle("gossip", srv.handleGossip())
	node.Handle("read", srv.handleRead(node))
	node.Handle("topology", srv.handleTopology(node))

	go srv.gossipLoop(node)
	return node.Run()
}

type server struct {
	mu        sync.RWMutex
	counter   atomic.Uint64
	messages  map[int]bool
	neighbors []string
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
		if s.messages[req.Message] {
			s.mu.Unlock()
			return node.Reply(msg, response{Type: "broadcast_ok"})
		}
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
		return node.Reply(msg, response{
			Type:     "read_ok",
			Messages: s.snapshotMessages(),
		})
	}
}

func (s *server) handleTopology(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Type     string              `json:"type"`
		Topology map[string][]string `json:"topology"`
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
		s.neighbors = append([]string(nil), req.Topology[node.ID()]...)
		s.mu.Unlock()

		return node.Reply(msg, response{
			Type: "topology_ok",
		})
	}
}

type gossipRequest struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

func (s *server) handleGossip() maelstrom.HandlerFunc {
	return func(msg maelstrom.Message) error {
		var req gossipRequest
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		s.mu.Lock()
		for _, m := range req.Messages {
			s.messages[m] = true
		}
		s.mu.Unlock()

		return nil
	}
}

func (s *server) snapshotMessages() []int {
	s.mu.RLock()
	messages := make([]int, 0, len(s.messages))
	for message := range s.messages {
		messages = append(messages, message)
	}
	s.mu.RUnlock()
	return messages
}

func (s *server) gossipLoop(node *maelstrom.Node) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		snapshot := s.snapshotMessages()
		if len(snapshot) == 0 {
			continue
		}

		for _, peer := range s.neighbors {
			copied := append([]int(nil), snapshot...)
			go func(peer string, messages []int) {
				err := node.Send(peer, gossipRequest{
					Type:     "gossip",
					Messages: messages,
				})
				if err != nil {
					slog.Warn("gossip send", "peer", peer, "err", err)
				}
			}(peer, copied)
		}
	}
}
