package main

import (
	"encoding/json"
	"maps"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type server struct {
	mu       sync.RWMutex
	messages map[string][]int
	commits  map[string]int
}

func newServer() *server {
	return &server{
		messages: make(map[string][]int),
		commits:  make(map[string]int),
	}
}

func (s *server) handleSend(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Key string `json:"key"`
		Msg int    `json:"msg"`
	}

	type response struct {
		Type   string `json:"type"`
		Offset int    `json:"offset"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		s.mu.Lock()
		s.messages[req.Key] = append(s.messages[req.Key], req.Msg)
		s.mu.Unlock()

		offset := len(s.messages[req.Key]) - 1
		return node.Reply(msg, response{Type: "send_ok", Offset: offset})
	}
}

func (s *server) handlePoll(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Offsets map[string]int `json:"offsets"`
	}

	type response struct {
		Type string              `json:"type"`
		Msgs map[string][][2]int `json:"msgs"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		result := make(map[string][][2]int)
		s.mu.RLock()
		for key, offset := range req.Offsets {
			var entries [][2]int
			for i, message := range s.messages[key] {
				if i < offset {
					continue
				}
				entries = append(entries, [2]int{i, message})
			}
			result[key] = entries
		}
		s.mu.RUnlock()

		return node.Reply(msg, response{Type: "poll_ok", Msgs: result})
	}
}

func (s *server) handleCommitOffsets(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Offsets map[string]int `json:"offsets"`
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
		maps.Copy(s.commits, req.Offsets)
		s.mu.Unlock()

		return node.Reply(msg, response{Type: "commit_offsets_ok"})
	}
}

func (s *server) handleListCommittedOffsets(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Keys []string `json:"keys"`
	}

	type response struct {
		Type    string         `json:"type"`
		Offsets map[string]int `json:"offsets"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		s.mu.RLock()
		result := make(map[string]int)
		for _, key := range req.Keys {
			offset, ok := s.commits[key]
			if !ok {
				continue
			}
			result[key] = offset
		}
		s.mu.RUnlock()

		return node.Reply(msg, response{Type: "list_committed_offsets_ok", Offsets: result})
	}
}
