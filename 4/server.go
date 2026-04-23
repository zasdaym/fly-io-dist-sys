package main

import (
	"context"
	"encoding/json"
	"errors"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type server struct {
	kv *maelstrom.KV
}

func (s *server) handleAdd(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Type  string `json:"type"`
		Delta int    `json:"delta"`
	}

	type response struct {
		Type string `json:"type"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		for {
			current, err := s.kv.ReadInt(context.Background(), node.ID())
			if rpcErr, ok := errors.AsType[*maelstrom.RPCError](err); ok && rpcErr.Code == maelstrom.KeyDoesNotExist {
				current = 0
				err = nil
			}
			if err != nil {
				return err
			}

			err = s.kv.CompareAndSwap(context.Background(), node.ID(), current, current+req.Delta, true)
			if rpcErr, ok := errors.AsType[*maelstrom.RPCError](err); ok && rpcErr.Code == maelstrom.PreconditionFailed {
				continue
			}
			if err != nil {
				return err
			}

			return node.Reply(msg, response{Type: "add_ok"})
		}
	}
}

func (s *server) handleRead(node *maelstrom.Node) maelstrom.HandlerFunc {
	type response struct {
		Type  string `json:"type"`
		Value int    `json:"value"`
	}

	return func(msg maelstrom.Message) error {
		var total int
		for _, nodeID := range node.NodeIDs() {
			value, err := s.kv.ReadInt(context.Background(), nodeID)
			if rpcErr, ok := errors.AsType[*maelstrom.RPCError](err); ok && rpcErr.Code == maelstrom.KeyDoesNotExist {
				value = 0
				err = nil
			}
			if err != nil {
				return err
			}
			total += value
		}
		return node.Reply(msg, response{Type: "read_ok", Value: total})
	}
}
