package main

import "sync/atomic"

type server struct {
	counter atomic.Uint64
	state   *state
}

func (s *server) propagateMessage(message int, exceptPeerID string) bool {
	if !s.state.addMessage(message) {
		return false
	}

	if exceptPeerID == "" {
		s.state.enqueueForAll(message)
	} else {
		s.state.enqueueForOthers(message, exceptPeerID)
	}

	return true
}
