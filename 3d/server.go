package main

import "sync/atomic"

type server struct {
	counter atomic.Uint64
	state   *state
}
