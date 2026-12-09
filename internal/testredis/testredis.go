// File: internal/testredis/testredis.go
// Author: Asifur Rahman
// Purpose: Test helper: a throwaway Redis in Docker that tests can stop, start, pause and unpause.

// Package testredis runs a real Redis in Docker for tests. Tests that use it
// are skipped when Docker is not available or with go test -short.
package testredis

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Image is the Redis used by the tests.
const Image = "redis:7-alpine"

// Server is one Redis container.
type Server struct {
	Addr string // host:port, stable across Stop and Start
	id   string
}

// Start runs a fresh Redis and removes it when the test ends.
func Start(t *testing.T) *Server {
	t.Helper()
	if testing.Short() {
		t.Skip("real Redis tests are skipped with -short")
	}
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("Docker is not available; skipping real Redis tests")
	}

	// A fixed host port, not a random one: Docker gives a random mapping a
	// new port after a restart, and tests restart this Redis.
	port := freePort(t)
	out, err := exec.Command("docker", "run", "-d",
		"-p", "127.0.0.1:"+strconv.Itoa(port)+":6379", Image,
		"redis-server", "--save", "", "--appendonly", "no").CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v: %s", err, out)
	}
	s := &Server{Addr: "127.0.0.1:" + strconv.Itoa(port), id: strings.TrimSpace(string(out))}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", s.id).Run() })
	s.WaitReady(t)
	return s
}

// URL is the redis:// URL for this server.
func (s *Server) URL() string { return "redis://" + s.Addr + "/0" }

// Stop kills Redis; connections are refused until Start.
func (s *Server) Stop(t *testing.T) { s.docker(t, "kill", s.id) }

// Start brings a stopped Redis back, empty, and waits until it answers.
func (s *Server) Start(t *testing.T) {
	s.docker(t, "start", s.id)
	s.WaitReady(t)
}

// Pause freezes Redis: connections stay open but nothing answers, like an
// overloaded or partitioned server. This is the case timeouts are for.
func (s *Server) Pause(t *testing.T) { s.docker(t, "pause", s.id) }

// Unpause lets a paused Redis answer again.
func (s *Server) Unpause(t *testing.T) { s.docker(t, "unpause", s.id) }

// WaitReady blocks until Redis answers PING.
func (s *Server) WaitReady(t *testing.T) {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: s.Addr, MaxRetries: -1})
	defer func() { _ = c.Close() }()
	deadline := time.Now().Add(20 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		err := c.Ping(ctx).Err()
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Redis at %s not ready: %v", s.Addr, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *Server) docker(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port
}

// String describes the server in test logs.
func (s *Server) String() string { return fmt.Sprintf("redis %s (%.12s)", s.Addr, s.id) }
