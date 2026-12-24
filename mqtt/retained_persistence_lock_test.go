// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 wind

package mqtt

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wind-c/comqtt/v2/mqtt/packets"
)

type orderedRetainHook struct {
	HookBase
	expiredEntered chan struct{}
	releaseExpired chan struct{}
	mu             sync.Mutex
	events         []string
}

func (h *orderedRetainHook) ID() string { return "ordered-retain" }

func (h *orderedRetainHook) Provides(b byte) bool {
	return b == OnRetainMessage || b == OnRetainedExpired
}

func (h *orderedRetainHook) OnRetainMessage(cl *Client, pk packets.Packet, r int64) {
	h.mu.Lock()
	h.events = append(h.events, "retain")
	h.mu.Unlock()
}

func (h *orderedRetainHook) OnRetainedExpired(topic string) {
	h.mu.Lock()
	h.events = append(h.events, "expired-start")
	h.mu.Unlock()
	close(h.expiredEntered)
	<-h.releaseExpired
	h.mu.Lock()
	h.events = append(h.events, "expired-done")
	h.mu.Unlock()
}

func (h *orderedRetainHook) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.events...)
}

func TestRetainMessageSerializesWithExpiredHook(t *testing.T) {
	s := newServer()
	hook := &orderedRetainHook{
		expiredEntered: make(chan struct{}),
		releaseExpired: make(chan struct{}),
	}
	require.NoError(t, s.AddHook(hook, nil))

	now := time.Now().Unix()
	s.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true, Qos: 1},
		TopicName:   "lock/topic",
		Payload:     []byte("old"),
		Created:     now - 2,
		Expiry:      now - 1,
	})

	clearDone := make(chan struct{})
	go func() {
		s.clearExpiredRetainedMessages(now)
		close(clearDone)
	}()
	select {
	case <-hook.expiredEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("expired hook did not start")
	}

	cl, _, _ := newTestClient()
	defer cl.Stop(errClientStop)
	retainDone := make(chan struct{})
	go func() {
		s.retainMessage(cl, packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true, Qos: 1},
			TopicName:   "lock/topic",
			Payload:     []byte("new"),
			Properties:  packets.Properties{MessageExpiryInterval: 60},
		})
		close(retainDone)
	}()

	select {
	case <-retainDone:
		t.Fatal("retainMessage completed while expired hook was still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(hook.releaseExpired)
	select {
	case <-clearDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expired cleanup did not finish")
	}
	select {
	case <-retainDone:
	case <-time.After(2 * time.Second):
		t.Fatal("retainMessage did not finish")
	}

	require.Equal(t, []string{"expired-start", "expired-done", "retain"}, hook.snapshot())
	got, ok := s.Topics.Retained.Get("lock/topic")
	require.True(t, ok)
	require.Equal(t, []byte("new"), got.Payload)
}
