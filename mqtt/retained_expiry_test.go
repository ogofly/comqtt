// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wind-c/comqtt/v2/mqtt/packets"
)

type retainedExpiryRecorderHook struct {
	HookBase
	mu        sync.Mutex
	expired   []string
	published []string
}

func (h *retainedExpiryRecorderHook) ID() string { return "retained-expiry-recorder" }

func (h *retainedExpiryRecorderHook) Provides(b byte) bool {
	return b == OnRetainedExpired || b == OnRetainPublished
}

func (h *retainedExpiryRecorderHook) OnRetainedExpired(filter string) {
	h.mu.Lock()
	h.expired = append(h.expired, filter)
	h.mu.Unlock()
}

func (h *retainedExpiryRecorderHook) OnRetainPublished(cl *Client, pk packets.Packet) {
	h.mu.Lock()
	h.published = append(h.published, pk.TopicName)
	h.mu.Unlock()
}

func (h *retainedExpiryRecorderHook) expiredTopics() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.expired))
	copy(out, h.expired)
	return out
}

func (h *retainedExpiryRecorderHook) publishedTopics() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.published))
	copy(out, h.published)
	return out
}

func decodeAllPackets(t *testing.T, raw []byte, protoVersion byte) []packets.Packet {
	t.Helper()
	var out []packets.Packet
	r := bytes.NewReader(raw)
	for r.Len() > 0 {
		var fh packets.FixedHeader
		b, err := r.ReadByte()
		require.NoError(t, err)
		require.NoError(t, fh.Decode(b))
		remLen, _, err := packets.DecodeLength(r)
		require.NoError(t, err)
		body := make([]byte, remLen)
		_, err = io.ReadFull(r, body)
		require.NoError(t, err)

		pk := packets.Packet{
			FixedHeader:     fh,
			ProtocolVersion: protoVersion,
		}
		require.Equal(t, byte(packets.Publish), fh.Type)
		require.NoError(t, pk.PublishDecode(body))
		out = append(out, pk)
	}
	return out
}

func hasRetainedNode(node *TopicTreeNode, key string) bool {
	if node == nil {
		return false
	}
	if node.Name == key && node.HasRetained {
		return true
	}
	for _, ch := range node.Children {
		if hasRetainedNode(ch, key) {
			return true
		}
	}
	return false
}

func TestClearExpiredRetainedMessagesAtomicAgainstConcurrentReplace(t *testing.T) {
	cases := []struct {
		name       string
		newExpiry  func(now int64) int64
		newPayload string
		newCT      string
	}{
		{
			name:       "replaced_by_fresh_expiring_value",
			newExpiry:  func(now int64) int64 { return now + 60 },
			newPayload: "fresh-expiring",
			newCT:      "application/json",
		},
		{
			name:       "replaced_by_non_expiring_value",
			newExpiry:  func(now int64) int64 { return 0 },
			newPayload: "fresh-permanent",
			newCT:      "text/plain",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer()
			s.Options.Capabilities.MaximumMessageExpiryInterval = 86400
			hook := &retainedExpiryRecorderHook{}
			require.NoError(t, s.AddHook(hook, nil))

			const topic = "devices/d1/state"
			now := time.Now().Unix()

			oldPk := packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
				TopicName:   topic,
				Payload:     []byte("old-expired"),
				Created:     now - 10,
				Expiry:      now, // exact expiry boundary
			}
			require.Equal(t, int64(1), s.Topics.RetainMessage(oldPk))
			atomic.StoreInt64(&s.Info.Retained, int64(s.Topics.Retained.Len()))

			paused := make(chan struct{})
			resume := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				s.clearExpiredRetainedMessagesWithHook(now, func(gotTopic string, pk packets.Packet) {
					if gotTopic == topic {
						close(paused)
						<-resume
					}
				})
			}()

			select {
			case <-paused:
			case <-time.After(3 * time.Second):
				t.Fatal("clearExpiredRetainedMessages did not pause after reading old expired snapshot")
			}

			// Concurrently replace the same topic with a fresh valid retained value.
			newExp := tc.newExpiry(now)
			newPk := packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
				TopicName:   topic,
				Payload:     []byte(tc.newPayload),
				Created:     now,
				Expiry:      newExp,
				Properties: packets.Properties{
					ContentType: tc.newCT,
				},
			}
			if newExp > now {
				newPk.Properties.MessageExpiryInterval = uint32(newExp - now)
			}
			require.Equal(t, int64(1), s.Topics.RetainMessage(newPk))

			close(resume)
			<-done

			// Hook must NOT be called because the new value was not deleted.
			require.Empty(t, hook.expiredTopics())

			// Index, wildcard lookup, and topic trie must all preserve the new value.
			got, ok := s.Topics.Retained.Get(topic)
			require.True(t, ok)
			require.Equal(t, tc.newPayload, string(got.Payload))
			require.Equal(t, tc.newCT, got.Properties.ContentType)
			require.True(t, hasRetainedNode(s.Topics.WalkTopicTree(), "state"))
			require.Len(t, s.Topics.Messages("devices/+/state"), 1)
			require.Len(t, s.Topics.Messages("devices/#"), 1)

			// Verify a subscribing MQTT 5 client replays the new retained message cleanly.
			counter := new(writeCounter)
			cl, r, w := newTestClientCounted(counter)
			cl.Properties.ProtocolVersion = 5
			s.Clients.Add(cl)

			recv := make(chan []byte, 1)
			go func() {
				buf, err := io.ReadAll(r)
				require.NoError(t, err)
				recv <- buf
			}()

			s.publishRetainedToClient(cl, packets.Subscription{Filter: "devices/#", Qos: 1}, false)
			require.True(t, waitForWrites(counter, 1), "new retained message was not replayed")
			_ = w.Close()

			pks := decodeAllPackets(t, <-recv, 5)
			require.Len(t, pks, 1)
			require.Equal(t, topic, pks[0].TopicName)
			require.Equal(t, tc.newPayload, string(pks[0].Payload))
			require.Equal(t, tc.newCT, pks[0].Properties.ContentType)
			require.True(t, pks[0].FixedHeader.Retain)
			if newExp > now {
				require.Greater(t, pks[0].Properties.MessageExpiryInterval, uint32(0))
				require.LessOrEqual(t, pks[0].Properties.MessageExpiryInterval, uint32(60))
			} else {
				require.Zero(t, pks[0].Properties.MessageExpiryInterval)
			}
		})
	}
}

func TestClearExpiredRetainedMessagesCleansTrieAndSkipsAlreadyDeleted(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.MaximumMessageExpiryInterval = 5
	hook := &retainedExpiryRecorderHook{}
	require.NoError(t, s.AddHook(hook, nil))

	now := time.Now().Unix()

	// 1. Expired at exact boundary (Expiry == now)
	s.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
		TopicName:   "clean/boundary",
		Payload:     []byte("v1"),
		Created:     now - 2,
		Expiry:      now,
	})
	// 2. Expired via MaximumMessageExpiryInterval (Created + 5 < now)
	s.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
		TopicName:   "clean/maxage",
		Payload:     []byte("v2"),
		Created:     now - 6,
	})
	// 3. Expired, but concurrently deleted before atomic DeleteRetainedIf runs
	s.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
		TopicName:   "clean/raced-delete",
		Payload:     []byte("v3"),
		Created:     now - 2,
		Expiry:      now - 1,
	})
	// 4. Still valid (Expiry == now + 1)
	s.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
		TopicName:   "clean/valid",
		Payload:     []byte("v4"),
		Created:     now,
		Expiry:      now + 1,
	})
	atomic.StoreInt64(&s.Info.Retained, int64(s.Topics.Retained.Len()))

	s.clearExpiredRetainedMessagesWithHook(now, func(topic string, pk packets.Packet) {
		if topic == "clean/raced-delete" {
			// Concurrent explicit empty-payload retained clear.
			s.Topics.RetainMessage(packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
				TopicName:   topic,
			})
		}
	})

	require.ElementsMatch(t, []string{"clean/boundary", "clean/maxage"}, hook.expiredTopics())
	require.Equal(t, 1, s.Topics.Retained.Len())
	require.Equal(t, int64(1), atomic.LoadInt64(&s.Info.Retained))

	_, ok := s.Topics.Retained.Get("clean/valid")
	require.True(t, ok)
	require.False(t, hasRetainedNode(s.Topics.WalkTopicTree(), "boundary"))
	require.False(t, hasRetainedNode(s.Topics.WalkTopicTree(), "maxage"))
	require.True(t, hasRetainedNode(s.Topics.WalkTopicTree(), "valid"))
	require.Len(t, s.Topics.Messages("clean/#"), 1)
}

func TestPublishRetainedToClientFiltersExpiredPacketsAtReplay(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.MaximumMessageExpiryInterval = 10
	hook := &retainedExpiryRecorderHook{}
	require.NoError(t, s.AddHook(hook, nil))

	now := time.Now().Unix()

	// Populate retained messages directly without running clearExpiredRetainedMessages.
	entries := []packets.Packet{
		// Past expiry -> must be skipped
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
			TopicName:   "replay/past",
			Payload:     []byte("past"),
			Created:     now - 10,
			Expiry:      now - 5,
		},
		// Exact boundary (Expiry == now) -> must be skipped (prevents 0/underflow)
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
			TopicName:   "replay/boundary",
			Payload:     []byte("boundary"),
			Created:     now - 2,
			Expiry:      now,
		},
		// Storage-reloaded style (Expiry==0, Created + MessageExpiryInterval <= now) -> must be skipped
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
			TopicName:   "replay/reloaded-expired",
			Payload:     []byte("reloaded-expired"),
			Created:     now - 5,
			Properties:  packets.Properties{MessageExpiryInterval: 5},
		},
		// Exceeds MaximumMessageExpiryInterval -> must be skipped
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
			TopicName:   "replay/max-age",
			Payload:     []byte("max-age"),
			Created:     now - 15,
		},
		// Parent topic (trailing /# patch) that is expired -> must be skipped
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
			TopicName:   "replay",
			Payload:     []byte("parent-expired"),
			Created:     now - 2,
			Expiry:      now,
		},
		// Valid expiring MQTT 5 packet -> must replay with remaining TTL
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
			TopicName:   "replay/valid-v5",
			Payload:     []byte("valid-v5"),
			Created:     now - 5,
			Expiry:      now + 55,
			Properties: packets.Properties{
				ContentType:           "application/json",
				MessageExpiryInterval: 60,
			},
		},
		// Storage-reloaded valid MQTT 5 packet (Expiry==0, Created + MessageExpiryInterval > now)
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
			TopicName:   "replay/reloaded-valid",
			Payload:     []byte("reloaded-valid"),
			Created:     now - 5,
			Properties: packets.Properties{
				MessageExpiryInterval: 60,
			},
		},
		// Valid non-expiring packet -> must replay with no MessageExpiryInterval
		{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
			TopicName:   "replay/permanent",
			Payload:     []byte("permanent"),
			Created:     now,
		},
	}
	for _, pk := range entries {
		s.Topics.RetainMessage(pk)
	}

	counter := new(writeCounter)
	cl, r, w := newTestClientCounted(counter)
	cl.Properties.ProtocolVersion = 5
	s.Clients.Add(cl)

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	s.publishRetainedToClient(cl, packets.Subscription{Filter: "replay/#", Qos: 1}, false)
	require.True(t, waitForWrites(counter, 3), "expected exactly 3 valid retained messages")
	_ = w.Close()

	pks := decodeAllPackets(t, <-recv, 5)
	require.Len(t, pks, 3)

	byTopic := make(map[string]packets.Packet, len(pks))
	for _, pk := range pks {
		byTopic[pk.TopicName] = pk
	}

	// Only valid messages were replayed and passed to OnRetainPublished.
	require.ElementsMatch(t, []string{"replay/valid-v5", "replay/reloaded-valid", "replay/permanent"}, hook.publishedTopics())

	v5 := byTopic["replay/valid-v5"]
	require.Equal(t, "valid-v5", string(v5.Payload))
	require.Equal(t, byte(1), v5.FixedHeader.Qos)
	require.True(t, v5.FixedHeader.Retain)
	require.Equal(t, "application/json", v5.Properties.ContentType)
	require.Greater(t, v5.Properties.MessageExpiryInterval, uint32(0))
	require.LessOrEqual(t, v5.Properties.MessageExpiryInterval, uint32(55))

	rel := byTopic["replay/reloaded-valid"]
	require.Equal(t, "reloaded-valid", string(rel.Payload))
	require.Equal(t, byte(0), rel.FixedHeader.Qos)
	require.True(t, rel.FixedHeader.Retain)
	require.Greater(t, rel.Properties.MessageExpiryInterval, uint32(0))
	require.LessOrEqual(t, rel.Properties.MessageExpiryInterval, uint32(55))

	perm := byTopic["replay/permanent"]
	require.Equal(t, "permanent", string(perm.Payload))
	require.Equal(t, byte(0), perm.FixedHeader.Qos)
	require.True(t, perm.FixedHeader.Retain)
	require.Zero(t, perm.Properties.MessageExpiryInterval)

	// Replay path must NOT mutate the retained index.
	require.Equal(t, len(entries), s.Topics.Retained.Len())
}

func TestWritePacketClampsExpiredMessageExpiryWithoutUnderflow(t *testing.T) {
	cl, r, w := newTestClient()
	cl.Properties.ProtocolVersion = 5

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	pk := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0, Retain: true},
		TopicName:   "underflow/test",
		Payload:     []byte("hi"),
		Expiry:      time.Now().Unix() - 10,
		Properties:  packets.Properties{MessageExpiryInterval: 30},
	}
	require.NoError(t, cl.WritePacket(pk))
	_ = w.Close()

	pks := decodeAllPackets(t, <-recv, 5)
	require.Len(t, pks, 1)
	require.Zero(t, pks[0].Properties.MessageExpiryInterval, "expired remaining time must clamp to 0, never underflow uint32")
}

func TestRetainedExpiryConcurrentReplaceAndWildcardScan(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.MaximumMessageExpiryInterval = 86400

	now := time.Now().Unix()
	const topic = "stress/dev1/state"

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Writer goroutine alternating expired and fresh retained messages.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			exp := now + 60
			if i%2 == 0 {
				exp = now - 1
			}
			s.Topics.RetainMessage(packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
				TopicName:   topic,
				Payload:     []byte("v"),
				Created:     now,
				Expiry:      exp,
			})
		}
	}()

	// Sweeper goroutine repeatedly running clearExpiredRetainedMessages.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			s.clearExpiredRetainedMessages(now)
		}
	}()

	// Wildcard reader goroutine scanning Topics.Messages under concurrency.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = s.Topics.Messages("stress/#")
			_ = s.Topics.Messages("stress/+/state")
		}
	}()

	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()

	// Final write of a valid value followed by a sweep must keep it intact.
	s.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
		TopicName:   topic,
		Payload:     []byte("final-valid"),
		Created:     now,
		Expiry:      now + 60,
	})
	s.clearExpiredRetainedMessages(now)
	got, ok := s.Topics.Retained.Get(topic)
	require.True(t, ok)
	require.Equal(t, "final-valid", string(got.Payload))
	require.Len(t, s.Topics.Messages("stress/#"), 1)
}
