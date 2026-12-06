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

func TestWritePacketDropsExpiredMQTT5PublishAndClampsNonExpiring(t *testing.T) {
	t.Run("drops_expired_mqtt5_publish_with_explicit_expiry", func(t *testing.T) {
		cl, r, w := newTestClient()
		cl.Properties.ProtocolVersion = 5
		cl.State.Inflight.ResetSendQuota(10)

		pk := packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
			PacketID:    7,
			TopicName:   "underflow/expired-v5",
			Payload:     []byte("hi"),
			Expiry:      time.Now().Unix(), // exact expiry boundary (0s remaining)
			Properties:  packets.Properties{MessageExpiryInterval: 30},
		}
		require.True(t, cl.State.Inflight.Set(pk))
		atomic.AddInt64(&cl.ops.info.Inflight, 1)
		cl.State.Inflight.DecreaseSendQuota()

		recv := make(chan []byte, 1)
		go func() {
			buf, err := io.ReadAll(r)
			require.NoError(t, err)
			recv <- buf
		}()

		require.NoError(t, cl.WritePacket(pk))
		_ = w.Close()

		require.Empty(t, <-recv, "expired MQTT 5 PUBLISH must be dropped rather than encoded without expiry")
		_, stillInflight := cl.State.Inflight.Get(7)
		require.False(t, stillInflight, "dropped expired QoS 1 publish must clean up inflight")
		require.Equal(t, int64(0), atomic.LoadInt64(&cl.ops.info.Inflight))
		require.Equal(t, int32(10), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	})

	t.Run("clamps_non_expiring_publish_without_underflow", func(t *testing.T) {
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
			TopicName:   "underflow/non-expiring",
			Payload:     []byte("hi"),
			Expiry:      time.Now().Unix() - 10,
		}
		require.NoError(t, cl.WritePacket(pk))
		_ = w.Close()

		pks := decodeAllPackets(t, <-recv, 5)
		require.Len(t, pks, 1)
		require.Zero(t, pks[0].Properties.MessageExpiryInterval)
	})
}

func TestPublishToSubscribersDropsAlreadyExpiredMQTT5Packet(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.MaximumMessageExpiryInterval = 86400

	cl, r, w := newTestClient()
	cl.ID = "sub-exp-live"
	cl.Properties.ProtocolVersion = 5
	s.Clients.Add(cl)
	s.Topics.Subscribe(cl.ID, packets.Subscription{Filter: "live/exp", Qos: 1})

	var inlineGot int
	s.Topics.InlineSubscribe(InlineSubscription{
		Subscription: packets.Subscription{Filter: "live/exp", Identifier: 1},
		Handler: func(*Client, packets.Subscription, packets.Packet) {
			inlineGot++
		},
	})

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	now := time.Now().Unix()
	s.PublishToSubscribers(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
		TopicName:   "live/exp",
		Payload:     []byte("already-expired"),
		Created:     now - 2,
		Properties:  packets.Properties{MessageExpiryInterval: 2},
	}, true)
	time.Sleep(50 * time.Millisecond)
	_ = w.Close()

	require.Empty(t, <-recv, "already-expired MQTT 5 PUBLISH must not be delivered live")
	require.Zero(t, inlineGot, "already-expired MQTT 5 PUBLISH must not be delivered to inline subscriber")
}

type rejectPublishHook struct {
	HookBase
}

func (h *rejectPublishHook) ID() string          { return "reject-publish-test" }
func (h *rejectPublishHook) Provides(b byte) bool { return b == OnPublish }
func (h *rejectPublishHook) OnPublish(cl *Client, pk packets.Packet) (packets.Packet, error) {
	if cl.Properties.ProtocolVersion == 5 && pk.FixedHeader.Qos > 0 {
		return pk, packets.ErrUnspecifiedError
	}
	return pk, packets.ErrRejectPacket
}

func TestMQTT5OnPublishHookRejectionAckTypeByQoS(t *testing.T) {
	for _, tc := range []struct {
		name        string
		qos         byte
		expectType  byte
		expectReply bool
	}{
		{name: "qos0_no_ack", qos: 0, expectReply: false},
		{name: "qos1_puback", qos: 1, expectType: packets.Puback, expectReply: true},
		{name: "qos2_pubrec", qos: 2, expectType: packets.Pubrec, expectReply: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer()
			require.NoError(t, s.AddHook(&rejectPublishHook{}, nil))

			cl, r, w := newTestClient()
			cl.ID = "pub-" + tc.name
			cl.Properties.ProtocolVersion = 5
			s.Clients.Add(cl)

			recv := make(chan []byte, 1)
			go func() {
				buf, err := io.ReadAll(r)
				require.NoError(t, err)
				recv <- buf
			}()

			err := s.processPublish(cl, packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: tc.qos, Retain: true},
				PacketID:    11,
				TopicName:   "reject/test",
				Payload:     []byte("x"),
			})
			require.NoError(t, err)
			_ = w.Close()

			raw := <-recv
			if !tc.expectReply {
				require.Empty(t, raw)
				return
			}
			require.NotEmpty(t, raw)
			var fh packets.FixedHeader
			require.NoError(t, fh.Decode(raw[0]))
			require.Equal(t, tc.expectType, fh.Type)
			require.GreaterOrEqual(t, len(raw), 5)
			require.Equal(t, packets.ErrUnspecifiedError.Code, raw[4])
		})
	}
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

type qosDropRecorderHook struct {
	HookBase
	mu      sync.Mutex
	dropped []uint16
}

func (h *qosDropRecorderHook) ID() string          { return "qos-drop-recorder" }
func (h *qosDropRecorderHook) Provides(b byte) bool { return b == OnQosDropped }
func (h *qosDropRecorderHook) OnQosDropped(_ *Client, pk packets.Packet) {
	h.mu.Lock()
	h.dropped = append(h.dropped, pk.PacketID)
	h.mu.Unlock()
}

func (h *qosDropRecorderHook) droppedIDs() []uint16 {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]uint16, len(h.dropped))
	copy(out, h.dropped)
	return out
}

func TestReceiveMaximumQueuedExpiredPacketDroppedAndTopicAliasSafe(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.MaximumMessageExpiryInterval = 86400
	dropHook := &qosDropRecorderHook{}
	require.NoError(t, s.AddHook(dropHook, nil))

	counter := new(writeCounter)
	cl, r, w := newTestClientCounted(counter)
	cl.ID = "recv-max-alias-cl"
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.ReceiveMaximum = 1
	cl.Properties.Props.TopicAliasMaximum = 5
	cl.State.TopicAliases.Outbound = NewOutboundTopicAliases(5)
	cl.State.Inflight.ResetSendQuota(1)
	s.Clients.Add(cl)

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	now := time.Now().Unix()

	// Packet 1 on "other/topic" consumes the single ReceiveMaximum=1 send slot.
	pk1Out, err := s.publishToClient(cl, packets.Subscription{Filter: "other/topic", Qos: 1}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   "other/topic",
		Payload:     []byte("slot-holder"),
		Created:     now,
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.NoError(t, err)
	require.True(t, waitForWrites(counter, 1))

	// Packet 2 on "sensor/temp" is queued waiting for quota, and has ALREADY expired
	// (or expires before quota frees). It must preserve Expiry (not -1) and NOT
	// establish an outbound Topic Alias on the client!
	pk2Out, err := s.publishToClient(cl, packets.Subscription{Filter: "sensor/temp", Qos: 1}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   "sensor/temp",
		Payload:     []byte("expired-first"),
		Created:     now - 2,
		Expiry:      now, // expired!
		Properties:  packets.Properties{MessageExpiryInterval: 2},
	})
	require.NoError(t, err)
	require.True(t, pk2Out.Mods.Immediate)
	require.Equal(t, now, pk2Out.Expiry, "queued packet must preserve absolute Expiry instead of -1")

	// Packet 3 on the SAME "sensor/temp" is queued behind Packet 2 and is valid.
	pk3Out, err := s.publishToClient(cl, packets.Subscription{Filter: "sensor/temp", Qos: 1}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   "sensor/temp",
		Payload:     []byte("valid-second"),
		Created:     now,
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.NoError(t, err)

	// Packet 4 on the SAME "sensor/temp" is queued behind Packet 3 and is valid.
	pk4Out, err := s.publishToClient(cl, packets.Subscription{Filter: "sensor/temp", Qos: 1}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   "sensor/temp",
		Payload:     []byte("valid-third"),
		Created:     now,
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.NoError(t, err)

	// Client ACKs Packet 1 -> quota frees -> Packet 2 must be dropped (expired)
	// without consuming quota, and Packet 3 must be sent immediately with FULL TopicName + TopicAlias!
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Puback},
		PacketID:    pk1Out.PacketID,
	}))
	require.True(t, waitForWrites(counter, 2))
	require.Contains(t, dropHook.droppedIDs(), pk2Out.PacketID)
	_, stillHasPk2 := cl.State.Inflight.Get(pk2Out.PacketID)
	require.False(t, stillHasPk2)

	// Packet 3 must remain in Inflight (with Immediate cleared) while awaiting PUBACK,
	// holding Receive Maximum=1 so Packet 4 is not sent until real PUBACK arrives.
	storedPk3, hasPk3 := cl.State.Inflight.Get(pk3Out.PacketID)
	require.True(t, hasPk3)
	require.False(t, storedPk3.Mods.Immediate)
	require.Equal(t, int32(0), atomic.LoadInt32(&cl.State.Inflight.sendQuota))

	// Client sends real PUBACK for Packet 3 -> quota frees -> Packet 4 is sent with alias-only (TopicName=="")!
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Puback},
		PacketID:    pk3Out.PacketID,
	}))
	require.True(t, waitForWrites(counter, 3))
	_, hasPk3 = cl.State.Inflight.Get(pk3Out.PacketID)
	require.False(t, hasPk3)
	storedPk4, hasPk4 := cl.State.Inflight.Get(pk4Out.PacketID)
	require.True(t, hasPk4)
	require.False(t, storedPk4.Mods.Immediate)
	require.Equal(t, int32(0), atomic.LoadInt32(&cl.State.Inflight.sendQuota))

	// Client sends real PUBACK for Packet 4 -> inflight empties and sendQuota returns to 1.
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Puback},
		PacketID:    pk4Out.PacketID,
	}))
	require.Equal(t, 0, cl.State.Inflight.Len())
	require.Equal(t, int64(0), atomic.LoadInt64(&s.Info.Inflight))
	require.Equal(t, int32(1), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	_ = w.Close()

	// Decode all wire packets (skip Pingresp).
	raw := <-recv
	r2 := bytes.NewReader(raw)
	var pubs []packets.Packet
	for r2.Len() > 0 {
		var fh packets.FixedHeader
		b, err := r2.ReadByte()
		require.NoError(t, err)
		require.NoError(t, fh.Decode(b))
		remLen, _, err := packets.DecodeLength(r2)
		require.NoError(t, err)
		body := make([]byte, remLen)
		_, err = io.ReadFull(r2, body)
		require.NoError(t, err)
		if fh.Type != packets.Publish {
			continue
		}
		pk := packets.Packet{FixedHeader: fh, ProtocolVersion: 5}
		require.NoError(t, pk.PublishDecode(body))
		pubs = append(pubs, pk)
	}

	require.Len(t, pubs, 3, "expected pk1, pk3, pk4 (expired pk2 dropped)")
	require.Equal(t, "slot-holder", string(pubs[0].Payload))
	require.Equal(t, "other/topic", pubs[0].TopicName)

	// Packet 3 MUST carry full TopicName + TopicAlias because expired Packet 2 never established the alias!
	require.Equal(t, "valid-second", string(pubs[1].Payload))
	require.Equal(t, "sensor/temp", pubs[1].TopicName)
	require.Greater(t, pubs[1].Properties.TopicAlias, uint16(0))
	require.Greater(t, pubs[1].Properties.MessageExpiryInterval, uint32(0))
	require.Equal(t, pk3Out.PacketID, pubs[1].PacketID)

	// Packet 4 now reuses the established alias with empty TopicName.
	require.Equal(t, "valid-third", string(pubs[2].Payload))
	require.Empty(t, pubs[2].TopicName)
	require.Equal(t, pubs[1].Properties.TopicAlias, pubs[2].Properties.TopicAlias)
}

func TestTopicAliasDroppedFirstPublishInWritePacketDoesNotCorruptNext(t *testing.T) {
	cl, r, w := newTestClient()
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.TopicAliasMaximum = 5
	cl.State.TopicAliases.Outbound = NewOutboundTopicAliases(5)

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	now := time.Now().Unix()
	// First packet on "devices/d1" expires before WritePacket encodes it -> dropped!
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("expired"),
		Expiry:      now,
		Properties:  packets.Properties{MessageExpiryInterval: 10},
	}))

	// Second packet on "devices/d1" MUST carry full TopicName + alias!
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("alive-1"),
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	}))

	// Third packet on "devices/d1" may now omit TopicName using established alias!
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("alive-2"),
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	}))
	_ = w.Close()

	pubs := decodeAllPackets(t, <-recv, 5)
	require.Len(t, pubs, 2)
	require.Equal(t, "devices/d1", pubs[0].TopicName)
	require.Equal(t, "alive-1", string(pubs[0].Payload))
	require.Equal(t, uint16(1), pubs[0].Properties.TopicAlias)

	require.Empty(t, pubs[1].TopicName)
	require.Equal(t, "alive-2", string(pubs[1].Payload))
	require.Equal(t, uint16(1), pubs[1].Properties.TopicAlias)
}

func TestReceiveMaximumQueuedQoS2HandshakeAndNextDelivery(t *testing.T) {
	s := newServer()
	counter := new(writeCounter)
	cl, r, w := newTestClientCounted(counter)
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.ReceiveMaximum = 1
	cl.Properties.Props.TopicAliasMaximum = 10
	cl.State.TopicAliases.Outbound = NewOutboundTopicAliases(10)
	cl.State.Inflight.ResetSendQuota(1)
	cl.State.Inflight.ResetReceiveQuota(10)
	defer cl.Stop(nil)

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	now := time.Now().Unix()
	// Packet 1 occupies the single Receive Maximum=1 slot.
	pk1Out, err := s.publishToClient(cl, packets.Subscription{Filter: "ctrl/cmd", Qos: 1}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   "ctrl/cmd",
		Payload:     []byte("slot-holder"),
		Created:     now,
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.NoError(t, err)
	require.True(t, waitForWrites(counter, 1))

	// Packet 2 (QoS 2) and Packet 3 (QoS 2) on same topic queue behind Packet 1.
	pk2Out, err := s.publishToClient(cl, packets.Subscription{Filter: "qos2/topic", Qos: 2}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2},
		TopicName:   "qos2/topic",
		Payload:     []byte("qos2-first"),
		Created:     now,
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.NoError(t, err)
	require.True(t, pk2Out.Mods.Immediate)

	pk3Out, err := s.publishToClient(cl, packets.Subscription{Filter: "qos2/topic", Qos: 2}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2},
		TopicName:   "qos2/topic",
		Payload:     []byte("qos2-second"),
		Created:     now,
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.NoError(t, err)
	require.True(t, pk3Out.Mods.Immediate)

	// PUBACK for Packet 1 -> server sends Packet 2 (QoS 2), keeping it in Inflight.
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Puback},
		PacketID:    pk1Out.PacketID,
	}))
	require.True(t, waitForWrites(counter, 2))
	stored2, ok := cl.State.Inflight.Get(pk2Out.PacketID)
	require.True(t, ok, "sent queued QoS 2 PUBLISH must remain in Inflight for PUBREC")
	require.False(t, stored2.Mods.Immediate)
	require.Equal(t, int32(0), atomic.LoadInt32(&cl.State.Inflight.sendQuota))

	// PUBREC for Packet 2 -> server finds inflight record and sends PUBREL(CodeSuccess),
	// without releasing sendQuota yet (Packet 3 must NOT be sent before PUBCOMP).
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Pubrec},
		PacketID:    pk2Out.PacketID,
		ReasonCode:  packets.CodeSuccess.Code,
	}))
	require.True(t, waitForWrites(counter, 3))
	require.Equal(t, int32(0), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	storedRel2, ok := cl.State.Inflight.Get(pk2Out.PacketID)
	require.True(t, ok)
	require.Equal(t, packets.Pubrel, storedRel2.FixedHeader.Type)

	// PUBCOMP for Packet 2 -> completes QoS 2, restores quota, and immediately sends Packet 3!
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Pubcomp},
		PacketID:    pk2Out.PacketID,
		ReasonCode:  packets.CodeSuccess.Code,
	}))
	require.True(t, waitForWrites(counter, 4))
	_, ok = cl.State.Inflight.Get(pk2Out.PacketID)
	require.False(t, ok)
	stored3, ok := cl.State.Inflight.Get(pk3Out.PacketID)
	require.True(t, ok)
	require.False(t, stored3.Mods.Immediate)
	require.Equal(t, int32(0), atomic.LoadInt32(&cl.State.Inflight.sendQuota))

	// Complete Packet 3 QoS 2 handshake (PUBREC -> PUBREL -> PUBCOMP).
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Pubrec},
		PacketID:    pk3Out.PacketID,
		ReasonCode:  packets.CodeSuccess.Code,
	}))
	require.True(t, waitForWrites(counter, 5))
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Pubcomp},
		PacketID:    pk3Out.PacketID,
		ReasonCode:  packets.CodeSuccess.Code,
	}))
	require.Equal(t, 0, cl.State.Inflight.Len())
	require.Equal(t, int64(0), atomic.LoadInt64(&s.Info.Inflight))
	require.Equal(t, int32(1), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	_ = w.Close()

	// Verify wire sequence: PUBLISH(pk1), PUBLISH(pk2), PUBREL(pk2, Success), PUBLISH(pk3, alias-only), PUBREL(pk3, Success).
	raw := <-recv
	r2 := bytes.NewReader(raw)
	var wirePks []packets.Packet
	for r2.Len() > 0 {
		var fh packets.FixedHeader
		b, err := r2.ReadByte()
		require.NoError(t, err)
		require.NoError(t, fh.Decode(b))
		remLen, _, err := packets.DecodeLength(r2)
		require.NoError(t, err)
		body := make([]byte, remLen)
		_, err = io.ReadFull(r2, body)
		require.NoError(t, err)
		pk := packets.Packet{FixedHeader: fh, ProtocolVersion: 5}
		switch fh.Type {
		case packets.Publish:
			require.NoError(t, pk.PublishDecode(body))
		case packets.Pubrel:
			require.NoError(t, pk.PubrelDecode(body))
		default:
			t.Fatalf("unexpected wire packet type %d", fh.Type)
		}
		wirePks = append(wirePks, pk)
	}
	require.Len(t, wirePks, 5)
	require.Equal(t, packets.Publish, wirePks[0].FixedHeader.Type)
	require.Equal(t, "slot-holder", string(wirePks[0].Payload))

	require.Equal(t, packets.Publish, wirePks[1].FixedHeader.Type)
	require.Equal(t, byte(2), wirePks[1].FixedHeader.Qos)
	require.Equal(t, pk2Out.PacketID, wirePks[1].PacketID)
	require.Equal(t, "qos2/topic", wirePks[1].TopicName)
	require.Greater(t, wirePks[1].Properties.TopicAlias, uint16(0))

	require.Equal(t, packets.Pubrel, wirePks[2].FixedHeader.Type)
	require.Equal(t, pk2Out.PacketID, wirePks[2].PacketID)
	require.Equal(t, packets.CodeSuccess.Code, wirePks[2].ReasonCode)

	require.Equal(t, packets.Publish, wirePks[3].FixedHeader.Type)
	require.Equal(t, byte(2), wirePks[3].FixedHeader.Qos)
	require.Equal(t, pk3Out.PacketID, wirePks[3].PacketID)
	require.Empty(t, wirePks[3].TopicName)
	require.Equal(t, wirePks[1].Properties.TopicAlias, wirePks[3].Properties.TopicAlias)

	require.Equal(t, packets.Pubrel, wirePks[4].FixedHeader.Type)
	require.Equal(t, pk3Out.PacketID, wirePks[4].PacketID)
	require.Equal(t, packets.CodeSuccess.Code, wirePks[4].ReasonCode)
}

func TestQueuedWriteErrorsDoNotSpin(t *testing.T) {
	t.Run("maximum_packet_size_drops_oversized_and_delivers_next", func(t *testing.T) {
		s := newServer()
		dropHook := &qosDropRecorderHook{}
		require.NoError(t, s.AddHook(dropHook, nil))

		cl, r, w := newTestClient()
		cl.Properties.ProtocolVersion = 5
		cl.Properties.Props.ReceiveMaximum = 1
		cl.Properties.Props.MaximumPacketSize = 24
		cl.State.Inflight.ResetSendQuota(1)

		recv := make(chan []byte, 1)
		go func() {
			buf, err := io.ReadAll(r)
			require.NoError(t, err)
			recv <- buf
		}()

		now := time.Now().Unix()
		oversized := packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
			PacketID:    10,
			TopicName:   "a/b",
			Payload:     bytes.Repeat([]byte("x"), 64),
			Created:     now,
			Mods:        packets.Mods{Immediate: true},
		}
		small := packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
			PacketID:    11,
			TopicName:   "a/b",
			Payload:     []byte("ok"),
			Created:     now,
			Mods:        packets.Mods{Immediate: true},
		}
		cl.State.Inflight.Set(oversized)
		cl.State.Inflight.Set(small)
		atomic.StoreInt64(&s.Info.Inflight, 2)

		done := make(chan error, 1)
		go func() {
			done <- s.processPacket(cl, *packets.TPacketData[packets.Publish].Get(packets.TPublishBasic).Packet)
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(500 * time.Millisecond):
			t.Fatal("processPacket spun on oversized queued packet")
		}
		_ = w.Close()

		require.Contains(t, dropHook.droppedIDs(), uint16(10))
		_, stillOversized := cl.State.Inflight.Get(10)
		require.False(t, stillOversized)
		storedSmall, hasSmall := cl.State.Inflight.Get(11)
		require.True(t, hasSmall)
		require.False(t, storedSmall.Mods.Immediate)
		require.Equal(t, int64(1), atomic.LoadInt64(&s.Info.Inflight))
		require.Equal(t, int32(0), atomic.LoadInt32(&cl.State.Inflight.sendQuota))

		pubs := decodeAllPackets(t, <-recv, 5)
		require.Len(t, pubs, 1)
		require.Equal(t, uint16(11), pubs[0].PacketID)
		require.Equal(t, "ok", string(pubs[0].Payload))
	})

	t.Run("conn_write_error_returns_promptly_and_preserves_inflight", func(t *testing.T) {
		s := newServer()
		cl, r, w := newTestClient()
		_ = r.Close()
		_ = w.Close()
		cl.State.Inflight.ResetSendQuota(1)

		next := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1).Packet
		next.Mods.Immediate = true
		cl.State.Inflight.Set(next)
		atomic.StoreInt64(&s.Info.Inflight, 1)

		done := make(chan error, 1)
		go func() {
			done <- s.processPacket(cl, *packets.TPacketData[packets.Publish].Get(packets.TPublishBasic).Packet)
		}()

		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(500 * time.Millisecond):
			t.Fatal("processPacket spun on connection write error")
		}

		stored, ok := cl.State.Inflight.Get(next.PacketID)
		require.True(t, ok, "unsent packet should remain in Inflight after write error")
		require.True(t, stored.Mods.Immediate)
		require.Equal(t, int32(1), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	})

	t.Run("nil_conn_breaks_without_spinning", func(t *testing.T) {
		s := newServer()
		cl, _, _ := newTestClient()
		cl.Net.Conn = nil
		cl.State.Inflight.ResetSendQuota(1)

		next := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1).Packet
		next.Mods.Immediate = true
		cl.State.Inflight.Set(next)

		done := make(chan error, 1)
		go func() {
			done <- s.processPacket(cl, *packets.TPacketData[packets.Publish].Get(packets.TPublishBasic).Packet)
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(500 * time.Millisecond):
			t.Fatal("processPacket spun on nil conn")
		}
		require.Equal(t, int32(1), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	})
}
