// SPDX-License-Identifier: MIT

package mqtt_test

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	mqtt "github.com/wind-c/comqtt/v2/mqtt"
	"github.com/wind-c/comqtt/v2/mqtt/hooks/storage"
	"github.com/wind-c/comqtt/v2/mqtt/hooks/storage/badger"
	"github.com/wind-c/comqtt/v2/mqtt/hooks/storage/bolt"
	"github.com/wind-c/comqtt/v2/mqtt/packets"
)

type pauseOnRetainedExpiredHook struct {
	mqtt.HookBase
	topic   string
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (h *pauseOnRetainedExpiredHook) ID() string          { return "test-pause-retained-expired" }
func (h *pauseOnRetainedExpiredHook) Provides(b byte) bool { return b == mqtt.OnRetainedExpired }
func (h *pauseOnRetainedExpiredHook) OnRetainedExpired(topic string) {
	if topic == h.topic {
		h.once.Do(func() {
			close(h.entered)
			<-h.resume
		})
	}
}

func TestRetainedExpiryPersistenceDoesNotDeleteConcurrentNewBadgerAndReopen(t *testing.T) {
	const topic = "persist/retained-expiry-race"
	dir := t.TempDir()

	svr := mqtt.New(&mqtt.Options{InlineClient: true})
	var resume sync.Once
	pause := &pauseOnRetainedExpiredHook{
		topic:   topic,
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	defer resume.Do(func() { close(pause.resume) })
	require.NoError(t, svr.AddHook(pause, nil))

	store := new(badger.Hook)
	require.NoError(t, svr.AddHook(store, &badger.Options{Path: dir}))
	require.NoError(t, svr.Serve())

	now := time.Now().Unix()
	svr.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   topic,
		Payload:     []byte("old"),
		Created:     now - 2,
		Expiry:      now - 1,
	})

	select {
	case <-pause.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("expiry ticker did not reach paused hook")
	}

	require.NoError(t, svr.Publish(topic, []byte("new"), true, 0))

	stored, err := store.StoredRetainedMessages()
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.Equal(t, "new", string(stored[0].Payload))

	resume.Do(func() { close(pause.resume) })
	time.Sleep(100 * time.Millisecond)

	retained, exists := svr.Topics.Retained.Get(topic)
	require.True(t, exists)
	require.Equal(t, "new", string(retained.Payload))

	stored, err = store.StoredRetainedMessages()
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.Equal(t, "new", string(stored[0].Payload))

	require.NoError(t, svr.Close())

	// Reopen Badger in a fresh broker and verify the new value is still replayed.
	svr2 := mqtt.New(&mqtt.Options{InlineClient: true})
	defer func() { _ = svr2.Close() }()
	store2 := new(badger.Hook)
	require.NoError(t, svr2.AddHook(store2, &badger.Options{Path: dir}))
	require.NoError(t, svr2.Serve())

	var replayed []string
	require.NoError(t, svr2.Subscribe(topic, 1, func(_ *mqtt.Client, _ packets.Subscription, pk packets.Packet) {
		replayed = append(replayed, string(pk.Payload))
	}))
	require.Equal(t, []string{"new"}, replayed)
}

func TestRetainedExpiryPersistenceDoesNotDeleteConcurrentNewBolt(t *testing.T) {
	const topic = "persist/bolt-retained-expiry-race"
	dbPath := filepath.Join(t.TempDir(), "bolt.db")

	svr := mqtt.New(&mqtt.Options{InlineClient: true})
	var resume sync.Once
	pause := &pauseOnRetainedExpiredHook{
		topic:   topic,
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	defer func() { _ = svr.Close() }()
	defer resume.Do(func() { close(pause.resume) })
	require.NoError(t, svr.AddHook(pause, nil))

	store := new(bolt.Hook)
	require.NoError(t, svr.AddHook(store, &bolt.Options{Path: dbPath}))
	require.NoError(t, svr.Serve())

	now := time.Now().Unix()
	svr.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   topic,
		Payload:     []byte("old-bolt"),
		Created:     now - 2,
		Expiry:      now - 1,
	})

	select {
	case <-pause.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("expiry ticker did not reach paused hook")
	}

	require.NoError(t, svr.Publish(topic, []byte("new-bolt"), true, 0))
	resume.Do(func() { close(pause.resume) })
	time.Sleep(100 * time.Millisecond)

	stored, err := store.StoredRetainedMessages()
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.Equal(t, "new-bolt", string(stored[0].Payload))
}

func TestInlineSubscribeSkipsExpiredAndReplaysValidRetained(t *testing.T) {
	svr := mqtt.New(&mqtt.Options{InlineClient: true})
	now := time.Now().Unix()

	svr.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   "inline/expired-boundary",
		Payload:     []byte("expired"),
		Created:     now - 1,
		Expiry:      now,
	})
	svr.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   "inline/expired-prop",
		Payload:     []byte("expired-prop"),
		Created:     now - 5,
		Properties:  packets.Properties{MessageExpiryInterval: 5},
	})
	svr.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   "inline/valid",
		Payload:     []byte("alive"),
		Created:     now,
		Expiry:      now + 60,
	})

	got := map[string]string{}
	require.NoError(t, svr.Subscribe("inline/#", 1, func(_ *mqtt.Client, _ packets.Subscription, pk packets.Packet) {
		got[pk.TopicName] = string(pk.Payload)
	}))
	require.Equal(t, map[string]string{"inline/valid": "alive"}, got)
}

func TestStorageRetainedGuardRejectsStaleVersionAndShardsTopics(t *testing.T) {
	var g storage.RetainedGuard
	var applied []uint64
	g.Run("t/a", 2, func() { applied = append(applied, 2) })
	g.Run("t/a", 1, func() { applied = append(applied, 1) }) // stale -> skipped
	g.Run("t/a", 3, func() { applied = append(applied, 3) })
	require.Equal(t, []uint64{2, 3}, applied)
	require.Equal(t, 1, g.Len())

	// Pruning with an older version must NOT delete a newer watermark (3).
	g.Prune("t/a", 2)
	require.Equal(t, 1, g.Len())

	// Pruning with the settled final version reclaims the entry.
	g.Prune("t/a", 3)
	require.Zero(t, g.Len())
}

func TestRetainedVersionStateBoundedAfterRepeatedWriteAndDelete(t *testing.T) {
	svr := mqtt.New(&mqtt.Options{InlineClient: true})
	defer func() { _ = svr.Close() }()

	store := new(badger.Hook)
	require.NoError(t, svr.AddHook(store, &badger.Options{Path: t.TempDir()}))
	require.NoError(t, svr.Serve())

	// Repeatedly publish and clear 200 distinct topics.
	for i := 0; i < 200; i++ {
		topic := fmt.Sprintf("ephemeral/topic/%d", i)
		require.NoError(t, svr.Publish(topic, []byte("val"), true, 0))
		require.NoError(t, svr.Publish(topic, nil, true, 0))
	}

	require.Zero(t, svr.Topics.RetainedGenLen(), "TopicsIndex retained generation map must reclaim to 0 at quiescence")
	require.Zero(t, store.RetainedGuardLen(), "storage RetainedGuard watermarks must reclaim to 0 at quiescence")
}

func TestRetainedVersionStateReclaimsAfterConcurrentExpirySettles(t *testing.T) {
	const topic = "bounded/expiry-race"
	svr := mqtt.New(&mqtt.Options{InlineClient: true})
	var resume sync.Once
	pause := &pauseOnRetainedExpiredHook{
		topic:   topic,
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
	defer func() { _ = svr.Close() }()
	defer resume.Do(func() { close(pause.resume) })
	require.NoError(t, svr.AddHook(pause, nil))

	store := new(badger.Hook)
	require.NoError(t, svr.AddHook(store, &badger.Options{Path: t.TempDir()}))
	require.NoError(t, svr.Serve())

	now := time.Now().Unix()
	svr.Topics.RetainMessage(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true},
		TopicName:   topic,
		Payload:     []byte("old"),
		Created:     now - 2,
		Expiry:      now - 1,
	})

	select {
	case <-pause.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("expiry ticker did not reach paused hook")
	}

	// Write fresh value while old expiry hook is still in-flight: watermark MUST stay pinned!
	require.NoError(t, svr.Publish(topic, []byte("new"), true, 0))
	require.Equal(t, 1, svr.Topics.RetainedGenLen())
	require.Equal(t, 1, store.RetainedGuardLen())

	// Resume old expiry hook: late delete must be rejected, and once settled both maps drop to 0!
	resume.Do(func() { close(pause.resume) })
	require.Eventually(t, func() bool {
		return svr.Topics.RetainedGenLen() == 0 && store.RetainedGuardLen() == 0
	}, 2*time.Second, 10*time.Millisecond)

	stored, err := store.StoredRetainedMessages()
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.Equal(t, "new", string(stored[0].Payload))
}
