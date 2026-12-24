// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2023 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package mqtt

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wind-c/comqtt/v2/mqtt/packets"
)

type topicAliasCaptureHook struct {
	HookBase
	pk packets.Packet
}

func (h *topicAliasCaptureHook) ID() string { return "topic-alias-capture" }
func (h *topicAliasCaptureHook) Provides(b byte) bool {
	return b == OnQosPublish
}
func (h *topicAliasCaptureHook) OnQosPublish(cl *Client, pk packets.Packet, sent int64, resends int) {
	h.pk = pk
}

// TestPublishToClientInflightKeepsFullTopicWhenTopicAliasUsed verifies that the
// packet queued in inflight always retains the full topic name and carries no
// Topic Alias, even when the wire copy is alias-compressed for the current
// connection. Topic Alias mappings are connection-scoped [MQTT-3.3.2-7]; a
// resumed session may be resent on a connection with Topic Alias Maximum = 0
// [MQTT-3.1.2-27], which must receive the full topic name rather than a stale
// alias with an empty topic.
func TestPublishToClientInflightKeepsFullTopicWhenTopicAliasUsed(t *testing.T) {
	s := newServer()
	cl, _, _ := newTestClient()
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.TopicAliasMaximum = 5
	cl.Net.Conn = nil // offline: packet is queued in inflight, not written to the wire

	pkx := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1Mqtt5).Packet
	topic := pkx.TopicName
	require.NotEmpty(t, topic)

	// Offline publishes must stay canonical, with no outbound alias registered
	// for a connection on which nothing was sent.
	sub := packets.Subscription{Filter: topic, Qos: 1}
	out1, err := s.publishToClient(cl, sub, pkx)
	require.ErrorIs(t, err, packets.CodeDisconnect)
	require.Equal(t, topic, out1.TopicName)
	require.Zero(t, out1.Properties.TopicAlias)
	require.False(t, out1.Properties.TopicAliasFlag)
	out2, err := s.publishToClient(cl, sub, pkx)
	require.ErrorIs(t, err, packets.CodeDisconnect)
	require.Equal(t, topic, out2.TopicName)
	require.Zero(t, out2.Properties.TopicAlias)
	require.False(t, out2.Properties.TopicAliasFlag)

	require.Equal(t, 2, cl.State.Inflight.Len())
	for _, p := range cl.State.Inflight.GetAll(false) {
		require.Equal(t, topic, p.TopicName, "inflight packet must retain the full topic name")
		require.Equal(t, uint16(0), p.Properties.TopicAlias, "inflight packet must not carry a Topic Alias")
		require.False(t, p.Properties.TopicAliasFlag, "inflight packet must not set TopicAliasFlag")
	}

	alias, exists := cl.State.TopicAliases.Outbound.Set(topic)
	require.False(t, exists, "offline queued publish must not establish an alias")
	require.Equal(t, uint16(1), alias)
}

// TestPublishToClientQueuedTopicAliasNotRegistered covers a PUBLISH queued
// behind an exhausted send quota: it is sent later as canonical full-topic
// packet, so the alias must not be registered until the first live wire send.
func TestPublishToClientQueuedTopicAliasNotRegistered(t *testing.T) {
	s := newServer()
	counter := new(writeCounter)
	cl, r, w := newTestClientCounted(counter)
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.TopicAliasMaximum = 5
	cl.State.Inflight.ResetSendQuota(1)
	cl.State.Inflight.DecreaseSendQuota()
	s.Clients.Add(cl)

	recv := make(chan []byte, 1)
	go func() {
		buf, _ := io.ReadAll(r)
		recv <- buf
	}()

	pkx := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1Mqtt5).Packet
	topic := pkx.TopicName
	sub := packets.Subscription{Filter: topic, Qos: 1}

	out1, err := s.publishToClient(cl, sub, pkx)
	require.NoError(t, err)
	require.Equal(t, topic, out1.TopicName)
	require.Zero(t, out1.Properties.TopicAlias)
	require.False(t, out1.Properties.TopicAliasFlag)
	require.Equal(t, int64(-1), out1.Expiry)

	stored, ok := cl.State.Inflight.getOutbound(out1.PacketID)
	require.True(t, ok)
	require.Equal(t, topic, stored.TopicName)
	require.Zero(t, stored.Properties.TopicAlias)
	require.False(t, stored.Properties.TopicAliasFlag)
	cl.State.TopicAliases.Outbound.RLock()
	_, aliased := cl.State.TopicAliases.Outbound.internal[topic]
	cl.State.TopicAliases.Outbound.RUnlock()
	require.False(t, aliased, "queued publish must not register an outbound alias")

	// Free a quota slot and drain the queued canonical packet.
	cl.State.Inflight.IncreaseSendQuota()
	require.NoError(t, s.processPacket(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Pingreq},
	}))
	cl.State.Inflight.IncreaseSendQuota()

	out2, err := s.publishToClient(cl, sub, pkx)
	require.NoError(t, err)
	require.Equal(t, topic, out2.TopicName)
	require.Zero(t, out2.Properties.TopicAlias)
	require.True(t, waitForWrites(counter, 3))
	_ = w.Close()

	pubs := decodePublishPackets(t, <-recv)
	require.Len(t, pubs, 2)
	require.Equal(t, topic, pubs[0].TopicName, "first live alias send must include the full topic")
	require.Equal(t, uint16(1), pubs[0].Properties.TopicAlias)
	require.Empty(t, pubs[1].TopicName, "second publish may use the established alias only")
	require.Equal(t, uint16(1), pubs[1].Properties.TopicAlias)
}

// TestPublishToClientHookReceivesCanonicalPacket ensures storage hooks receive
// the canonical inflight packet, not the alias-compressed wire copy.
func TestPublishToClientHookReceivesCanonicalPacket(t *testing.T) {
	s := newServer()
	hook := new(topicAliasCaptureHook)
	require.NoError(t, s.AddHook(hook, nil))

	counter := new(writeCounter)
	cl, r, w := newTestClientCounted(counter)
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.TopicAliasMaximum = 5
	s.Clients.Add(cl)

	var wire []byte
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		wire, _ = io.ReadAll(r)
	}()

	pkx := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos1Mqtt5).Packet
	topic := pkx.TopicName
	out, err := s.publishToClient(cl, packets.Subscription{Filter: topic, Qos: 1}, pkx)
	require.NoError(t, err)
	require.True(t, waitForWrites(counter, 1))
	_ = w.Close()
	<-readDone

	// The returned canonical packet is not alias-compressed...
	require.Equal(t, topic, out.TopicName)
	require.Zero(t, out.Properties.TopicAlias)
	require.False(t, out.Properties.TopicAliasFlag)
	// ...while the wire copy uses the alias optimization.
	pubs := decodePublishPackets(t, wire)
	require.Len(t, pubs, 1)
	require.Equal(t, topic, pubs[0].TopicName)
	require.Equal(t, uint16(1), pubs[0].Properties.TopicAlias)
	require.True(t, pubs[0].Properties.TopicAliasFlag)
	// The hook receives the canonical full-topic packet without alias.
	require.Equal(t, topic, hook.pk.TopicName)
	require.Zero(t, hook.pk.Properties.TopicAlias)
	require.False(t, hook.pk.Properties.TopicAliasFlag)
}
