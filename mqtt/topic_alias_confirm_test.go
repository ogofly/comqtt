// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 wind

package mqtt

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wind-c/comqtt/v2/mqtt/packets"
)

func decodePublishPackets(t *testing.T, raw []byte) []packets.Packet {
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
		if fh.Type != packets.Publish {
			continue
		}
		pk := packets.Packet{FixedHeader: fh, ProtocolVersion: 5}
		require.NoError(t, pk.PublishDecode(body))
		out = append(out, pk)
	}
	return out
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
	// The first packet expires before encoding, so it never reaches the wire.
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("expired"),
		Expiry:      now,
		Properties:  packets.Properties{MessageExpiryInterval: 10},
	}))

	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("alive-1"),
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	}))
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("alive-2"),
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	}))
	_ = w.Close()

	pubs := decodePublishPackets(t, <-recv)
	require.Len(t, pubs, 2)
	require.Equal(t, "devices/d1", pubs[0].TopicName, "first on-wire publish must teach the alias with the full topic")
	require.Equal(t, "alive-1", string(pubs[0].Payload))
	require.Equal(t, uint16(1), pubs[0].Properties.TopicAlias)

	require.Empty(t, pubs[1].TopicName, "later publish may use the established alias only")
	require.Equal(t, "alive-2", string(pubs[1].Payload))
	require.Equal(t, uint16(1), pubs[1].Properties.TopicAlias)
}

func TestTopicAliasOversizedFirstPublishDoesNotCorruptNext(t *testing.T) {
	cl, r, w := newTestClient()
	cl.Properties.ProtocolVersion = 5
	cl.Properties.Props.TopicAliasMaximum = 5
	cl.Properties.Props.MaximumPacketSize = 30
	cl.State.TopicAliases.Outbound = NewOutboundTopicAliases(5)

	recv := make(chan []byte, 1)
	go func() {
		buf, err := io.ReadAll(r)
		require.NoError(t, err)
		recv <- buf
	}()

	now := time.Now().Unix()
	err := cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     bytes.Repeat([]byte("x"), 100),
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	})
	require.ErrorIs(t, err, packets.ErrPacketTooLarge)

	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 0},
		TopicName:   "devices/d1",
		Payload:     []byte("ok"),
		Expiry:      now + 60,
		Properties:  packets.Properties{MessageExpiryInterval: 60},
	}))
	_ = w.Close()

	pubs := decodePublishPackets(t, <-recv)
	require.Len(t, pubs, 1)
	require.Equal(t, "devices/d1", pubs[0].TopicName, "next publish must teach the alias with the full topic")
	require.Equal(t, "ok", string(pubs[0].Payload))
	require.Equal(t, uint16(1), pubs[0].Properties.TopicAlias)
}
