package tailnet_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tailscale/wireguard-go/tun/tuntest"
	"tailscale.com/net/packet"
	"tailscale.com/tailcfg"
	"tailscale.com/types/ipproto"

	"github.com/coder/coder/v2/tailnet"
	"github.com/coder/coder/v2/tailnet/tailnettest"
	"github.com/coder/coder/v2/testutil"
)

func TestConn_PeerTrafficGate(t *testing.T) {
	t.Parallel()

	derpMap, _ := tailnettest.RunDERPAndSTUN(t)

	for _, tt := range []struct {
		name           string
		blockEndpoints bool
		wantDirect     bool
	}{
		{name: "Direct", wantDirect: true},
		{name: "DERP", blockEndpoints: true},
	} {
		t.Run("Nil"+tt.name, func(t *testing.T) {
			t.Parallel()

			source, _, destination, destinationIP := newPeerTrafficPair(
				t, derpMap, tt.blockEndpoints, nil, nil,
			)
			requirePeerPath(t, source, destinationIP, tt.wantDirect)
			requirePeerTCPExchange(t, source, destination, destinationIP)
		})
	}

	t.Run("DecryptedInboundDenial", func(t *testing.T) {
		t.Parallel()

		inbound := make(chan tailnet.PeerTraffic, 1)
		gate := func(traffic tailnet.PeerTraffic) bool {
			if traffic.Direction != tailnet.PeerTrafficInbound || traffic.Protocol != ipproto.TCP {
				return true
			}
			select {
			case inbound <- traffic:
			default:
			}
			return false
		}
		source, sourceIP, destination, destinationIP := newPeerTrafficPair(
			t, derpMap, false, nil, gate,
		)
		listener := listenPeerTCP(t, destination)
		dialCtx, cancelDial := context.WithCancel(context.Background())
		defer cancelDial()
		dialed := make(chan peerAccept, 1)
		go func() {
			conn, err := source.DialContextTCP(
				dialCtx,
				netip.AddrPortFrom(destinationIP, peerTrafficPort),
			)
			dialed <- peerAccept{conn: conn, err: err}
		}()
		eventsCtx := testutil.Context(t, testutil.WaitShort)
		traffic := testutil.TryReceive(eventsCtx, t, inbound)
		require.Equal(t, sourceIP, traffic.Source.Addr())
		require.Equal(t, destinationIP, traffic.Destination.Addr())
		require.Equal(t, uint16(peerTrafficPort), traffic.Destination.Port())
		cancelDial()
		result := testutil.TryReceive(eventsCtx, t, dialed)
		require.Error(t, result.err)
		require.Nil(t, result.conn)
		require.NoError(t, listener.Close())
	})

	t.Run("InjectedNetstackReplyDenial", func(t *testing.T) {
		t.Parallel()

		inbound := make(chan tailnet.PeerTraffic, 1)
		outbound := make(chan tailnet.PeerTraffic, 1)
		gate := func(traffic tailnet.PeerTraffic) bool {
			if traffic.Protocol != ipproto.TCP {
				return true
			}
			switch traffic.Direction {
			case tailnet.PeerTrafficInbound:
				select {
				case inbound <- traffic:
				default:
				}
				return true
			case tailnet.PeerTrafficOutbound:
				select {
				case outbound <- traffic:
				default:
				}
				return false
			default:
				return false
			}
		}
		source, _, destination, destinationIP := newPeerTrafficPair(
			t, derpMap, false, nil, gate,
		)
		_ = listenPeerTCP(t, destination)
		dialCtx, cancelDial := context.WithCancel(context.Background())
		defer cancelDial()
		dialed := make(chan peerAccept, 1)
		go func() {
			conn, err := source.DialContextTCP(
				dialCtx,
				netip.AddrPortFrom(destinationIP, peerTrafficPort),
			)
			dialed <- peerAccept{conn: conn, err: err}
		}()
		eventsCtx := testutil.Context(t, testutil.WaitShort)
		require.Equal(t, tailnet.PeerTrafficInbound, testutil.TryReceive(eventsCtx, t, inbound).Direction)
		require.Equal(t, tailnet.PeerTrafficOutbound, testutil.TryReceive(eventsCtx, t, outbound).Direction)
		cancelDial()
		result := testutil.TryReceive(eventsCtx, t, dialed)
		require.Error(t, result.err)
		require.Nil(t, result.conn)
	})

	t.Run("TSMPBypass", func(t *testing.T) {
		t.Parallel()

		var calls atomic.Int64
		denyAll := func(tailnet.PeerTraffic) bool {
			calls.Add(1)
			return false
		}
		_, _, _, _ = newPeerTrafficPair(t, derpMap, true, denyAll, denyAll)
		require.Zero(t, calls.Load())
	})

	t.Run("BackendOutputDeniedAfterAdmission", func(t *testing.T) {
		t.Parallel()

		var blockOutbound atomic.Bool
		blocked := make(chan struct{})
		var blockedOnce sync.Once
		gate := func(traffic tailnet.PeerTraffic) bool {
			if !blockOutbound.Load() || traffic.Direction != tailnet.PeerTrafficOutbound || traffic.Protocol != ipproto.TCP {
				return true
			}
			blockedOnce.Do(func() { close(blocked) })
			return false
		}
		source, _, destination, destinationIP := newPeerTrafficPair(
			t, derpMap, false, nil, gate,
		)
		client, server := dialPeerTCP(t, source, destination, destinationIP)

		require.NoError(t, client.SetDeadline(time.Now().Add(testutil.WaitShort)))
		require.NoError(t, server.SetDeadline(time.Now().Add(testutil.WaitShort)))
		_, err := client.Write([]byte("request"))
		require.NoError(t, err)
		request := make([]byte, len("request"))
		_, err = io.ReadFull(server, request)
		require.NoError(t, err)

		blockOutbound.Store(true)
		_, err = server.Write([]byte("response"))
		require.NoError(t, err)
		testutil.TryReceive(testutil.Context(t, testutil.WaitShort), t, blocked)

		require.NoError(t, client.SetReadDeadline(time.Now().Add(hostForwardDeadline)))
		_, err = io.ReadFull(client, make([]byte, len("response")))
		require.Error(t, err)
		require.True(t, isTimeout(err))
	})

	t.Run("NormalOutboundMetadataAndDenial", func(t *testing.T) {
		t.Parallel()

		tunDevice := tuntest.NewChannelTUN()
		outbound := make(chan tailnet.PeerTraffic, 2)
		inbound := make(chan tailnet.PeerTraffic, 3)
		sourceGate := func(traffic tailnet.PeerTraffic) bool {
			if traffic.Protocol != ipproto.TCP || traffic.TCPFlags&packet.TCPRst == 0 {
				return true
			}
			select {
			case outbound <- traffic:
			default:
			}
			return false
		}
		destinationGate := func(traffic tailnet.PeerTraffic) bool {
			if traffic.Direction == tailnet.PeerTrafficInbound && traffic.Protocol == ipproto.TCP {
				select {
				case inbound <- traffic:
				default:
				}
			}
			return true
		}

		sourceIP := tailnet.TailscaleServicePrefix.RandomAddr()
		source, err := tailnet.NewConn(&tailnet.Options{
			Addresses:       []netip.Prefix{netip.PrefixFrom(sourceIP, 128)},
			Logger:          testutil.Logger(t).Named("source"),
			DERPMap:         derpMap,
			TUNDev:          tunDevice.TUN(),
			PeerTrafficGate: sourceGate,
		})
		require.NoError(t, err)
		destinationIP := tailnet.TailscaleServicePrefix.RandomAddr()
		destination, err := tailnet.NewConn(&tailnet.Options{
			Addresses:       []netip.Prefix{netip.PrefixFrom(destinationIP, 128)},
			Logger:          testutil.Logger(t).Named("destination"),
			DERPMap:         derpMap,
			PeerTrafficGate: destinationGate,
		})
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, source.Close())
			require.NoError(t, destination.Close())
		})
		stitch(t, source, destination)
		stitch(t, destination, source)
		ctx := testutil.Context(t, testutil.WaitLong)
		require.True(t, source.AwaitReachable(ctx, destinationIP))

		for _, payload := range [][]byte{nil, []byte("data")} {
			pkt := tcp6Packet(sourceIP, destinationIP, 1234, 443, packet.TCPRst|packet.TCPAck, payload)
			testutil.RequireSend(ctx, t, tunDevice.Outbound, pkt)
		}

		first := testutil.TryReceive(ctx, t, outbound)
		second := testutil.TryReceive(ctx, t, outbound)
		for i, traffic := range []tailnet.PeerTraffic{first, second} {
			require.Equal(t, tailnet.PeerTrafficOutbound, traffic.Direction)
			require.Equal(t, ipproto.TCP, traffic.Protocol)
			require.Equal(t, netip.AddrPortFrom(sourceIP, 1234), traffic.Source)
			require.Equal(t, netip.AddrPortFrom(destinationIP, 443), traffic.Destination)
			require.Equal(t, packet.TCPRst|packet.TCPAck, traffic.TCPFlags)
			require.Equal(t, i*len("data"), traffic.TransportPayloadLength)
		}

		sentinel := tcp6Packet(sourceIP, destinationIP, 1234, 444, packet.TCPAck, nil)
		testutil.RequireSend(ctx, t, tunDevice.Outbound, sentinel)
		received := testutil.TryReceive(ctx, t, inbound)
		require.Equal(t, netip.AddrPortFrom(destinationIP, 444), received.Destination)
		require.Equal(t, packet.TCPAck, received.TCPFlags)
		select {
		case traffic := <-inbound:
			t.Fatalf("denied ordinary outbound packet reached peer: %+v", traffic)
		default:
		}
	})
}

const peerTrafficPort = 35565

type peerAccept struct {
	conn net.Conn
	err  error
}

func newPeerTrafficPair(
	t *testing.T,
	derpMap *tailcfg.DERPMap,
	blockEndpoints bool,
	firstGate tailnet.PeerTrafficGate,
	secondGate tailnet.PeerTrafficGate,
) (first *tailnet.Conn, firstIP netip.Addr, second *tailnet.Conn, secondIP netip.Addr) {
	t.Helper()

	firstIP = tailnet.TailscaleServicePrefix.RandomAddr()
	first, err := tailnet.NewConn(&tailnet.Options{
		Addresses:       []netip.Prefix{netip.PrefixFrom(firstIP, 128)},
		Logger:          testutil.Logger(t).Named("first"),
		DERPMap:         derpMap,
		BlockEndpoints:  blockEndpoints,
		PeerTrafficGate: firstGate,
	})
	require.NoError(t, err)
	secondIP = tailnet.TailscaleServicePrefix.RandomAddr()
	second, err = tailnet.NewConn(&tailnet.Options{
		Addresses:       []netip.Prefix{netip.PrefixFrom(secondIP, 128)},
		Logger:          testutil.Logger(t).Named("second"),
		DERPMap:         derpMap,
		BlockEndpoints:  blockEndpoints,
		PeerTrafficGate: secondGate,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, first.Close())
		require.NoError(t, second.Close())
	})

	stitch(t, first, second)
	stitch(t, second, first)
	ctx := testutil.Context(t, testutil.WaitLong)
	require.True(t, first.AwaitReachable(ctx, secondIP))
	require.True(t, second.AwaitReachable(ctx, firstIP))
	return first, firstIP, second, secondIP
}

func requirePeerPath(t *testing.T, source *tailnet.Conn, destinationIP netip.Addr, wantDirect bool) {
	t.Helper()

	ctx := testutil.Context(t, testutil.WaitLong)
	require.Eventually(t, func() bool {
		_, direct, _, err := source.Ping(ctx, destinationIP)
		return err == nil && direct == wantDirect
	}, testutil.WaitShort, testutil.IntervalFast)
}

func listenPeerTCP(t *testing.T, destination *tailnet.Conn) net.Listener {
	t.Helper()

	listener, err := destination.Listen("tcp", net.JoinHostPort("", "35565"))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = listener.Close()
	})
	return listener
}

func dialPeerTCP(
	t *testing.T, source, destination *tailnet.Conn, destinationIP netip.Addr,
) (client, server net.Conn) {
	t.Helper()

	listener := listenPeerTCP(t, destination)
	accepted := make(chan peerAccept, 1)
	go func() {
		conn, err := listener.Accept()
		accepted <- peerAccept{conn: conn, err: err}
	}()
	ctx := testutil.Context(t, testutil.WaitShort)
	client, err := source.DialContextTCP(ctx, netip.AddrPortFrom(destinationIP, peerTrafficPort))
	require.NoError(t, err)
	result := testutil.TryReceive(ctx, t, accepted)
	require.NoError(t, result.err)
	require.NotNil(t, result.conn)
	t.Cleanup(func() {
		_ = client.Close()
		_ = result.conn.Close()
	})
	return client, result.conn
}

func requirePeerTCPExchange(t *testing.T, source, destination *tailnet.Conn, destinationIP netip.Addr) {
	t.Helper()

	client, server := dialPeerTCP(t, source, destination, destinationIP)
	require.NoError(t, client.SetDeadline(time.Now().Add(testutil.WaitShort)))
	require.NoError(t, server.SetDeadline(time.Now().Add(testutil.WaitShort)))
	_, err := client.Write([]byte("request"))
	require.NoError(t, err)
	request := make([]byte, len("request"))
	_, err = io.ReadFull(server, request)
	require.NoError(t, err)
	_, err = server.Write([]byte("response"))
	require.NoError(t, err)
	response := make([]byte, len("response"))
	_, err = io.ReadFull(client, response)
	require.NoError(t, err)
}

func tcp6Packet(
	src, dst netip.Addr, srcPort, dstPort uint16, flags packet.TCPFlag, payload []byte,
) []byte {
	tcp := make([]byte, 20+len(payload))
	binary.BigEndian.PutUint16(tcp[0:2], srcPort)
	binary.BigEndian.PutUint16(tcp[2:4], dstPort)
	tcp[12] = 5 << 4
	tcp[13] = byte(flags)
	copy(tcp[20:], payload)
	return packet.Generate(packet.IP6Header{
		IPProto: ipproto.TCP,
		Src:     src,
		Dst:     dst,
	}, tcp)
}
