package tailnet_test

import (
	"context"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
	"tailscale.com/types/nettype"

	"github.com/coder/coder/v2/tailnet"
	"github.com/coder/coder/v2/tailnet/tailnettest"
	"github.com/coder/coder/v2/testutil"
)

func TestConn_UDPFlowOwner(t *testing.T) {
	t.Parallel()

	derpMap, _ := tailnettest.RunDERPAndSTUN(t)
	const (
		ownedPort   = uint16(35566)
		droppedPort = uint16(35567)
		deniedPort  = uint16(35568)
	)
	type observation struct {
		src     netip.AddrPort
		dst     netip.AddrPort
		payload string
		err     error
	}
	observed := make(chan observation, 1)
	var filterCalls atomic.Int64
	var invalidFilterNetwork atomic.Bool
	owner := func(src, dst netip.AddrPort) (func(nettype.ConnPacketConn), bool) {
		switch dst.Port() {
		case ownedPort:
			return func(conn nettype.ConnPacketConn) {
				defer func() {
					_ = conn.Close()
				}()
				result := observation{src: src, dst: dst}
				if err := conn.SetDeadline(time.Now().Add(testutil.WaitShort)); err != nil {
					result.err = err
					observed <- result
					return
				}
				buffer := make([]byte, 32)
				n, err := conn.Read(buffer)
				if err == nil {
					result.payload = string(buffer[:n])
					_, err = conn.Write(append([]byte("owned:"), buffer[:n]...))
				}
				result.err = err
				observed <- result
			}, true
		case droppedPort:
			return nil, true
		default:
			return nil, false
		}
	}
	filter := func(network string, _, _ netip.AddrPort) bool {
		if network != "udp" {
			invalidFilterNetwork.Store(true)
		}
		filterCalls.Add(1)
		return false
	}
	source, sourceIP, _, destinationIP := newUDPFlowOwnerPair(
		t, derpMap, owner, filter,
	)

	conn, err := source.DialContextUDP(
		testutil.Context(t, testutil.WaitShort),
		netip.AddrPortFrom(destinationIP, ownedPort),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
	})
	require.NoError(t, conn.SetDeadline(time.Now().Add(testutil.WaitShort)))
	_, err = conn.Write([]byte("request"))
	require.NoError(t, err)
	buffer := make([]byte, 32)
	n, err := conn.Read(buffer)
	require.NoError(t, err)
	require.Equal(t, "owned:request", string(buffer[:n]))
	result := testutil.TryReceive(testutil.Context(t, testutil.WaitShort), t, observed)
	require.NoError(t, result.err)
	require.Equal(t, sourceIP, result.src.Addr())
	require.NotZero(t, result.src.Port())
	require.Equal(t, netip.AddrPortFrom(destinationIP, ownedPort), result.dst)
	require.Equal(t, "request", result.payload)
	require.Zero(t, filterCalls.Load())

	assertUDPFlowDropped(t, source, destinationIP, droppedPort)
	require.Zero(t, filterCalls.Load(), "an intercepted drop must not reach host forwarding")

	assertUDPFlowDropped(t, source, destinationIP, deniedPort)
	require.Positive(t, filterCalls.Load(), "an unmatched flow must reach host forwarding")
	require.False(t, invalidFilterNetwork.Load())
}

func newUDPFlowOwnerPair(
	t *testing.T,
	derpMap *tailcfg.DERPMap,
	owner tailnet.UDPFlowOwner,
	filter hostForwardFilter,
) (first *tailnet.Conn, firstIP netip.Addr, second *tailnet.Conn, secondIP netip.Addr) {
	t.Helper()

	firstIP = tailnet.TailscaleServicePrefix.RandomAddr()
	first, err := tailnet.NewConn(&tailnet.Options{
		Addresses: []netip.Prefix{netip.PrefixFrom(firstIP, 128)},
		Logger:    testutil.Logger(t).Named("first"),
		DERPMap:   derpMap,
	})
	require.NoError(t, err)
	secondIP = tailnet.TailscaleServicePrefix.RandomAddr()
	second, err = tailnet.NewConn(&tailnet.Options{
		Addresses:         []netip.Prefix{netip.PrefixFrom(secondIP, 128)},
		Logger:            testutil.Logger(t).Named("second"),
		DERPMap:           derpMap,
		HostForwardFilter: filter,
		UDPFlowOwner:      owner,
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

func assertUDPFlowDropped(
	t *testing.T,
	source *tailnet.Conn,
	destinationIP netip.Addr,
	port uint16,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), testutil.WaitShort)
	defer cancel()
	conn, err := source.DialContextUDP(ctx, netip.AddrPortFrom(destinationIP, port))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, conn.Close())
	}()
	require.NoError(t, conn.SetDeadline(time.Now().Add(hostForwardDeadline)))
	_, err = conn.Write([]byte("drop"))
	require.NoError(t, err)
	_, err = conn.Read(make([]byte, 32))
	require.Error(t, err)
	require.True(t, isTimeout(err))
}
