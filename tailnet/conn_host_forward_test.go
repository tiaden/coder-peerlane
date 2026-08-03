package tailnet_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"

	"github.com/coder/coder/v2/tailnet"
	"github.com/coder/coder/v2/tailnet/tailnettest"
	"github.com/coder/coder/v2/testutil"
)

const hostForwardDeadline = 500 * time.Millisecond

type hostForwardFilter func(network string, src, dst netip.AddrPort) bool

func TestConn_HostForwardFilter(t *testing.T) {
	t.Parallel()

	derpMap, _ := tailnettest.RunDERPAndSTUN(t)

	t.Run("NilFilterPreservesHostForwards", func(t *testing.T) {
		t.Parallel()

		source, _, _, destinationIP := newHostForwardPair(
			t, derpMap, nil, nil,
		)

		tcpListener := listenHostTCP(t)
		accepted := acceptHostTCP(tcpListener, testutil.WaitShort)
		conn, err := source.DialContextTCP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(destinationIP, hostTCPPort(tcpListener)),
		)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, <-accepted)

		udpSocket := listenHostUDP(t)
		assertUDPForwarded(t, source, destinationIP, udpSocket)
	})

	t.Run("AllowDecisionReachesHost", func(t *testing.T) {
		t.Parallel()

		var tcpCalls atomic.Int64
		var udpCalls atomic.Int64
		filter := func(network string, _, _ netip.AddrPort) bool {
			switch network {
			case "tcp":
				tcpCalls.Add(1)
			case "udp":
				udpCalls.Add(1)
			}
			return true
		}
		source, _, _, destinationIP := newHostForwardPair(
			t, derpMap, nil, filter,
		)

		tcpListener := listenHostTCP(t)
		accepted := acceptHostTCP(tcpListener, testutil.WaitShort)
		conn, err := source.DialContextTCP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(destinationIP, hostTCPPort(tcpListener)),
		)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, <-accepted)
		require.Positive(t, tcpCalls.Load())

		udpSocket := listenHostUDP(t)
		assertUDPForwarded(t, source, destinationIP, udpSocket)
		require.Positive(t, udpCalls.Load())
	})

	t.Run("DenyDecisionRejectsTCP", func(t *testing.T) {
		t.Parallel()

		var allow atomic.Bool
		allow.Store(true)
		filter := func(network string, _, _ netip.AddrPort) bool {
			return network != "tcp" || allow.Load()
		}
		source, _, _, destinationIP := newHostForwardPair(
			t, derpMap, nil, filter,
		)

		listener := listenHostTCP(t)
		accepted := acceptHostTCP(listener, testutil.WaitShort)
		conn, err := source.DialContextTCP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(destinationIP, hostTCPPort(listener)),
		)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, <-accepted)

		allow.Store(false)
		accepted = acceptHostTCP(listener, hostForwardDeadline)
		ctx, cancel := context.WithTimeout(context.Background(), testutil.WaitShort)
		defer cancel()
		conn, err = source.DialContextTCP(
			ctx,
			netip.AddrPortFrom(destinationIP, hostTCPPort(listener)),
		)
		require.Error(t, err)
		require.Nil(t, conn)
		require.False(t, errors.Is(err, context.DeadlineExceeded))
		requireHostAcceptTimeout(t, <-accepted)
	})

	t.Run("DenyDecisionDropsUDP", func(t *testing.T) {
		t.Parallel()

		var allow atomic.Bool
		allow.Store(true)
		filter := func(network string, _, _ netip.AddrPort) bool {
			return network != "udp" || allow.Load()
		}
		source, _, _, destinationIP := newHostForwardPair(
			t, derpMap, nil, filter,
		)
		socket := listenHostUDP(t)
		assertUDPForwarded(t, source, destinationIP, socket)

		allow.Store(false)
		conn, err := source.DialContextUDP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(destinationIP, hostUDPPort(socket)),
		)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, conn.Close())
		})
		require.NoError(t, conn.SetDeadline(time.Now().Add(hostForwardDeadline)))
		_, err = conn.Write([]byte("denied"))
		require.NoError(t, err)
		_, err = conn.Read(make([]byte, 32))
		require.Error(t, err)
		require.True(t, isTimeout(err))

		require.NoError(t, socket.SetReadDeadline(time.Now().Add(hostForwardDeadline)))
		_, _, err = socket.ReadFromUDP(make([]byte, 32))
		require.Error(t, err)
		require.True(t, isTimeout(err))
	})

	t.Run("ConnListenerBypassesFilter", func(t *testing.T) {
		t.Parallel()

		var calls atomic.Int64
		denyAll := func(_ string, _, _ netip.AddrPort) bool {
			calls.Add(1)
			return false
		}
		source, _, destination, destinationIP := newHostForwardPair(
			t, derpMap, nil, denyAll,
		)
		listener, err := destination.Listen("tcp", ":35565")
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, listener.Close())
		})

		accepted := make(chan error, 1)
		go func() {
			conn, err := listener.Accept()
			if err == nil {
				err = conn.Close()
			}
			accepted <- err
		}()
		conn, err := source.DialContextTCP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(destinationIP, 35565),
		)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, testutil.TryReceive(
			testutil.Context(t, testutil.WaitShort), t, accepted,
		))
		require.Zero(t, calls.Load())
	})

	t.Run("DenyAllCoversReverseDial", func(t *testing.T) {
		t.Parallel()

		var calls atomic.Int64
		denyAll := func(network string, _, _ netip.AddrPort) bool {
			if network == "tcp" {
				calls.Add(1)
			}
			return false
		}
		open, openIP, filtered, filteredIP := newHostForwardPair(
			t, derpMap, nil, denyAll,
		)
		listener := listenHostTCP(t)

		accepted := acceptHostTCP(listener, testutil.WaitShort)
		conn, err := filtered.DialContextTCP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(openIP, hostTCPPort(listener)),
		)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, <-accepted)

		accepted = acceptHostTCP(listener, hostForwardDeadline)
		conn, err = open.DialContextTCP(
			testutil.Context(t, testutil.WaitShort),
			netip.AddrPortFrom(filteredIP, hostTCPPort(listener)),
		)
		require.Error(t, err)
		require.Nil(t, conn)
		requireHostAcceptTimeout(t, <-accepted)
		require.Positive(t, calls.Load())
	})
}

func newHostForwardPair(
	t *testing.T,
	derpMap *tailcfg.DERPMap,
	firstFilter hostForwardFilter,
	secondFilter hostForwardFilter,
) (first *tailnet.Conn, firstIP netip.Addr, second *tailnet.Conn, secondIP netip.Addr) {
	t.Helper()

	firstIP = tailnet.TailscaleServicePrefix.RandomAddr()
	first, err := tailnet.NewConn(&tailnet.Options{
		Addresses:         []netip.Prefix{netip.PrefixFrom(firstIP, 128)},
		Logger:            testutil.Logger(t).Named("first"),
		DERPMap:           derpMap,
		HostForwardFilter: firstFilter,
	})
	require.NoError(t, err)
	secondIP = tailnet.TailscaleServicePrefix.RandomAddr()
	second, err = tailnet.NewConn(&tailnet.Options{
		Addresses:         []netip.Prefix{netip.PrefixFrom(secondIP, 128)},
		Logger:            testutil.Logger(t).Named("second"),
		DERPMap:           derpMap,
		HostForwardFilter: secondFilter,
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

func listenHostTCP(t *testing.T) *net.TCPListener {
	t.Helper()

	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, listener.Close())
	})
	return listener
}

func acceptHostTCP(listener *net.TCPListener, timeout time.Duration) <-chan error {
	accepted := make(chan error, 1)
	go func() {
		err := listener.SetDeadline(time.Now().Add(timeout))
		if err != nil {
			accepted <- err
			return
		}
		conn, err := listener.AcceptTCP()
		if err == nil {
			err = conn.Close()
		}
		accepted <- err
	}()
	return accepted
}

func requireHostAcceptTimeout(t *testing.T, err error) {
	t.Helper()

	require.Error(t, err)
	require.True(t, isTimeout(err))
}

func hostTCPPort(listener *net.TCPListener) uint16 {
	port := listener.Addr().(*net.TCPAddr).Port
	return uint16(port) //nolint:gosec // Kernel-assigned ports fit in uint16.
}

func listenHostUDP(t *testing.T) *net.UDPConn {
	t.Helper()

	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, socket.Close())
	})
	return socket
}

func hostUDPPort(socket *net.UDPConn) uint16 {
	port := socket.LocalAddr().(*net.UDPAddr).Port
	return uint16(port) //nolint:gosec // Kernel-assigned ports fit in uint16.
}

func assertUDPForwarded(
	t *testing.T,
	source *tailnet.Conn,
	destinationIP netip.Addr,
	socket *net.UDPConn,
) {
	t.Helper()

	conn, err := source.DialContextUDP(
		testutil.Context(t, testutil.WaitShort),
		netip.AddrPortFrom(destinationIP, hostUDPPort(socket)),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
	})
	require.NoError(t, conn.SetDeadline(time.Now().Add(testutil.WaitShort)))
	require.NoError(t, socket.SetDeadline(time.Now().Add(testutil.WaitShort)))

	request := []byte("request")
	_, err = conn.Write(request)
	require.NoError(t, err)
	buffer := make([]byte, 32)
	n, sender, err := socket.ReadFromUDP(buffer)
	require.NoError(t, err)
	require.Equal(t, request, buffer[:n])

	response := []byte("response")
	_, err = socket.WriteToUDP(response, sender)
	require.NoError(t, err)
	n, err = conn.Read(buffer)
	require.NoError(t, err)
	require.Equal(t, response, buffer[:n])
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
