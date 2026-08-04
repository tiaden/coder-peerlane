package tailnet

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/yamux"
	"github.com/stretchr/testify/require"
	"golang.org/x/xerrors"

	"cdr.dev/slog/v3"
	"github.com/coder/coder/v2/tailnet/proto"
	"github.com/coder/coder/v2/testutil"
	"github.com/coder/quartz"
)

func TestControlYamuxConfig(t *testing.T) {
	t.Parallel()

	config, err := newControlYamuxConfig(defaultControlYamuxTimings(), io.Discard, nil)
	require.NoError(t, err)
	require.True(t, config.EnableKeepAlive)
	require.Equal(t, 30*time.Second, config.KeepAliveInterval)
	require.Equal(t, 10*time.Second, config.ConnectionWriteTimeout)
	require.NoError(t, yamux.VerifyConfig(config))
}

func TestControlYamuxWrappersValidateConfig(t *testing.T) {
	t.Parallel()
	logger := testutil.Logger(t)
	timings := controlYamuxTimings{}

	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		_ = serverConn.Close()
		_ = clientConn.Close()
	})
	_, err := newDRPCClientWithTimings(clientConn, logger, timings)
	require.ErrorContains(t, err, "keep-alive interval")

	service := ClientService{}
	err = service.serveConnV2WithTimings(context.Background(), serverConn, StreamID{}, timings)
	require.ErrorContains(t, err, "keep-alive interval")
}

func TestControlYamuxBlackhole(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name           string
		clientToServer bool
		serverToClient bool
	}{
		{name: "full", clientToServer: false, serverToClient: false},
		{name: "one_way", clientToServer: true, serverToClient: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			ctx := testutil.Context(t, testutil.WaitShort)
			clientConn, serverConn := newFrameDropPipe(
				t,
				testCase.clientToServer,
				testCase.serverToClient,
			)
			timings := controlYamuxTimings{
				keepAliveInterval: 20 * time.Millisecond,
				writeTimeout:      20 * time.Millisecond,
			}
			clientConfig, err := newControlYamuxConfig(timings, io.Discard, nil)
			require.NoError(t, err)
			serverConfig, err := newControlYamuxConfig(timings, io.Discard, nil)
			require.NoError(t, err)
			client, err := yamux.Client(clientConn, clientConfig)
			require.NoError(t, err)
			server, err := yamux.Server(serverConn, serverConfig)
			require.NoError(t, err)
			t.Cleanup(func() {
				_ = client.Close()
				_ = server.Close()
			})

			select {
			case <-client.CloseChan():
			case <-server.CloseChan():
			case <-ctx.Done():
				t.Fatal("yamux session remained open across a frame blackhole")
			}
		})
	}
}

func TestCoordinationAttemptWatchdogExhaustedReceiveWindow(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	timings := controlYamuxTimings{
		keepAliveInterval: time.Hour,
		writeTimeout:      time.Second,
	}
	clientConfig, err := newControlYamuxConfig(timings, io.Discard, nil)
	require.NoError(t, err)
	serverConfig, err := newControlYamuxConfig(timings, io.Discard, nil)
	require.NoError(t, err)
	serverConn, clientConn := net.Pipe()
	clientSession, err := yamux.Client(clientConn, clientConfig)
	require.NoError(t, err)
	serverSession, err := yamux.Server(serverConn, serverConfig)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = clientSession.Close()
		_ = serverSession.Close()
	})

	accepted := make(chan net.Conn, 1)
	go func() {
		stream, acceptErr := serverSession.AcceptStream()
		if acceptErr == nil {
			accepted <- stream
		}
	}()
	clientStream, err := clientSession.OpenStream()
	require.NoError(t, err)
	serverStream := testutil.TryReceive(ctx, t, accepted)
	t.Cleanup(func() {
		_ = clientStream.Close()
		_ = serverStream.Close()
	})

	sendStarted := make(chan struct{})
	client := &attemptTestCoordinatorClient{
		send: func(*proto.CoordinateRequest) error {
			close(sendStarted)
			_, writeErr := clientStream.Write(make([]byte, 4<<20))
			return writeErr
		},
	}
	attempt := newCoordinationAttempt(
		client,
		clientSession,
		quartz.NewReal(),
		50*time.Millisecond,
	)
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- attempt.Send(&proto.CoordinateRequest{})
	}()
	_ = testutil.TryReceive(ctx, t, sendStarted)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, sendErr), ErrCoordinationSendTimeout)
}

func TestCoordinationAttemptWatchdogAbortsBlockedSend(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	sendStarted := make(chan struct{})
	transportClosed := make(chan struct{})
	client := &attemptTestCoordinatorClient{
		send: func(*proto.CoordinateRequest) error {
			close(sendStarted)
			<-transportClosed
			return io.ErrClosedPipe
		},
	}
	closer := &attemptTestCloser{close: func() error {
		close(transportClosed)
		return nil
	}}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- attempt.Send(&proto.CoordinateRequest{})
	}()
	_ = testutil.TryReceive(ctx, t, sendStarted)

	clock.Advance(CoordinateSendWatchdog).MustWait(ctx)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, sendErr), ErrCoordinationSendTimeout)
	require.Equal(t, int32(1), closer.calls.Load())
}

func TestCoordinationAttemptWatchdogIncludesMutexWait(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	firstSendStarted := make(chan struct{})
	transportClosed := make(chan struct{})
	var sendCalls atomic.Int32
	client := &attemptTestCoordinatorClient{
		send: func(*proto.CoordinateRequest) error {
			if sendCalls.Add(1) == 1 {
				close(firstSendStarted)
			}
			<-transportClosed
			return io.ErrClosedPipe
		},
	}
	closer := &attemptTestCloser{close: func() error {
		close(transportClosed)
		return nil
	}}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)

	firstErr := make(chan error, 1)
	go func() {
		firstErr <- attempt.Send(&proto.CoordinateRequest{})
	}()
	_ = testutil.TryReceive(ctx, t, firstSendStarted)
	secondErr := make(chan error, 1)
	go func() {
		secondErr <- attempt.Send(&proto.CoordinateRequest{})
	}()

	clock.Advance(CoordinateSendWatchdog).MustWait(ctx)
	require.Error(t, testutil.TryReceive(ctx, t, firstErr))
	require.ErrorIs(t, testutil.TryReceive(ctx, t, secondErr), ErrCoordinationSendTimeout)
	require.Equal(t, int32(1), sendCalls.Load())
	require.Equal(t, int32(1), closer.calls.Load())
}

func TestCoordinationAttemptCompletedSendBeatsWatchdog(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	client := &attemptTestCoordinatorClient{send: func(*proto.CoordinateRequest) error { return nil }}
	closer := &attemptTestCloser{}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)

	require.NoError(t, attempt.Send(&proto.CoordinateRequest{}))
	clock.Advance(CoordinateSendWatchdog).MustWait(ctx)
	require.Equal(t, int32(0), closer.calls.Load())
}

func TestCoordinationAttemptWatchdogWinsRunningCallback(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	sendStarted := make(chan struct{})
	returnSend := make(chan struct{})
	closeStarted := make(chan struct{})
	releaseClose := make(chan struct{})
	client := &attemptTestCoordinatorClient{
		send: func(*proto.CoordinateRequest) error {
			close(sendStarted)
			<-returnSend
			return nil
		},
	}
	closer := &attemptTestCloser{close: func() error {
		close(closeStarted)
		<-releaseClose
		return nil
	}}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- attempt.Send(&proto.CoordinateRequest{})
	}()
	_ = testutil.TryReceive(ctx, t, sendStarted)
	advanceDone := make(chan struct{})
	go func() {
		clock.Advance(CoordinateSendWatchdog).MustWait(ctx)
		close(advanceDone)
	}()
	_ = testutil.TryReceive(ctx, t, closeStarted)
	close(returnSend)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, sendErr), ErrCoordinationSendTimeout)
	close(releaseClose)
	_ = testutil.TryReceive(ctx, t, advanceDone)
}

func TestCoordinationAttemptRecordsHardCloseError(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	transportClosed := make(chan struct{})
	sendStarted := make(chan struct{})
	closeErr := xerrors.New("close transport")
	client := &attemptTestCoordinatorClient{
		send: func(*proto.CoordinateRequest) error {
			close(sendStarted)
			<-transportClosed
			return io.ErrClosedPipe
		},
	}
	closer := &attemptTestCloser{close: func() error {
		close(transportClosed)
		return closeErr
	}}
	observer := &attemptTestObserver{results: make(chan CoordinationAttemptResult, 1)}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)
	attempt.setObserver(observer)

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- attempt.Send(&proto.CoordinateRequest{})
	}()
	_ = testutil.TryReceive(ctx, t, sendStarted)
	clock.Advance(CoordinateSendWatchdog).MustWait(ctx)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, sendErr), ErrCoordinationSendTimeout)
	attempt.responseTerminated(io.ErrClosedPipe)
	attempt.responseJoined()

	result := testutil.TryReceive(ctx, t, observer.results)
	require.Equal(t, CoordinationAttemptResultIndeterminate, result.Kind)
	require.ErrorIs(t, result.Err, closeErr)
}

func TestCoordinationAttemptWaitsForHardCloseCompletion(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	closeStarted := make(chan struct{})
	releaseClose := make(chan struct{})
	closer := &attemptTestCloser{close: func() error {
		close(closeStarted)
		<-releaseClose
		return nil
	}}
	attempt := newCoordinationAttempt(
		&attemptTestCoordinatorClient{},
		closer,
		quartz.NewReal(),
		CoordinateSendWatchdog,
	)
	abortDone := make(chan struct{})
	go func() {
		attempt.Abort(io.ErrUnexpectedEOF)
		close(abortDone)
	}()
	_ = testutil.TryReceive(ctx, t, closeStarted)
	attempt.responseTerminated(io.ErrUnexpectedEOF)
	attempt.responseJoined()
	select {
	case <-attempt.Wait():
		t.Fatal("attempt completed while the hard closer was still running")
	default:
	}

	close(releaseClose)
	_ = testutil.TryReceive(ctx, t, abortDone)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, attempt.Wait()), io.ErrUnexpectedEOF)
}

func TestBasicCoordinationWaitsForPeerLossBeforeAttemptReady(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	responseErr := xerrors.New("receive failed")
	allowPeerLoss := make(chan struct{})
	peerLossStarted := make(chan struct{})
	client := &attemptTestCoordinatorClient{
		recv: func() (*proto.CoordinateResponse, error) {
			return nil, responseErr
		},
	}
	closer := &attemptTestCloser{}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)
	coordinatee := &attemptTestCoordinatee{
		setAllPeersLost: func() {
			close(peerLossStarted)
			<-allowPeerLoss
		},
	}
	controller := &BasicCoordinationController{
		Coordinatee: coordinatee,
		Logger:      testutil.Logger(t),
	}
	coordination := controller.NewCoordination(attempt)
	_ = testutil.TryReceive(ctx, t, peerLossStarted)

	select {
	case <-coordination.Wait():
		t.Fatal("attempt became ready before peer-loss publication completed")
	default:
	}
	close(allowPeerLoss)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, coordination.Wait()), responseErr)
}

func TestCoordinationAttemptResultAttribution(t *testing.T) {
	t.Parallel()
	t.Run("graceful", func(t *testing.T) {
		t.Parallel()
		ctx := testutil.Context(t, testutil.WaitShort)
		attempt, observer := newAttemptTestResultObserver(t)
		require.True(t, attempt.startGraceful())
		attempt.gracefulSendFinished(nil)
		attempt.responseTerminated(io.EOF)
		attempt.responseJoined()

		result := testutil.TryReceive(ctx, t, observer.results)
		require.Equal(t, CoordinationAttemptResultGraceful, result.Kind)
		require.NoError(t, result.Err)
	})

	t.Run("network", func(t *testing.T) {
		t.Parallel()
		ctx := testutil.Context(t, testutil.WaitShort)
		attempt, observer := newAttemptTestResultObserver(t)
		attempt.responseTerminated(io.ErrUnexpectedEOF)
		attempt.responseJoined()

		result := testutil.TryReceive(ctx, t, observer.results)
		require.Equal(t, CoordinationAttemptResultNetwork, result.Kind)
		require.ErrorIs(t, result.Err, io.ErrUnexpectedEOF)
	})

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		ctx := testutil.Context(t, testutil.WaitShort)
		attempt, observer := newAttemptTestResultObserver(t)
		require.True(t, attempt.startGraceful())
		attempt.gracefulSendFinished(nil)
		attempt.Abort(ErrCoordinationShutdownTimeout)
		attempt.responseTerminated(context.Canceled)
		attempt.responseJoined()

		result := testutil.TryReceive(ctx, t, observer.results)
		require.Equal(t, CoordinationAttemptResultIndeterminate, result.Kind)
		require.ErrorIs(t, result.Err, ErrCoordinationShutdownTimeout)
	})

	t.Run("response_before_send_return", func(t *testing.T) {
		t.Parallel()
		ctx := testutil.Context(t, testutil.WaitShort)
		attempt, observer := newAttemptTestResultObserver(t)
		require.True(t, attempt.startGraceful())
		attempt.responseTerminated(io.EOF)
		attempt.responseJoined()
		select {
		case <-observer.results:
			t.Fatal("attempt completed before the disconnect send returned")
		default:
		}
		attempt.gracefulSendFinished(nil)

		result := testutil.TryReceive(ctx, t, observer.results)
		require.Equal(t, CoordinationAttemptResultGraceful, result.Kind)
	})
}

func TestBasicCoordinationSendFailuresAbortAttempt(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name string
		run  func(context.Context, *testing.T, *BasicCoordination, *attemptTestCoordinatee)
	}{
		{
			name: "response_receive",
			run:  func(context.Context, *testing.T, *BasicCoordination, *attemptTestCoordinatee) {},
		},
		{
			name: "peer_apply",
			run:  func(context.Context, *testing.T, *BasicCoordination, *attemptTestCoordinatee) {},
		},
		{
			name: "ready_ack",
			run:  func(context.Context, *testing.T, *BasicCoordination, *attemptTestCoordinatee) {},
		},
		{
			name: "node_callback",
			run: func(ctx context.Context, t *testing.T, _ *BasicCoordination, coordinatee *attemptTestCoordinatee) {
				callback := coordinatee.getNodeCallback()
				require.NotNil(t, callback)
				callback(&Node{PreferredDERP: 1})
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			ctx := testutil.Context(t, testutil.WaitShort)
			failure := xerrors.New(testCase.name)
			transportClosed := make(chan struct{})
			var recvCalls atomic.Int32
			client := &attemptTestCoordinatorClient{}
			coordinatee := &attemptTestCoordinatee{}
			sendAcks := false
			switch testCase.name {
			case "response_receive":
				client.recv = func() (*proto.CoordinateResponse, error) {
					return nil, failure
				}
			case "peer_apply":
				client.recv = firstAttemptTestResponse(
					&recvCalls,
					&proto.CoordinateResponse{},
					transportClosed,
				)
				coordinatee.updatePeers = func([]*proto.CoordinateResponse_PeerUpdate) error {
					return failure
				}
			case "ready_ack":
				sendAcks = true
				client.recv = firstAttemptTestResponse(
					&recvCalls,
					&proto.CoordinateResponse{PeerUpdates: []*proto.CoordinateResponse_PeerUpdate{{
						Id:   UUIDToByteSlice(uuid.New()),
						Kind: proto.CoordinateResponse_PeerUpdate_NODE,
					}}},
					transportClosed,
				)
				client.send = func(request *proto.CoordinateRequest) error {
					if len(request.GetReadyForHandshake()) > 0 {
						return failure
					}
					return nil
				}
			case "node_callback":
				client.recv = func() (*proto.CoordinateResponse, error) {
					<-transportClosed
					return nil, net.ErrClosed
				}
				client.send = func(request *proto.CoordinateRequest) error {
					if request.GetUpdateSelf() != nil {
						return failure
					}
					return nil
				}
			}
			closer := &attemptTestCloser{close: func() error {
				close(transportClosed)
				return nil
			}}
			attempt := newCoordinationAttempt(
				client,
				closer,
				quartz.NewReal(),
				CoordinateSendWatchdog,
			)
			coordination := (&BasicCoordinationController{
				Logger:      testutil.Logger(t),
				Coordinatee: coordinatee,
				SendAcks:    sendAcks,
			}).NewCoordination(attempt)
			testCase.run(ctx, t, coordination, coordinatee)

			err := testutil.TryReceive(ctx, t, coordination.Wait())
			require.ErrorIs(t, err, failure)
			require.Equal(t, int32(1), closer.calls.Load())
		})
	}
}

func TestAgentCoordinationAttemptHooksAndAuthorityChallenge(t *testing.T) {
	t.Parallel()
	ctx := testutil.Context(t, testutil.WaitShort)
	clock := quartz.NewMock(t)
	tickerTrap := clock.Trap().NewTicker("coordinationAttempt", "authorityChallenge")
	defer tickerTrap.Close()
	requests := make(chan *proto.CoordinateRequest, 4)
	responses := make(chan *proto.CoordinateResponse, 1)
	transportClosed := make(chan struct{})
	releaseImmediateSend := make(chan struct{})
	var sendCalls atomic.Int32
	client := &attemptTestCoordinatorClient{
		send: func(request *proto.CoordinateRequest) error {
			requests <- request
			if sendCalls.Add(1) == 1 {
				select {
				case <-releaseImmediateSend:
				case <-transportClosed:
					return net.ErrClosed
				}
			}
			return nil
		},
		recv: func() (*proto.CoordinateResponse, error) {
			select {
			case response, ok := <-responses:
				if !ok {
					return nil, io.EOF
				}
				return response, nil
			case <-transportClosed:
				return nil, net.ErrClosed
			}
		},
	}
	closer := &attemptTestCloser{close: func() error {
		close(transportClosed)
		return nil
	}}
	attempt := newCoordinationAttempt(client, closer, clock, CoordinateSendWatchdog)
	var orderMu sync.Mutex
	var order []string
	peerApplied := make(chan struct{})
	coordinatee := &attemptTestCoordinatee{updatePeers: func(
		[]*proto.CoordinateResponse_PeerUpdate,
	) error {
		orderMu.Lock()
		order = append(order, "peers")
		orderMu.Unlock()
		close(peerApplied)
		return nil
	}}
	lifecycle := &attemptTestLifecycle{
		started:  make(chan CoordinationAttemptAborter, 1),
		finished: make(chan struct{}, 1),
	}
	owner := &attemptTestAuthorityOwner{
		createdCh: make(chan int32, 4),
		apply: func(*proto.CoordinateResponse_AuthoritySnapshot) bool {
			orderMu.Lock()
			order = append(order, "snapshot")
			orderMu.Unlock()
			return true
		},
	}
	observer := &attemptTestObserver{results: make(chan CoordinationAttemptResult, 1)}
	controller := NewAgentCoordinationController(
		testutil.Logger(t).Leveled(slog.LevelCritical),
		coordinatee,
		WithCoordinationAttemptLifecycle(lifecycle),
		WithAuthorityChallengeOwner(owner),
		WithCoordinationAttemptObserver(observer),
	)
	coordination := controller.New(attempt)
	_ = testutil.TryReceive(ctx, t, lifecycle.started)
	tickerCall := tickerTrap.MustWait(ctx)
	tickerCall.MustRelease(ctx)

	require.Equal(t, int32(1), testutil.TryReceive(ctx, t, owner.createdCh))
	immediate := testutil.TryReceive(ctx, t, requests)
	require.NotNil(t, immediate.GetAuthorityChallenge())
	clock.Advance(AuthorityChallengeCadence).MustWait(ctx)
	require.Equal(t, int32(2), testutil.TryReceive(ctx, t, owner.createdCh))
	close(releaseImmediateSend)
	periodic := testutil.TryReceive(ctx, t, requests)
	require.NotNil(t, periodic.GetAuthorityChallenge())
	require.Equal(t, int32(2), owner.created.Load())

	testutil.RequireSend(ctx, t, responses, &proto.CoordinateResponse{
		AuthoritySnapshot: &proto.CoordinateResponse_AuthoritySnapshot{Nonce: []byte("nonce")},
		PeerUpdates: []*proto.CoordinateResponse_PeerUpdate{{
			Id:   UUIDToByteSlice(uuid.New()),
			Kind: proto.CoordinateResponse_PeerUpdate_NODE,
		}},
	})
	_ = testutil.TryReceive(ctx, t, peerApplied)
	orderMu.Lock()
	require.Equal(t, []string{"snapshot", "peers"}, order)
	orderMu.Unlock()

	close(responses)
	require.ErrorIs(t, testutil.TryReceive(ctx, t, coordination.Wait()), io.EOF)
	_ = testutil.TryReceive(ctx, t, lifecycle.finished)
	result := testutil.TryReceive(ctx, t, observer.results)
	require.Equal(t, CoordinationAttemptResultNetwork, result.Kind)
}

func TestControllerRedialWaitsForAttemptCleanup(t *testing.T) {
	t.Parallel()
	testCtx := testutil.Context(t, testutil.WaitShort)
	ctx, cancel := context.WithCancel(testCtx)
	defer cancel()
	peerLossStarted := make(chan struct{})
	releasePeerLoss := make(chan struct{})
	coordinatee := &attemptTestCoordinatee{setAllPeersLost: func() {
		close(peerLossStarted)
		<-releasePeerLoss
	}}
	dialer := &attemptTestDialer{attempts: make(chan int, 2)}
	dialer.dial = func(ctx context.Context, attempt int) (ControlProtocolClients, error) {
		if attempt == 1 {
			return ControlProtocolClients{
				Closer: &attemptTestCloser{},
				Coordinator: &attemptTestCoordinatorClient{recv: func() (*proto.CoordinateResponse, error) {
					return nil, io.ErrUnexpectedEOF
				}},
			}, nil
		}
		<-ctx.Done()
		return ControlProtocolClients{}, ctx.Err()
	}
	logger := testutil.Logger(t).Leveled(slog.LevelCritical)
	controller := NewController(logger, dialer)
	controller.CoordCtrl = NewAgentCoordinationController(logger, coordinatee)
	controller.Run(ctx)
	require.Equal(t, 1, testutil.TryReceive(testCtx, t, dialer.attempts))
	_ = testutil.TryReceive(testCtx, t, peerLossStarted)
	select {
	case attempt := <-dialer.attempts:
		t.Fatalf("redialed as attempt %d before peer-loss cleanup completed", attempt)
	default:
	}

	close(releasePeerLoss)
	require.Equal(t, 2, testutil.TryReceive(testCtx, t, dialer.attempts))
	cancel()
	_ = testutil.TryReceive(testCtx, t, controller.Closed())
}

func TestControllerGracefulShutdownBlockedAttemptStates(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"construction", "resynchronization", "active_sender"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			testCtx := testutil.Context(t, testutil.WaitShort)
			ctx, cancel := context.WithCancel(testCtx)
			defer cancel()
			clock := quartz.NewMock(t)
			gracefulTimeout := 5 * time.Second
			gracefulTimerTrap := clock.Trap().NewTimer(
				"tailnetAPIClient",
				"gracefulTimeout",
			)
			defer gracefulTimerTrap.Close()
			transportClosed := make(chan struct{})
			sendStarted := make(chan struct{})
			var sendStartedOnce sync.Once
			var sendCalls atomic.Int32
			client := &attemptTestCoordinatorClient{
				send: func(*proto.CoordinateRequest) error {
					sendCalls.Add(1)
					sendStartedOnce.Do(func() { close(sendStarted) })
					<-transportClosed
					return net.ErrClosed
				},
				recv: func() (*proto.CoordinateResponse, error) {
					<-transportClosed
					return nil, net.ErrClosed
				},
			}
			closer := &attemptTestCloser{close: func() error {
				close(transportClosed)
				return nil
			}}
			dialer := &attemptTestDialer{attempts: make(chan int, 1)}
			dialer.dial = func(
				context.Context,
				int,
			) (ControlProtocolClients, error) {
				return ControlProtocolClients{
					Closer:      closer,
					Coordinator: client,
				}, nil
			}
			coordinatee := &attemptTestCoordinatee{callbackSet: make(chan struct{})}
			logger := testutil.Logger(t).Leveled(slog.LevelCritical)
			var coordinationController CoordinationController
			switch state {
			case "construction":
				basic := &BasicCoordinationController{
					Logger:      logger,
					Coordinatee: coordinatee,
				}
				coordinationController = &attemptTestCoordinationController{new: func(
					client CoordinatorClient,
				) CloserWaiter {
					_ = client.Send(&proto.CoordinateRequest{})
					return basic.New(client)
				}}
			case "resynchronization":
				tunnelController := NewTunnelSrcCoordController(logger, coordinatee)
				tunnelController.AddDestination(uuid.New())
				coordinationController = tunnelController
			case "active_sender":
				coordinationController = NewAgentCoordinationController(logger, coordinatee)
			}

			controller := NewController(
				logger,
				dialer,
				WithTestClock(clock),
				WithGracefulTimeout(gracefulTimeout),
			)
			controller.CoordCtrl = coordinationController
			controller.Run(ctx)
			require.Equal(t, 1, testutil.TryReceive(testCtx, t, dialer.attempts))
			if state == "active_sender" {
				_ = testutil.TryReceive(testCtx, t, coordinatee.callbackSet)
				go coordinatee.getNodeCallback()(&Node{PreferredDERP: 1})
			}
			_ = testutil.TryReceive(testCtx, t, sendStarted)

			cancel()
			timerCall := gracefulTimerTrap.MustWait(testCtx)
			timerCall.MustRelease(testCtx)
			clock.Advance(gracefulTimeout).MustWait(testCtx)
			_ = testutil.TryReceive(testCtx, t, controller.Closed())
			require.Equal(t, int32(1), closer.calls.Load())
			require.Equal(t, int32(1), sendCalls.Load(), "failed attempts must not send Disconnect")
		})
	}
}

func TestControllerShutdownDuringDial(t *testing.T) {
	t.Parallel()
	testCtx := testutil.Context(t, testutil.WaitShort)
	ctx, cancel := context.WithCancel(testCtx)
	dialStarted := make(chan struct{})
	dialer := &attemptTestDialer{attempts: make(chan int, 1)}
	dialer.dial = func(ctx context.Context, _ int) (ControlProtocolClients, error) {
		close(dialStarted)
		<-ctx.Done()
		return ControlProtocolClients{}, ctx.Err()
	}
	controller := NewController(testutil.Logger(t), dialer)
	controller.Run(ctx)
	_ = testutil.TryReceive(testCtx, t, dialStarted)
	cancel()
	_ = testutil.TryReceive(testCtx, t, controller.Closed())
}

type attemptTestCoordinatorClient struct {
	close func() error
	send  func(*proto.CoordinateRequest) error
	recv  func() (*proto.CoordinateResponse, error)
}

func (c *attemptTestCoordinatorClient) Close() error {
	if c.close == nil {
		return nil
	}
	return c.close()
}

func (c *attemptTestCoordinatorClient) Send(request *proto.CoordinateRequest) error {
	if c.send == nil {
		return nil
	}
	return c.send(request)
}

func (c *attemptTestCoordinatorClient) Recv() (*proto.CoordinateResponse, error) {
	if c.recv == nil {
		return nil, io.EOF
	}
	return c.recv()
}

type attemptTestCloser struct {
	calls atomic.Int32
	close func() error
}

func (c *attemptTestCloser) Close() error {
	c.calls.Add(1)
	if c.close == nil {
		return nil
	}
	return c.close()
}

type attemptTestObserver struct {
	results chan CoordinationAttemptResult
}

func (o *attemptTestObserver) ObserveCoordinationAttempt(result CoordinationAttemptResult) {
	o.results <- result
}

type attemptTestLifecycle struct {
	started  chan CoordinationAttemptAborter
	finished chan struct{}
}

func (l *attemptTestLifecycle) CoordinationAttemptStarted(aborter CoordinationAttemptAborter) {
	l.started <- aborter
}

func (l *attemptTestLifecycle) CoordinationAttemptFinished() {
	l.finished <- struct{}{}
}

type attemptTestAuthorityOwner struct {
	created   atomic.Int32
	createdCh chan int32
	apply     func(*proto.CoordinateResponse_AuthoritySnapshot) bool
}

func (o *attemptTestAuthorityOwner) CreateAuthorityChallenge() (
	*proto.CoordinateRequest_AuthorityChallenge,
	error,
) {
	created := o.created.Add(1)
	if o.createdCh != nil {
		o.createdCh <- created
	}
	return &proto.CoordinateRequest_AuthorityChallenge{Nonce: make([]byte, 32)}, nil
}

func (o *attemptTestAuthorityOwner) ApplyAuthoritySnapshot(
	snapshot *proto.CoordinateResponse_AuthoritySnapshot,
) bool {
	return o.apply(snapshot)
}

type attemptTestCoordinatee struct {
	mu              sync.Mutex
	nodeCallback    func(*Node)
	callbackSet     chan struct{}
	callbackSetOnce sync.Once
	updatePeers     func([]*proto.CoordinateResponse_PeerUpdate) error
	setAllPeersLost func()
}

func (c *attemptTestCoordinatee) UpdatePeers(updates []*proto.CoordinateResponse_PeerUpdate) error {
	if c.updatePeers == nil {
		return nil
	}
	return c.updatePeers(updates)
}

func (c *attemptTestCoordinatee) SetAllPeersLost() {
	if c.setAllPeersLost != nil {
		c.setAllPeersLost()
	}
}

func (*attemptTestCoordinatee) SetTunnelDestination(uuid.UUID) {}

func (c *attemptTestCoordinatee) SetNodeCallback(callback func(*Node)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodeCallback = callback
	if c.callbackSet != nil && callback != nil {
		c.callbackSetOnce.Do(func() { close(c.callbackSet) })
	}
}

func (c *attemptTestCoordinatee) getNodeCallback() func(*Node) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodeCallback
}

func newAttemptTestResultObserver(
	t *testing.T,
) (*coordinationAttempt, *attemptTestObserver) {
	t.Helper()
	observer := &attemptTestObserver{results: make(chan CoordinationAttemptResult, 1)}
	attempt := newCoordinationAttempt(
		&attemptTestCoordinatorClient{},
		&attemptTestCloser{},
		quartz.NewReal(),
		CoordinateSendWatchdog,
	)
	attempt.setObserver(observer)
	return attempt, observer
}

func firstAttemptTestResponse(
	calls *atomic.Int32,
	response *proto.CoordinateResponse,
	transportClosed <-chan struct{},
) func() (*proto.CoordinateResponse, error) {
	return func() (*proto.CoordinateResponse, error) {
		if calls.Add(1) == 1 {
			return response, nil
		}
		<-transportClosed
		return nil, net.ErrClosed
	}
}

type attemptTestDialer struct {
	mu       sync.Mutex
	attemptN int
	attempts chan int
	dial     func(context.Context, int) (ControlProtocolClients, error)
}

type attemptTestCoordinationController struct {
	new func(CoordinatorClient) CloserWaiter
}

func (c *attemptTestCoordinationController) New(client CoordinatorClient) CloserWaiter {
	return c.new(client)
}

func (d *attemptTestDialer) Dial(
	ctx context.Context,
	_ ResumeTokenController,
) (ControlProtocolClients, error) {
	d.mu.Lock()
	d.attemptN++
	attempt := d.attemptN
	d.mu.Unlock()
	select {
	case d.attempts <- attempt:
	case <-ctx.Done():
		return ControlProtocolClients{}, ctx.Err()
	}
	return d.dial(ctx, attempt)
}

func newFrameDropPipe(
	t *testing.T,
	clientToServer bool,
	serverToClient bool,
) (clientConn net.Conn, serverConn net.Conn) {
	t.Helper()
	clientConn, clientProxy := net.Pipe()
	serverConn, serverProxy := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = clientProxy.Close()
		_ = serverConn.Close()
		_ = serverProxy.Close()
	})
	pump := func(destination io.Writer, source io.Reader, forward bool) {
		if !forward {
			destination = io.Discard
		}
		_, _ = io.Copy(destination, source)
	}
	go pump(serverProxy, clientProxy, clientToServer)
	go pump(clientProxy, serverProxy, serverToClient)
	return clientConn, serverConn
}
