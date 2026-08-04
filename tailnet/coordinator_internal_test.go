package tailnet

import (
	"bytes"
	"context"
	"flag"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/xerrors"

	"github.com/coder/coder/v2/tailnet/proto"
	"github.com/coder/coder/v2/testutil"
)

// UpdateGoldenFiles indicates golden files should be updated.
// To update the golden files:
// make gen/golden-files
var UpdateGoldenFiles = flag.Bool("update", false, "update .golden files")

func TestDebugTemplate(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("newlines screw up golden files on windows")
	}
	p1 := uuid.MustParse("01000000-2222-2222-2222-222222222222")
	p2 := uuid.MustParse("02000000-2222-2222-2222-222222222222")
	in := HTMLDebug{
		Peers: []HTMLPeer{
			{
				Name:         "Peer 1",
				ID:           p1,
				LastWriteAge: 5 * time.Second,
				Node:         `id:1 preferred_derp:999 endpoints:"192.168.0.49:4449"`,
				CreatedAge:   87 * time.Second,
				Overwrites:   0,
			},
			{
				Name:         "Peer 2",
				ID:           p2,
				LastWriteAge: 7 * time.Second,
				Node:         `id:2 preferred_derp:999 endpoints:"192.168.0.33:4449"`,
				CreatedAge:   time.Hour,
				Overwrites:   2,
			},
		},
		Tunnels: []HTMLTunnel{
			{
				Src: p1,
				Dst: p2,
			},
		},
	}
	buf := new(bytes.Buffer)
	err := debugTempl.Execute(buf, in)
	require.NoError(t, err)
	actual := buf.Bytes()

	goldenPath := filepath.Join("testdata", "debug.golden.html")
	if *UpdateGoldenFiles {
		t.Logf("update golden file %s", goldenPath)
		err := os.WriteFile(goldenPath, actual, 0o600)
		require.NoError(t, err, "update golden file")
	}

	expected, err := os.ReadFile(goldenPath)
	require.NoError(t, err, "read golden file, run \"make gen/golden-files\" and commit the changes")

	require.Equal(
		t, string(expected), string(actual),
		"golden file mismatch: %s, run \"make gen/golden-files\", verify and commit the changes",
		goldenPath,
	)
}

func TestCoreAuthorityChallenge(t *testing.T) {
	t.Parallel()

	t.Run("AuthorizationFirst", func(t *testing.T) {
		t.Parallel()

		c, requester, requesterResponses := newCoordinatorTestCore(t, 1)
		denied := xerrors.New("denied")
		requester.auth = coordinatorTestAuth(func(context.Context, *proto.CoordinateRequest) error {
			return denied
		})
		err := c.handleRequest(context.Background(), requester, &proto.CoordinateRequest{
			AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{},
		})
		require.ErrorIs(t, err, denied)
		require.Empty(t, requesterResponses)
	})

	t.Run("NonceLength", func(t *testing.T) {
		t.Parallel()

		for _, size := range []int{0, 31, 33} {
			t.Run(strconv.Itoa(size), func(t *testing.T) {
				t.Parallel()

				c, requester, requesterResponses := newCoordinatorTestCore(t, 1)
				err := c.handleRequest(context.Background(), requester, &proto.CoordinateRequest{
					AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{
						Nonce: make([]byte, size),
					},
				})
				require.ErrorContains(t, err, "exactly 32 bytes")
				require.Empty(t, requesterResponses)
			})
		}
	})

	t.Run("Snapshot", func(t *testing.T) {
		t.Parallel()

		c, requester, requesterResponses := newCoordinatorTestCore(t, 1)
		first, _ := addCoordinatorTestPeer(c, uuid.MustParse("10000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
		second, _ := addCoordinatorTestPeer(c, uuid.MustParse("02000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
		withoutNode, _ := addCoordinatorTestPeer(c, uuid.MustParse("03000000-0000-0000-0000-000000000000"), nil, 1)
		unrelated, _ := addCoordinatorTestPeer(c, uuid.MustParse("08000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
		removed := uuid.MustParse("04000000-0000-0000-0000-000000000000")

		c.tunnels.add(requester.id, first.id)
		c.tunnels.add(second.id, requester.id)
		c.tunnels.add(requester.id, withoutNode.id)
		c.tunnels.add(requester.id, removed)
		require.NotNil(t, unrelated.node)

		nonce := bytes.Repeat([]byte{0x5a}, 32)
		wantNonce := bytes.Clone(nonce)
		err := c.handleRequest(context.Background(), requester, &proto.CoordinateRequest{
			AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{Nonce: nonce},
		})
		require.NoError(t, err)
		nonce[0] = 0

		response := <-requesterResponses
		snapshot := response.GetAuthoritySnapshot()
		require.NotNil(t, snapshot)
		require.Equal(t, wantNonce, snapshot.GetNonce())
		require.Equal(t, [][]byte{
			UUIDToByteSlice(second.id),
			UUIDToByteSlice(first.id),
		}, snapshot.GetPeerIds())
	})

	t.Run("ReplayNeutral", func(t *testing.T) {
		t.Parallel()

		c, requester, requesterResponses := newCoordinatorTestCore(t, 2)
		peer, _ := addCoordinatorTestPeer(c, uuid.MustParse("02000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
		c.tunnels.add(requester.id, peer.id)
		req := &proto.CoordinateRequest{
			AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{
				Nonce: bytes.Repeat([]byte{0x7b}, 32),
			},
		}

		require.NoError(t, c.handleRequest(context.Background(), requester, req))
		require.NoError(t, c.handleRequest(context.Background(), requester, req))
		first := (<-requesterResponses).GetAuthoritySnapshot()
		second := (<-requesterResponses).GetAuthoritySnapshot()
		require.NotNil(t, first)
		require.NotNil(t, second)
		require.Equal(t, first.GetNonce(), second.GetNonce())
		require.Equal(t, first.GetPeerIds(), second.GetPeerIds())
	})

	t.Run("ResponseWouldBlock", func(t *testing.T) {
		t.Parallel()

		c, requester, requesterResponses := newCoordinatorTestCore(t, 1)
		requester.resps <- &proto.CoordinateResponse{Error: "occupied"}
		err := c.handleRequest(context.Background(), requester, &proto.CoordinateRequest{
			AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{
				Nonce: make([]byte, 32),
			},
		})
		require.ErrorIs(t, err, ErrWouldBlock)
		require.Len(t, requesterResponses, 1)
	})
}

func TestCoordinatorPeerRemover(t *testing.T) {
	t.Parallel()

	t.Run("Disconnected", func(t *testing.T) {
		t.Parallel()

		c, requester, requesterResponses := newCoordinatorTestCore(t, 1)
		removed, removedResponses := addCoordinatorTestPeer(c, uuid.MustParse("02000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
		c.tunnels.add(requester.id, removed.id)
		requester.sent[removed.id] = removed.node
		coordinator := &coordinator{core: c}

		require.NoError(t, coordinator.RemovePeer(removed.id))
		response := <-requesterResponses
		require.Len(t, response.GetPeerUpdates(), 1)
		require.Equal(t, UUIDToByteSlice(removed.id), response.GetPeerUpdates()[0].GetId())
		require.Equal(t, proto.CoordinateResponse_PeerUpdate_DISCONNECTED, response.GetPeerUpdates()[0].GetKind())
		_, ok := <-removedResponses
		require.False(t, ok)
		require.ErrorIs(t, coordinator.RemovePeer(removed.id), ErrAlreadyRemoved)
	})

	t.Run("NotFound", func(t *testing.T) {
		t.Parallel()

		c, _, _ := newCoordinatorTestCore(t, 1)
		coordinator := &coordinator{core: c}
		require.ErrorIs(t, coordinator.RemovePeer(uuid.New()), ErrAlreadyRemoved)
	})

	t.Run("Closed", func(t *testing.T) {
		t.Parallel()

		coordinator := NewCoordinator(testutil.Logger(t))
		remover, ok := coordinator.(CoordinatorPeerRemover)
		require.True(t, ok)
		require.NoError(t, coordinator.Close())
		require.ErrorIs(t, remover.RemovePeer(uuid.New()), ErrClosed)
	})
}

func TestAuthoritySnapshotRemovalBarrier(t *testing.T) {
	t.Parallel()

	t.Run("Concurrent", func(t *testing.T) {
		t.Parallel()

		for range 32 {
			c, requester, requesterResponses := newCoordinatorTestCore(t, 2)
			removed, _ := addCoordinatorTestPeer(c, uuid.MustParse("02000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
			c.tunnels.add(requester.id, removed.id)
			requester.sent[removed.id] = removed.node
			coordinator := &coordinator{core: c}
			request := &proto.CoordinateRequest{
				AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{
					Nonce: make([]byte, 32),
				},
			}

			c.mutex.Lock()
			start := make(chan struct{})
			errs := make(chan error, 2)
			go func() {
				<-start
				errs <- c.handleRequest(context.Background(), requester, request)
			}()
			go func() {
				<-start
				errs <- coordinator.RemovePeer(removed.id)
			}()
			close(start)
			c.mutex.Unlock()

			ctx := testutil.Context(t, testutil.WaitShort)
			require.NoError(t, testutil.RequireReceive(ctx, t, errs))
			require.NoError(t, testutil.RequireReceive(ctx, t, errs))

			snapshotIndex := -1
			disconnectIndex := -1
			snapshotContainsRemoved := false
			for index := range 2 {
				response := testutil.RequireReceive(ctx, t, requesterResponses)
				if snapshot := response.GetAuthoritySnapshot(); snapshot != nil {
					snapshotIndex = index
					snapshotContainsRemoved = len(snapshot.GetPeerIds()) == 1
					if snapshotContainsRemoved {
						require.Equal(t, UUIDToByteSlice(removed.id), snapshot.GetPeerIds()[0])
					}
					continue
				}
				require.Len(t, response.GetPeerUpdates(), 1)
				require.Equal(t, proto.CoordinateResponse_PeerUpdate_DISCONNECTED, response.GetPeerUpdates()[0].GetKind())
				disconnectIndex = index
			}

			require.NotEqual(t, -1, snapshotIndex)
			require.NotEqual(t, -1, disconnectIndex)
			if snapshotContainsRemoved {
				require.Less(t, snapshotIndex, disconnectIndex)
			} else {
				require.Less(t, disconnectIndex, snapshotIndex)
			}
		}
	})

	t.Run("ChallengeAfterRemoval", func(t *testing.T) {
		t.Parallel()

		c, requester, requesterResponses := newCoordinatorTestCore(t, 2)
		removed, _ := addCoordinatorTestPeer(c, uuid.MustParse("02000000-0000-0000-0000-000000000000"), coordinatorTestNode(), 1)
		c.tunnels.add(requester.id, removed.id)
		requester.sent[removed.id] = removed.node
		coordinator := &coordinator{core: c}
		require.NoError(t, coordinator.RemovePeer(removed.id))
		disconnect := <-requesterResponses
		require.Equal(t, proto.CoordinateResponse_PeerUpdate_DISCONNECTED, disconnect.GetPeerUpdates()[0].GetKind())

		err := c.handleRequest(context.Background(), requester, &proto.CoordinateRequest{
			AuthorityChallenge: &proto.CoordinateRequest_AuthorityChallenge{
				Nonce: make([]byte, 32),
			},
		})
		require.NoError(t, err)
		snapshot := (<-requesterResponses).GetAuthoritySnapshot()
		require.NotNil(t, snapshot)
		require.Empty(t, snapshot.GetPeerIds())
	})
}

func newCoordinatorTestCore(t *testing.T, responseBuffer int) (*core, *peer, chan *proto.CoordinateResponse) {
	t.Helper()

	c := newCore(testutil.Logger(t))
	requester, responses := addCoordinatorTestPeer(
		c,
		uuid.MustParse("01000000-0000-0000-0000-000000000000"),
		coordinatorTestNode(),
		responseBuffer,
	)
	return c, requester, responses
}

func addCoordinatorTestPeer(
	c *core,
	id uuid.UUID,
	node *proto.Node,
	responseBuffer int,
) (*peer, chan *proto.CoordinateResponse) {
	responses := make(chan *proto.CoordinateResponse, responseBuffer)
	p := &peer{
		logger: c.logger,
		id:     id,
		node:   node,
		resps:  responses,
		auth:   SingleTailnetCoordinateeAuth{},
		sent:   make(map[uuid.UUID]*proto.Node),
	}
	c.peers[id] = p
	return p, responses
}

func coordinatorTestNode() *proto.Node {
	return &proto.Node{PreferredDerp: 1}
}

type coordinatorTestAuth func(context.Context, *proto.CoordinateRequest) error

func (a coordinatorTestAuth) Authorize(ctx context.Context, req *proto.CoordinateRequest) error {
	return a(ctx, req)
}
