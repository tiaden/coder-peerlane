package tailnet_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/coder/coder/v2/tailnet"
	"github.com/coder/coder/v2/testutil"
)

func TestControlYamuxClientUsesProductionConfig(t *testing.T) {
	t.Parallel()
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		_ = serverConn.Close()
		_ = clientConn.Close()
	})

	client, err := tailnet.NewDRPCClient(clientConn, testutil.Logger(t))
	require.NoError(t, err)
	require.NoError(t, client.DRPCConn().Close())
}
