package tailnet

import (
	"context"
	"net"

	"github.com/hashicorp/yamux"
	"golang.org/x/xerrors"

	"cdr.dev/slog/v3"
	"github.com/coder/coder/v2/codersdk/drpcsdk"
	"github.com/coder/coder/v2/tailnet/proto"
)

func NewDRPCClient(conn net.Conn, logger slog.Logger) (proto.DRPCTailnetClient, error) {
	return newDRPCClientWithTimings(conn, logger, defaultControlYamuxTimings())
}

func newDRPCClientWithTimings(
	conn net.Conn,
	logger slog.Logger,
	timings controlYamuxTimings,
) (proto.DRPCTailnetClient, error) {
	config, err := newControlYamuxConfig(
		timings,
		nil,
		slog.Stdlib(context.Background(), logger, slog.LevelInfo),
	)
	if err != nil {
		return nil, err
	}
	session, err := yamux.Client(conn, config)
	if err != nil {
		return nil, xerrors.Errorf("multiplex client: %w", err)
	}
	return proto.NewDRPCTailnetClient(drpcsdk.MultiplexedConn(session)), nil
}
