package tailnet

import (
	"io"
	"time"

	"github.com/hashicorp/yamux"
	"golang.org/x/xerrors"
)

const (
	controlYamuxKeepAliveInterval = 30 * time.Second
	controlYamuxWriteTimeout      = 10 * time.Second
)

type controlYamuxTimings struct {
	keepAliveInterval time.Duration
	writeTimeout      time.Duration
}

func defaultControlYamuxTimings() controlYamuxTimings {
	return controlYamuxTimings{
		keepAliveInterval: controlYamuxKeepAliveInterval,
		writeTimeout:      controlYamuxWriteTimeout,
	}
}

func newControlYamuxConfig(
	timings controlYamuxTimings,
	logOutput io.Writer,
	logger yamux.Logger,
) (*yamux.Config, error) {
	config := yamux.DefaultConfig()
	// Control-loss bounds depend on these values even when Yamux currently
	// ships matching defaults.
	config.EnableKeepAlive = true
	config.KeepAliveInterval = timings.keepAliveInterval
	config.ConnectionWriteTimeout = timings.writeTimeout
	config.LogOutput = logOutput
	config.Logger = logger
	if err := yamux.VerifyConfig(config); err != nil {
		return nil, xerrors.Errorf("validate control yamux config: %w", err)
	}
	return config, nil
}
