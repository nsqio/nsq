package protocol

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime"
	"sync"
)

type TCPHandler interface {
	Handle(net.Conn)
}

func TCPServer(listener net.Listener, handler TCPHandler, logger *slog.Logger) error {
	logger = logger.With("proto", "TCP", "addr", listener.Addr().String())
	logger.Info("listening")

	var wg sync.WaitGroup

	for {
		clientConn, err := listener.Accept()
		if err != nil {
			// net.Error.Temporary() is deprecated, but is valid for accept
			// this is a hack to avoid a staticcheck error
			if te, ok := err.(interface{ Temporary() bool }); ok && te.Temporary() {
				logger.Warn("temporary Accept() failure", "error", err)
				runtime.Gosched()
				continue
			}
			// theres no direct way to detect this error because it is not exposed
			if !errors.Is(err, net.ErrClosed) {
				return fmt.Errorf("listener.Accept() error - %s", err)
			}
			break
		}

		wg.Add(1)
		go func() {
			handler.Handle(clientConn)
			wg.Done()
		}()
	}

	// wait to return until all handler goroutines complete
	wg.Wait()

	logger.Info("closing")

	return nil
}
