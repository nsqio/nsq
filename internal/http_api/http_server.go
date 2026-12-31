package http_api

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
)

func Serve(listener net.Listener, handler http.Handler, proto string, logger *slog.Logger) error {
	logger = logger.With("proto", proto, "addr", listener.Addr().String())
	logger.Info("listening")

	server := &http.Server{
		Handler:  handler,
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	err := server.Serve(listener)
	// theres no direct way to detect this error because it is not exposed
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("http.Serve() error - %s", err)
	}

	logger.Info("closing")

	return nil
}
