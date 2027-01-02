package nsqlookupd

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"

	"github.com/nsqio/nsq/internal/http_api"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/protocol"
	"github.com/nsqio/nsq/internal/util"
	"github.com/nsqio/nsq/internal/version"
)

type NSQLookupd struct {
	sync.RWMutex
	opts         *Options
	tcpListener  net.Listener
	httpListener net.Listener
	tcpServer    *tcpServer
	waitGroup    util.WaitGroupWrapper
	DB           *RegistrationDB
	logger       *slog.Logger
}

func New(opts *Options) (*NSQLookupd, error) {
	var err error

	logger := opts.Logger
	if logger == nil {
		var err error
		// opts.LogLevel is applied below, as it can change at runtime
		logger, err = lg.New(os.Stderr, opts.LogFormat, opts.LogPrefix, slog.LevelDebug)
		if err != nil {
			return nil, err
		}
		opts.Logger = logger
	}
	l := &NSQLookupd{
		opts:   opts,
		DB:     NewRegistrationDB(),
		logger: lg.WithLevel(logger, opts.LogLevel),
	}

	l.logger.Info(version.String("nsqlookupd"))

	l.tcpServer = &tcpServer{nsqlookupd: l}
	l.tcpListener, err = net.Listen("tcp", opts.TCPAddress)
	if err != nil {
		return nil, fmt.Errorf("listen (%s) failed - %s", opts.TCPAddress, err)
	}
	l.httpListener, err = net.Listen("tcp", opts.HTTPAddress)
	if err != nil {
		return nil, fmt.Errorf("listen (%s) failed - %s", opts.HTTPAddress, err)
	}

	return l, nil
}

// Main starts an instance of nsqlookupd and returns an
// error if there was a problem starting up.
func (l *NSQLookupd) Main() error {
	exitCh := make(chan error)
	var once sync.Once
	exitFunc := func(err error) {
		once.Do(func() {
			if err != nil {
				l.logger.Log(context.Background(), lg.LevelFatal, "server failed", "error", err)
			}
			exitCh <- err
		})
	}

	l.waitGroup.Wrap(func() {
		exitFunc(protocol.TCPServer(l.tcpListener, l.tcpServer, l.logger))
	})
	httpServer := newHTTPServer(l)
	l.waitGroup.Wrap(func() {
		exitFunc(http_api.Serve(l.httpListener, httpServer, "HTTP", l.logger))
	})

	err := <-exitCh
	return err
}

func (l *NSQLookupd) RealTCPAddr() *net.TCPAddr {
	return l.tcpListener.Addr().(*net.TCPAddr)
}

func (l *NSQLookupd) RealHTTPAddr() *net.TCPAddr {
	return l.httpListener.Addr().(*net.TCPAddr)
}

func (l *NSQLookupd) Exit() {
	if l.tcpListener != nil {
		if err := l.tcpListener.Close(); err != nil {
			l.logger.Error("failed to close TCP listener", "error", err)
		}
	}

	if l.tcpServer != nil {
		l.tcpServer.Close()
	}

	if l.httpListener != nil {
		if err := l.httpListener.Close(); err != nil {
			l.logger.Error("failed to close HTTP listener", "error", err)
		}
	}
	l.waitGroup.Wait()
}
