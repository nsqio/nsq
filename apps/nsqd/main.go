package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"syscall"

	"github.com/BurntSushi/toml"
	"github.com/judwhite/go-svc"
	"github.com/mreiferson/go-options"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/version"
	"github.com/nsqio/nsq/nsqd"
)

type program struct {
	logger *slog.Logger
	once   sync.Once
	nsqd   *nsqd.NSQD
}

func main() {
	// used until the logging options are known
	prg := &program{logger: lg.NewText(os.Stderr, "[nsqd] ", slog.LevelDebug)}
	if err := svc.Run(prg, syscall.SIGINT, syscall.SIGTERM); err != nil {
		lg.Fatal(prg.logger, "failed to run service", "error", err)
	}
}

func (p *program) Init(env svc.Environment) error {
	opts := nsqd.NewOptions()

	flagSet := nsqdFlagSet(opts)
	if err := flagSet.Parse(os.Args[1:]); err != nil {
		return err
	}

	if flagSet.Lookup("version").Value.(flag.Getter).Get().(bool) {
		fmt.Println(version.String("nsqd"))
		os.Exit(0)
	}

	// errors reading the config file use the format asked for on the command line
	p.setLogger(flagSet.Lookup("log-format").Value.String(), flagSet.Lookup("log-prefix").Value.String())

	var cfg config
	configFile := flagSet.Lookup("config").Value.String()
	if configFile != "" {
		_, err := toml.DecodeFile(configFile, &cfg)
		if err != nil {
			lg.Fatal(p.logger, "failed to load config file", "path", configFile, "error", err)
		}
	}
	if err := cfg.Validate(); err != nil {
		lg.Fatal(p.logger, "invalid config file", "error", err)
	}

	options.Resolve(opts, flagSet, cfg)
	p.setLogger(opts.LogFormat, opts.LogPrefix)
	opts.Logger = p.logger
	applyBackwardCompatibility(opts, flagSet, cfg)

	nsqd, err := nsqd.New(opts)
	if err != nil {
		lg.Fatal(p.logger, "failed to instantiate nsqd", "error", err)
	}
	p.nsqd = nsqd

	return nil
}

func (p *program) Start() error {
	err := p.nsqd.LoadMetadata()
	if err != nil {
		lg.Fatal(p.logger, "failed to load metadata", "error", err)
	}
	err = p.nsqd.PersistMetadata()
	if err != nil {
		lg.Fatal(p.logger, "failed to persist metadata", "error", err)
	}

	go func() {
		err := p.nsqd.Main()
		if err != nil {
			if stopErr := p.Stop(); stopErr != nil {
				lg.Fatal(p.logger, "failed to stop nsqd", "error", stopErr)
			}
			os.Exit(1)
		}
	}()

	return nil
}

func (p *program) Stop() error {
	p.once.Do(func() {
		p.nsqd.Exit()
	})
	return nil
}

func (p *program) Handle(s os.Signal) error {
	return svc.ErrStop
}

// Context returns a context that will be canceled when nsqd initiates the shutdown
func (p *program) Context() context.Context {
	return p.nsqd.Context()
}

// applyBackwardCompatibility applies backward compatibility rules to options after flag resolution
func applyBackwardCompatibility(opts *nsqd.Options, flagSet *flag.FlagSet, cfg config) {
	// when max-defer-timeout was not explicitly set, refer to the max-req-timeout value
	_, deferTimeoutSet := cfg["max_defer_timeout"]
	flagSet.Visit(func(f *flag.Flag) {
		if f.Name == "max-defer-timeout" {
			deferTimeoutSet = true
		}
	})
	if !deferTimeoutSet {
		opts.MaxDeferTimeout = opts.MaxReqTimeout
	}

	// ... other backward compatibility rules can be added here
}

// setLogger replaces p.logger with one configured by the logging options
func (p *program) setLogger(format string, prefix string) {
	// opts.LogLevel is applied by nsqd, as it can change at runtime
	logger, err := lg.New(os.Stderr, format, prefix, slog.LevelDebug)
	if err != nil {
		lg.Fatal(p.logger, "failed to configure logging", "error", err)
	}
	lg.CaptureStdLog(logger)
	p.logger = logger
}
