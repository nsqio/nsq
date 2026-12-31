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
	once sync.Once
	nsqd *nsqd.NSQD
}

func main() {
	setDefaultLogger(lg.FormatText, "[nsqd] ")

	prg := &program{}
	if err := svc.Run(prg, syscall.SIGINT, syscall.SIGTERM); err != nil {
		logFatal("failed to run service", "error", err)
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
	setDefaultLogger(flagSet.Lookup("log-format").Value.String(), flagSet.Lookup("log-prefix").Value.String())

	var cfg config
	configFile := flagSet.Lookup("config").Value.String()
	if configFile != "" {
		_, err := toml.DecodeFile(configFile, &cfg)
		if err != nil {
			logFatal("failed to load config file", "path", configFile, "error", err)
		}
	}
	cfg.Validate()

	options.Resolve(opts, flagSet, cfg)
	opts.Logger = setDefaultLogger(opts.LogFormat, opts.LogPrefix)
	applyBackwardCompatibility(opts, flagSet, cfg)

	nsqd, err := nsqd.New(opts)
	if err != nil {
		logFatal("failed to instantiate nsqd", "error", err)
	}
	p.nsqd = nsqd

	return nil
}

func (p *program) Start() error {
	err := p.nsqd.LoadMetadata()
	if err != nil {
		logFatal("failed to load metadata", "error", err)
	}
	err = p.nsqd.PersistMetadata()
	if err != nil {
		logFatal("failed to persist metadata", "error", err)
	}

	go func() {
		err := p.nsqd.Main()
		if err != nil {
			if stopErr := p.Stop(); stopErr != nil {
				logFatal("failed to stop nsqd", "error", stopErr)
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

// setDefaultLogger configures the logger used by this process
func setDefaultLogger(format string, prefix string) *slog.Logger {
	// opts.LogLevel is applied by nsqd, as it can change at runtime
	logger, err := lg.SetDefault(format, prefix, slog.LevelDebug)
	if err != nil {
		logFatal("failed to configure logging", "error", err)
	}
	return logger
}

func logFatal(msg string, args ...any) {
	lg.Fatal(slog.Default(), msg, args...)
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
