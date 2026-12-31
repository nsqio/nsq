package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/BurntSushi/toml"
	"github.com/judwhite/go-svc"
	"github.com/mreiferson/go-options"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/version"
	"github.com/nsqio/nsq/nsqlookupd"
)

func nsqlookupdFlagSet(opts *nsqlookupd.Options) *flag.FlagSet {
	flagSet := flag.NewFlagSet("nsqlookupd", flag.ExitOnError)

	flagSet.String("config", "", "path to config file")
	flagSet.Bool("version", false, "print version string")

	logLevel := opts.LogLevel
	flagSet.Var(&logLevel, "log-level", "set log verbosity: debug, info, warn, error, or fatal")
	flagSet.String("log-prefix", "[nsqlookupd] ", "log message prefix")
	flagSet.String("log-format", opts.LogFormat, "log output format: text or json")
	flagSet.Bool("verbose", false, "[deprecated] has no effect, use --log-level")

	flagSet.String("tcp-address", opts.TCPAddress, "<addr>:<port> to listen on for TCP clients")
	flagSet.String("http-address", opts.HTTPAddress, "<addr>:<port> to listen on for HTTP clients")
	flagSet.String("broadcast-address", opts.BroadcastAddress, "address of this lookupd node, (default to the OS hostname)")

	flagSet.Duration("inactive-producer-timeout", opts.InactiveProducerTimeout, "duration of time a producer will remain in the active list since its last ping")
	flagSet.Duration("tombstone-lifetime", opts.TombstoneLifetime, "duration of time a producer will remain tombstoned if registration remains")

	return flagSet
}

type program struct {
	logger     *slog.Logger
	once       sync.Once
	nsqlookupd *nsqlookupd.NSQLookupd
}

func main() {
	// used until the logging options are known
	prg := &program{logger: lg.NewText(os.Stderr, "[nsqlookupd] ", slog.LevelDebug)}
	if err := svc.Run(prg, syscall.SIGINT, syscall.SIGTERM); err != nil {
		lg.Fatal(prg.logger, "failed to run service", "error", err)
	}
}

func (p *program) Init(env svc.Environment) error {
	if env.IsWindowsService() {
		dir := filepath.Dir(os.Args[0])
		return os.Chdir(dir)
	}
	return nil
}

func (p *program) Start() error {
	opts := nsqlookupd.NewOptions()

	flagSet := nsqlookupdFlagSet(opts)
	if err := flagSet.Parse(os.Args[1:]); err != nil {
		return err
	}

	if flagSet.Lookup("version").Value.(flag.Getter).Get().(bool) {
		fmt.Println(version.String("nsqlookupd"))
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
	nsqlookupd, err := nsqlookupd.New(opts)
	if err != nil {
		lg.Fatal(p.logger, "failed to instantiate nsqlookupd", "error", err)
	}
	p.nsqlookupd = nsqlookupd

	go func() {
		err := p.nsqlookupd.Main()
		if err != nil {
			if stopErr := p.Stop(); stopErr != nil {
				lg.Fatal(p.logger, "failed to stop nsqlookupd", "error", stopErr)
			}
			os.Exit(1)
		}
	}()

	return nil
}

func (p *program) Stop() error {
	p.once.Do(func() {
		p.nsqlookupd.Exit()
	})
	return nil
}

// setLogger replaces p.logger with one configured by the logging options
func (p *program) setLogger(format string, prefix string) {
	// opts.LogLevel is applied by nsqlookupd, as it can change at runtime
	logger, err := lg.New(os.Stderr, format, prefix, slog.LevelDebug)
	if err != nil {
		lg.Fatal(p.logger, "failed to configure logging", "error", err)
	}
	lg.CaptureStdLog(logger)
	p.logger = logger
}
