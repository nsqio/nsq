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
	"github.com/nsqio/nsq/internal/app"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/version"
	"github.com/nsqio/nsq/nsqadmin"
)

func nsqadminFlagSet(opts *nsqadmin.Options) *flag.FlagSet {
	flagSet := flag.NewFlagSet("nsqadmin", flag.ExitOnError)

	flagSet.String("config", "", "path to config file")
	flagSet.Bool("version", false, "print version string")

	logLevel := opts.LogLevel
	flagSet.Var(&logLevel, "log-level", "set log verbosity: debug, info, warn, error, or fatal")
	flagSet.String("log-prefix", "[nsqadmin] ", "log message prefix")
	flagSet.String("log-format", opts.LogFormat, "log output format: text or json")
	flagSet.Bool("verbose", false, "[deprecated] has no effect, use --log-level")

	flagSet.String("http-address", opts.HTTPAddress, "<addr>:<port> to listen on for HTTP clients")
	flagSet.String("base-path", opts.BasePath, "URL base path")
	flagSet.String("dev-static-dir", opts.DevStaticDir, "(development use only)")

	flagSet.String("graphite-url", opts.GraphiteURL, "graphite HTTP address")
	flagSet.Bool("proxy-graphite", false, "proxy HTTP requests to graphite")

	flagSet.String("statsd-counter-format", opts.StatsdCounterFormat, "The counter stats key formatting applied by the implementation of statsd. If no formatting is desired, set this to an empty string.")
	flagSet.String("statsd-gauge-format", opts.StatsdGaugeFormat, "The gauge stats key formatting applied by the implementation of statsd. If no formatting is desired, set this to an empty string.")
	flagSet.String("statsd-prefix", opts.StatsdPrefix, "prefix used for keys sent to statsd (%s for host replacement, must match nsqd)")
	flagSet.Duration("statsd-interval", opts.StatsdInterval, "time interval nsqd is configured to push to statsd (must match nsqd)")

	flagSet.String("notification-http-endpoint", "", "HTTP endpoint (fully qualified) to which POST notifications of admin actions will be sent")

	flagSet.Duration("http-client-connect-timeout", opts.HTTPClientConnectTimeout, "timeout for HTTP connect")
	flagSet.Duration("http-client-request-timeout", opts.HTTPClientRequestTimeout, "timeout for HTTP request")

	flagSet.Bool("http-client-tls-insecure-skip-verify", false, "configure the HTTP client to skip verification of TLS certificates")
	flagSet.String("http-client-tls-root-ca-file", "", "path to CA file for the HTTP client")
	flagSet.String("http-client-tls-cert", "", "path to certificate file for the HTTP client")
	flagSet.String("http-client-tls-key", "", "path to key file for the HTTP client")

	flagSet.String("allow-config-from-cidr", opts.AllowConfigFromCIDR, "A CIDR from which to allow HTTP requests to the /config endpoint")
	flagSet.String("acl-http-header", opts.ACLHTTPHeader, "HTTP header to check for authenticated admin users")

	nsqlookupdHTTPAddresses := app.StringArray{}
	flagSet.Var(&nsqlookupdHTTPAddresses, "lookupd-http-address", "lookupd HTTP address (may be given multiple times)")
	nsqdHTTPAddresses := app.StringArray{}
	flagSet.Var(&nsqdHTTPAddresses, "nsqd-http-address", "nsqd HTTP address (may be given multiple times)")
	adminUsers := app.StringArray{}
	flagSet.Var(&adminUsers, "admin-user", "admin user (may be given multiple times; if specified, only these users will be able to perform privileged actions; acl-http-header is used to determine the authenticated user)")

	return flagSet
}

type program struct {
	logger   *slog.Logger
	once     sync.Once
	nsqadmin *nsqadmin.NSQAdmin
}

func main() {
	// used until the logging options are known
	prg := &program{logger: lg.NewText(os.Stderr, "[nsqadmin] ", slog.LevelDebug)}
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
	opts := nsqadmin.NewOptions()

	flagSet := nsqadminFlagSet(opts)
	if err := flagSet.Parse(os.Args[1:]); err != nil {
		return err
	}

	if flagSet.Lookup("version").Value.(flag.Getter).Get().(bool) {
		fmt.Println(version.String("nsqadmin"))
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
	nsqadmin, err := nsqadmin.New(opts)
	if err != nil {
		lg.Fatal(p.logger, "failed to instantiate nsqadmin", "error", err)
	}
	p.nsqadmin = nsqadmin

	go func() {
		err := p.nsqadmin.Main()
		if err != nil {
			if stopErr := p.Stop(); stopErr != nil {
				lg.Fatal(p.logger, "failed to stop nsqadmin", "error", stopErr)
			}
			os.Exit(1)
		}
	}()

	return nil
}

func (p *program) Stop() error {
	p.once.Do(func() {
		p.nsqadmin.Exit()
	})
	return nil
}

// setLogger replaces p.logger with one configured by the logging options
func (p *program) setLogger(format string, prefix string) {
	// opts.LogLevel is applied by nsqadmin, as it can change at runtime
	logger, err := lg.New(os.Stderr, format, prefix, slog.LevelDebug)
	if err != nil {
		lg.Fatal(p.logger, "failed to configure logging", "error", err)
	}
	lg.CaptureStdLog(logger)
	p.logger = logger
}
