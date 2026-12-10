// Package config loads and validates tunnelclient configuration from flags,
// environment variables and an optional YAML file.
package config

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/rialsoft/tunnelclient/internal/protocol"
	"gopkg.in/yaml.v3"
)

// Config is the fully resolved client configuration.
type Config struct {
	Server             string
	Token              string
	Routes             []protocol.RouteSpec
	InsecureSkipVerify bool
	PingInterval       time.Duration
	PongWait           time.Duration
	ReconnectMin       time.Duration
	ReconnectMax       time.Duration
	AllowNonLoopback   bool
	LogLevel           string
}

// Default returns the production defaults. Timeouts follow the shared wire
// contract: 30s ping, 60s pong, and 1s..60s reconnect backoff.
func Default() Config {
	return Config{
		PingInterval: 30 * time.Second,
		PongWait:     60 * time.Second,
		ReconnectMin: time.Second,
		ReconnectMax: 60 * time.Second,
		LogLevel:     "info",
	}
}

// stringList is a repeatable string flag.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

type fileRoute struct {
	Prefix      string `yaml:"prefix"`
	Target      string `yaml:"target"`
	StripPrefix *bool  `yaml:"strip_prefix"`
}

type fileConfig struct {
	Server             string        `yaml:"server"`
	Token              string        `yaml:"token"`
	Routes             []fileRoute   `yaml:"routes"`
	InsecureSkipVerify bool          `yaml:"insecure_skip_verify"`
	PingInterval       time.Duration `yaml:"ping_interval"`
	PongWait           time.Duration `yaml:"pong_wait"`
	ReconnectMin       time.Duration `yaml:"reconnect_min"`
	ReconnectMax       time.Duration `yaml:"reconnect_max"`
	AllowNonLoopback   bool          `yaml:"allow_non_loopback"`
	LogLevel           string        `yaml:"log_level"`
}

// Load resolves configuration in increasing priority order: defaults, YAML
// file, environment variables, then explicitly provided command-line flags.
func Load(args []string) (Config, error) {
	c := Default()

	fs := flag.NewFlagSet("tunnelclient", flag.ContinueOnError)
	var configPath string
	var routeArgs stringList
	fs.StringVar(&c.Server, "server", c.Server, "server base URL")
	fs.StringVar(&c.Token, "token", c.Token, "authentication token")
	fs.Var(&routeArgs, "route", "path prefix to local target (repeatable)")
	fs.StringVar(&configPath, "config", "", "YAML configuration file")
	fs.BoolVar(&c.InsecureSkipVerify, "insecure", c.InsecureSkipVerify, "skip TLS verification (development only)")
	fs.BoolVar(&c.AllowNonLoopback, "allow-non-loopback", c.AllowNonLoopback, "allow non-loopback targets")
	fs.StringVar(&c.LogLevel, "log-level", c.LogLevel, "log level")
	if err := fs.Parse(args); err != nil {
		return c, err
	}

	// Remember which flags were given explicitly: flag.Parse already applied
	// them to c, and we re-apply them after loading lower-priority sources.
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	parsed := c

	c = Default()
	if configPath != "" {
		b, err := os.ReadFile(configPath)
		if err != nil {
			return c, err
		}
		var fc fileConfig
		if err := yaml.Unmarshal(b, &fc); err != nil {
			return c, fmt.Errorf("parse config %s: %w", configPath, err)
		}
		if fc.Server != "" {
			c.Server = fc.Server
		}
		if fc.Token != "" {
			c.Token = fc.Token
		}
		if len(fc.Routes) > 0 {
			c.Routes = make([]protocol.RouteSpec, 0, len(fc.Routes))
			for _, r := range fc.Routes {
				strip := true
				if r.StripPrefix != nil {
					strip = *r.StripPrefix
				}
				c.Routes = append(c.Routes, protocol.RouteSpec{Prefix: r.Prefix, Target: r.Target, StripPrefix: strip})
			}
		}
		if fc.InsecureSkipVerify {
			c.InsecureSkipVerify = true
		}
		if fc.PingInterval > 0 {
			c.PingInterval = fc.PingInterval
		}
		if fc.PongWait > 0 {
			c.PongWait = fc.PongWait
		}
		if fc.ReconnectMin > 0 {
			c.ReconnectMin = fc.ReconnectMin
		}
		if fc.ReconnectMax > 0 {
			c.ReconnectMax = fc.ReconnectMax
		}
		if fc.AllowNonLoopback {
			c.AllowNonLoopback = true
		}
		if fc.LogLevel != "" {
			c.LogLevel = fc.LogLevel
		}
	}

	if v, ok := os.LookupEnv("RAYLTUNNEL_SERVER"); ok {
		c.Server = v
	}
	if v, ok := os.LookupEnv("RAYLTUNNEL_TOKEN"); ok {
		c.Token = v
	}

	if visited["server"] {
		c.Server = parsed.Server
	}
	if visited["token"] {
		c.Token = parsed.Token
	}
	if visited["insecure"] {
		c.InsecureSkipVerify = parsed.InsecureSkipVerify
	}
	if visited["allow-non-loopback"] {
		c.AllowNonLoopback = parsed.AllowNonLoopback
	}
	if visited["log-level"] {
		c.LogLevel = parsed.LogLevel
	}
	if visited["route"] {
		routes := make([]protocol.RouteSpec, 0, len(routeArgs))
		for _, raw := range routeArgs {
			r, err := ParseRoute(raw)
			if err != nil {
				return c, err
			}
			routes = append(routes, r)
		}
		c.Routes = routes
	}
	return c, nil
}

// ParseRoute parses "prefix=target[:strip]" where strip defaults to true.
func ParseRoute(s string) (protocol.RouteSpec, error) {
	var r protocol.RouteSpec
	i := strings.LastIndex(s, "=")
	if i <= 0 || i == len(s)-1 {
		return r, fmt.Errorf("invalid route %q: expected prefix=target[:true|false]", s)
	}
	r.Prefix, r.StripPrefix = s[:i], true
	target := s[i+1:]
	if strings.HasSuffix(target, ":true") {
		target = strings.TrimSuffix(target, ":true")
	} else if strings.HasSuffix(target, ":false") {
		target = strings.TrimSuffix(target, ":false")
		r.StripPrefix = false
	}
	if err := validatePrefix(r.Prefix); err != nil {
		return protocol.RouteSpec{}, err
	}
	u, err := url.Parse(target)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return protocol.RouteSpec{}, fmt.Errorf("invalid route target %q", target)
	}
	r.Target = target
	return r, nil
}

func validatePrefix(p string) error {
	if p == "" || !strings.HasPrefix(p, "/") || strings.Contains(p, "..") ||
		strings.ContainsAny(p, "?# \t\r\n") || (p != "/" && strings.HasSuffix(p, "/")) {
		return fmt.Errorf("invalid route prefix %q", p)
	}
	return nil
}

// Validate checks the parts of the configuration that govern forwarding:
// timeouts, route uniqueness and loopback targets. Presence of credentials is
// checked by ValidateConnection so route-only callers can validate in isolation.
func (c Config) Validate() error {
	if c.PingInterval <= 0 || c.PongWait <= 0 || c.ReconnectMin <= 0 || c.ReconnectMax <= 0 {
		return errors.New("timeouts must be positive")
	}
	if c.ReconnectMax < c.ReconnectMin {
		return errors.New("reconnect_max must be >= reconnect_min")
	}
	seen := make(map[string]bool, len(c.Routes))
	for _, r := range c.Routes {
		if err := validatePrefix(r.Prefix); err != nil {
			return err
		}
		if seen[r.Prefix] {
			return fmt.Errorf("duplicate route prefix %q", r.Prefix)
		}
		seen[r.Prefix] = true
		if err := validateTarget(r.Target, c.AllowNonLoopback); err != nil {
			return err
		}
	}
	return nil
}

// ValidateConnection additionally requires the credentials and routes needed
// to open a client session. Call it before Connect.
func (c Config) ValidateConnection() error {
	if strings.TrimSpace(c.Server) == "" {
		return errors.New("server is required")
	}
	if c.Token == "" {
		return errors.New("token is required")
	}
	if len(c.Routes) == 0 {
		return errors.New("at least one route is required")
	}
	return c.Validate()
}

func validateTarget(target string, allowNonLoopback bool) error {
	u, err := url.Parse(target)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid route target %q", target)
	}
	if allowNonLoopback {
		return nil
	}
	host := u.Hostname()
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("route target %q is not loopback (use -allow-non-loopback to override)", target)
}

// WSURL converts the HTTP(S) server base URL into the WebSocket control URL.
func (c Config) WSURL() string {
	raw := strings.TrimSpace(c.Server)
	if raw == "" {
		return ""
	}
	// Treat a schemeless "host:port" as a plain ws:// URL.
	if !strings.Contains(raw, "://") {
		raw = "ws://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	}
	u.Path, u.RawPath, u.RawQuery, u.Fragment = "", "", "", ""
	return u.String() + protocol.ControlPath
}
