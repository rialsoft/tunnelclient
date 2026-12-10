package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rialsoft/tunnelclient/internal/protocol"
)

func TestParseRoute(t *testing.T) {
	r, err := ParseRoute("/ollama=http://127.0.0.1:11434")
	if err != nil || r.Prefix != "/ollama" || r.Target != "http://127.0.0.1:11434" || !r.StripPrefix {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = ParseRoute("/web=http://127.0.0.1:8080:false")
	if err != nil || r.StripPrefix {
		t.Fatalf("%+v %v", r, err)
	}
	if r.Prefix != "/web" || r.Target != "http://127.0.0.1:8080" {
		t.Fatalf("%+v", r)
	}
	r, err = ParseRoute("/web=https://localhost:8443:true")
	if err != nil || !r.StripPrefix || r.Target != "https://localhost:8443" {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestParseRouteRejectsBadInput(t *testing.T) {
	for _, s := range []string{"ollama=http://127.0.0.1:1", "/x/../y=http://127.0.0.1:1", "/x=not-a-url"} {
		if _, err := ParseRoute(s); err == nil {
			t.Errorf("%q harus error", s)
		}
	}
}

func TestParseRouteRejectsTrailingSlash(t *testing.T) {
	if _, err := ParseRoute("/api/=http://127.0.0.1:3000"); err == nil {
		t.Fatal("prefix dengan trailing slash harus ditolak")
	}
}

func TestParseRouteRejectsRootPrefix(t *testing.T) {
	if _, err := ParseRoute("/=http://127.0.0.1:11434"); err == nil {
		t.Fatal("prefix root harus ditolak sesuai validasi server")
	}
}

func TestRejectNonLoopbackTarget(t *testing.T) {
	c := Default()
	c.Routes = []protocol.RouteSpec{{Prefix: "/x", Target: "http://192.168.1.1:80"}}
	if err := c.Validate(); err == nil {
		t.Fatal("harus ditolak")
	}
	c.AllowNonLoopback = true
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestLoadFlagsOverrideEnvAndYAML(t *testing.T) {
	dir := t.TempDir()
	y := filepath.Join(dir, "config.yaml")
	body := "server: https://yaml.example.com\ntoken: yaml-token\nroutes:\n  - prefix: /ollama\n    target: http://127.0.0.1:11434\n    strip_prefix: true\n"
	if err := os.WriteFile(y, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RAYLTUNNEL_SERVER", "ws://env")
	t.Setenv("RAYLTUNNEL_TOKEN", "env-token")

	c, err := Load([]string{"-config", y})
	if err != nil {
		t.Fatal(err)
	}
	if c.Server != "ws://env" || c.Token != "env-token" || len(c.Routes) != 1 || c.Routes[0].Prefix != "/ollama" || !c.Routes[0].StripPrefix {
		t.Fatalf("env/YAML: %+v", c)
	}

	c, err = Load([]string{"-config", y, "-server", "ws://flag", "-token", "flag-token", "-route", "/web=http://127.0.0.1:8080:false"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Server != "ws://flag" || c.Token != "flag-token" {
		t.Fatalf("flag: %+v", c)
	}
	if len(c.Routes) != 1 || c.Routes[0].Prefix != "/web" || c.Routes[0].Target != "http://127.0.0.1:8080" || c.Routes[0].StripPrefix {
		t.Fatalf("flag routes: %+v", c.Routes)
	}
}

func TestServerURLNormalized(t *testing.T) {
	c := Default()
	c.Server = "https://tunnel.example.com"
	if got := c.WSURL(); got != "wss://tunnel.example.com/_rayltunnel/connect" {
		t.Fatalf("got %s", got)
	}
	c.Server = "http://tunnel.example.com/some/path/"
	if got := c.WSURL(); got != "ws://tunnel.example.com/_rayltunnel/connect" {
		t.Fatalf("got %s", got)
	}
	c.Server = "tunnel.example.com:8443"
	if got := c.WSURL(); got != "ws://tunnel.example.com:8443/_rayltunnel/connect" {
		t.Fatalf("got %s", got)
	}
}

func TestValidateRejectsMissingFieldsAndDuplicates(t *testing.T) {
	c := Default()
	if err := c.ValidateConnection(); err == nil {
		t.Fatal("server kosong harus error")
	}
	c.Server = "https://x"
	if err := c.ValidateConnection(); err == nil {
		t.Fatal("token kosong harus error")
	}
	c.Token = "tok"
	if err := c.ValidateConnection(); err == nil {
		t.Fatal("routes kosong harus error")
	}
	c.Routes = []protocol.RouteSpec{
		{Prefix: "/a", Target: "http://127.0.0.1:1"},
		{Prefix: "/a", Target: "http://127.0.0.1:2"},
	}
	if err := c.Validate(); err == nil {
		t.Fatal("prefix duplikat harus error")
	}
	c.Routes = c.Routes[:1]
	c.PingInterval = 0
	if err := c.Validate(); err == nil {
		t.Fatal("durasi nol harus error")
	}
}

func TestDefaults(t *testing.T) {
	c := Default()
	if c.PingInterval != 30*time.Second || c.PongWait != 60*time.Second ||
		c.ReconnectMin != time.Second || c.ReconnectMax != 60*time.Second {
		t.Fatalf("default duration salah: %+v", c)
	}
	if c.AllowNonLoopback {
		t.Fatal("default tidak boleh mengizinkan target non-loopback")
	}
}
