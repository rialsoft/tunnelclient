# AITunnel Client Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Repository:** `https://github.com/rialsoft/tunnelclient.git` (branch `main`, masih kosong — seluruh kode dibuat dari awal oleh rencana ini). Sebelum commit pertama: `git init -b main && git remote add origin https://github.com/rialsoft/tunnelclient.git`.

**Goal:** Membangun client Go di `tunnelclient/` yang terhubung ke server via WebSocket terautentikasi, mendaftarkan pemetaan path→port lokal, dan meneruskan request publik (termasuk streaming SSE dari AI lokal) ke service localhost dengan multiplexing, reconnect otomatis, serta perintah `status`.

**Architecture:** Client adalah CLI dengan tiga lapis: (1) `Session` mengelola dial WS, handshake `register`/`registered`, heartbeat, dan reconnect backoff; (2) `Multiplexer` membaca frame kontrol JSON dan frame binary ber-ID lalu mendemux menjadi stream per request dengan satu goroutine writer; (3) `Forwarder` menerjemahkan tiap stream menjadi request `net/http` ke target loopback dan mengalirkan response kembali sebagai `response_start` + potongan binary + EOF. State session ditulis ke `~/.aitunnel/session.json` agar `status` bisa menanyakan server tanpa menyimpan koneksi.

**Tech Stack:** Go 1.23+, `github.com/gorilla/websocket` (Context7), `gopkg.in/yaml.v3` (Context7: `/yaml/go-yaml`), stdlib (`net/http`, `context`, `crypto/rand`, `log/slog`, `os`, `flag`). Tidak ada dependency lain.

**Spec:** Rencana server (repo `tunnelserver`): `docs/superpowers/plans/2026-12-10-tunnelserver.md`. Kontrak protokol di bawah **identik** dengan dokumen server.

## Global Constraints

- Modul Go: `module github.com/rialsoft/tunnelclient`, `go 1.23`. Semua path relatif terhadap `tunnelclient/`.
- Nama repo menentukan direktori, module path, dan nama binary (`tunnelserver` / `tunnelclient`). Branding wire, metrik, dan env tetap `aitunnel` / `AITUNNEL_*` sesuai nama proyek.
- `internal/protocol/protocol.go` **harus identik byte-for-byte** dengan file di repo server. `protocol.Version = 1`, `protocol.Subprotocol = "aitunnel.1"`, `protocol.ControlPath = "/_aitunnel/connect"`.
- Batas frame: `MaxControlFrameBytes = 1 << 20`, `MaxChunkBytes = 256 << 10`, `IDBytes = 8` (uint64 big-endian di awal frame binary). Chunk kosong = EOF untuk ID itu. Chunk dari ID berbeda boleh berseling.
- Target rute wajib loopback (`127.0.0.0/8`, `::1`, `localhost`) kecuali flag `--allow-non-loopback` diberikan. Default tidak diizinkan.
- Timeout: `ping_interval = 30s`, `pong_wait = 60s`, `write_wait = 10s`, reconnect exponential backoff 1s→60s dengan jitter ±20%.
- Token hanya dikirim di header `Authorization: Bearer <token>` saat handshake; **dilarang** ditulis ke log, state file, atau pesan error.
- State file `~/.aitunnel/session.json` berisi `session_id`, `server`, `registered_at`, `routes` (tanpa token), permission `0600`.
- Setiap task diakhiri commit.

## Shared Wire Contract (v1) — identik di server & client

Handshake: client `GET /_aitunnel/connect`, header `Authorization: Bearer <token>`, `Sec-WebSocket-Protocol: aitunnel.1`.

Tipe frame teks (JSON, field `v` wajib `1`):

| Type | Arah | Field wajib | Field opsional |
|---|---|---|---|
| `register` | C→S | `routes` | - |
| `registered` | S→C | `session_id`, `routes`, `base_url` | - |
| `request` | S→C | `id`, `method`, `path`, `headers`, `has_body` | `raw_query` |
| `response_start` | C→S | `id`, `status`, `headers` | - |
| `stream_error` | C→S | `id`, `message` | - |
| `error` | dua arah | `code`, `message` | `id` |
| `close` | dua arah | - | `message` |

Struktur Go (identik di kedua repo):

```go
type RouteSpec struct {
    Prefix      string `json:"prefix"`
    Target      string `json:"target"`
    StripPrefix bool   `json:"strip_prefix"`
}

type Message struct {
    V         int         `json:"v"`
    Type      string      `json:"type"`
    ID        uint64      `json:"id,omitempty"`
    Method    string      `json:"method,omitempty"`
    Path      string      `json:"path,omitempty"`
    RawQuery  string      `json:"raw_query,omitempty"`
    Headers   http.Header `json:"headers,omitempty"`
    HasBody   bool        `json:"has_body,omitempty"`
    Status    int         `json:"status,omitempty"`
    SessionID string      `json:"session_id,omitempty"`
    Routes    []RouteSpec `json:"routes,omitempty"`
    BaseURL   string      `json:"base_url,omitempty"`
    Code      string      `json:"code,omitempty"`
    Message   string      `json:"message,omitempty"`
}
```

Alur body: setelah frame `request`/`response_start` dengan `has_body: true`, dikirim `[8-byte big-endian id][chunk]`; chunk kosong menandai EOF. Header: buang hop-by-hop (`Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`), `Host` ditulis ulang ke host target, `X-Forwarded-For` dari publik ditimpa IP publik, tambah `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Aitunnel-Session`.

## Review Focus

1. **Response SSE tanpa Content-Length & jeda lama** — potongan harus langsung dikirim ke server, tidak di-buffer sampai response selesai, dan `http.Client` tidak boleh punya `Timeout`. → test di Task 5 (`TestSSEStreamsEachChunkImmediately`) dengan response yang menulis potongan pertama lalu menunggu sinyal test sebelum potongan kedua.
2. **Chunk berseling antar-ID + EOF** — demux harus mengirim potongan ke stream yang benar walau ID 1 dan 2 bergantian. → test di Task 4 (`TestInterleavedChunksGoToCorrectStream`) dan Task 1 (`TestInterleavedChunkDecode`).
3. **Prefix tumpang tindih & normalisasi path** — client mengirim path yang sudah di-strip sesuai `StripPrefix`; `/ollama/api/tags` dengan prefix `/ollama` harus menjadi `/api/tags`, `/ollamaX/...` tidak boleh ter-strip. → test di Task 5 (`TestStripPrefixBoundary`) dan Task 2 (`TestParseRoute`).
4. **Target non-loopback ditolak (SSRF)** — `--route /x=http://192.168.1.1` harus error sebelum koneksi dibuat. → test di Task 2 (`TestRejectNonLoopbackTarget`) dan Task 3 (`TestRegisterRejectsBadRouteFromServer`).
5. **Reconnect setelah putus & token tidak bocor** — backoff harus naik dari 1s ke 60s dan token tidak boleh muncul di state file, log, atau error. → test di Task 3 (`TestReconnectBackoff`) dan Task 6 (`TestStateFileHasNoToken`).

---

### Task 1: Protokol kawat v1 (`internal/protocol`) — salinan identik

**Files:**
- Create: `tunnelclient/internal/protocol/protocol.go`
- Test: `tunnelclient/internal/protocol/protocol_test.go`

**Interfaces:**
- Consumes: `github.com/gorilla/websocket`, `net/http`.
- Produces: sama persis dengan Task 1 server: `protocol.Version`, `protocol.Subprotocol`, `protocol.ControlPath`, `protocol.MaxControlFrameBytes`, `protocol.MaxChunkBytes`, `protocol.IDBytes`, konstanta `Type*`, tipe `Message`, `RouteSpec`, fungsi `WriteControl`, `ReadControl`, `DecodeControl`, `EncodeChunk`, `DecodeChunk`, `StripPath`.

- [ ] **Step 1: Salin file dari repo server beserta testnya**

```bash
cp ../tunnelserver/internal/protocol/protocol.go internal/protocol/protocol.go
cp ../tunnelserver/internal/protocol/protocol_test.go internal/protocol/protocol_test.go
```

Tambahkan test kompatibilitas lintas repo:

```go
func TestKnownGoodVectorFromServer(t *testing.T) {
    // vector JSON register yang sama persis dengan fixture di repo server
    // harus ter-decode menjadi Message dengan Routes[0].Prefix == "/ollama"
}
func TestInterleavedChunkDecode(t *testing.T) {
    // identik dengan test server; pastikan perilaku byte-for-byte sama
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal jika ada drift**

Run: `cd tunnelclient && go test ./internal/protocol -v`
Expected: PASS setelah disalin; FAIL jika server sudah menambah `DecodeControl` tapi client belum.

- [ ] **Step 3: Verifikasi identik**

Run: `cmp ../tunnelserver/internal/protocol/protocol.go tunnelclient/internal/protocol/protocol.go`
Expected: tidak ada output (identik). Jika beda, samakan lalu commit di dua repo.

- [ ] **Step 4: Commit**

```bash
git add tunnelclient/internal/protocol
git commit -m "feat: mirror aitunnel wire protocol v1"
```

---

### Task 2: Konfigurasi & parsing rute (`internal/config`)

**Files:**
- Create: `tunnelclient/internal/config/config.go`
- Test: `tunnelclient/internal/config/config_test.go`
- Create: `tunnelclient/config.example.yaml`

**Interfaces:**
- Consumes: `protocol.RouteSpec`, `gopkg.in/yaml.v3`.
- Produces: `config.Config` (field: `Server`, `Token`, `Routes []protocol.RouteSpec`, `InsecureSkipVerify bool`, `PingInterval`, `PongWait`, `ReconnectMin`, `ReconnectMax time.Duration`, `AllowNonLoopback bool`, `LogLevel string`); `config.Default() Config`; `config.ParseRoute(s string) (protocol.RouteSpec, error)`; `config.Load(args []string) (Config, error)` dengan flag `-server`, `-token`, `-route` (bisa diulang), `-config`, `-insecure`, `-allow-non-loopback`, `-log-level`; env `AITUNNEL_SERVER`, `AITUNNEL_TOKEN`; `(*Config).WSURL() string` (http→ws, https→wss, tambah `protocol.ControlPath`).

- [ ] **Step 1: Tulis test gagal**

```go
func TestParseRoute(t *testing.T) {
    r, err := ParseRoute("/ollama=http://127.0.0.1:11434")
    if err != nil || r.Prefix != "/ollama" || r.Target != "http://127.0.0.1:11434" || !r.StripPrefix { t.Fatalf("%+v %v", r, err) }
    r, err = ParseRoute("/web=http://127.0.0.1:8080:false")
    if err != nil || r.StripPrefix { t.Fatalf("%+v %v", r, err) }
}
func TestParseRouteRejectsBadInput(t *testing.T) {
    for _, s := range []string{"ollama=http://127.0.0.1:1", "/x/../y=http://127.0.0.1:1", "/x=not-a-url"} {
        if _, err := ParseRoute(s); err == nil { t.Errorf("%q harus error", s) }
    }
}
func TestRejectNonLoopbackTarget(t *testing.T) {
    c := Default()
    c.Routes = []protocol.RouteSpec{{Prefix: "/x", Target: "http://192.168.1.1:80"}}
    if err := c.Validate(); err == nil { t.Fatal("harus ditolak") }
    c.AllowNonLoopback = true
    if err := c.Validate(); err != nil { t.Fatal(err) }
}
func TestLoadFlagsOverrideEnvAndYAML(t *testing.T) {
    // env AITUNNEL_SERVER=ws://env, arg -server ws://flag -> menang flag
}
func TestServerURLNormalized(t *testing.T) {
    c := Default(); c.Server = "https://tunnel.example.com"
    if got := c.WSURL(); got != "wss://tunnel.example.com/_aitunnel/connect" { t.Fatalf("got %s", got) }
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelclient && go test ./internal/config -v`
Expected: FAIL — `undefined: ParseRoute`.

- [ ] **Step 3: Implementasi config**

`ParseRoute` memecah `prefix=target[:strip]` dengan `strings.LastIndex(s, "=")`; suffix `:true`/`:false` mengatur `StripPrefix` (default true); validasi prefix (diawali `/`, tanpa `..`, `?`, `#`) dan target (URL http/https valid). `Load` membuat `flag.FlagSet`, mengisi default dari `Default()`, membaca YAML dari `-config` jika ada, lalu env, lalu argumen flag yang diberikan secara eksplisit (`FlagSet.Visit`). `Validate` menolak `Server` kosong, `Token` kosong, `Routes` kosong, prefix duplikat, target non-loopback saat `!AllowNonLoopback`, durasi ≤ 0. `WSURL()` mengubah `http→ws`, `https→wss`, membuang path/trailing slash, lalu menambah `protocol.ControlPath`. Tulis `config.example.yaml` dengan dua contoh rute Ollama dan LM Studio.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelclient && go test ./internal/config -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelclient/internal/config tunnelclient/config.example.yaml
git commit -m "feat: add client config, route parsing and validation"
```

---

### Task 3: Session client & reconnect (`internal/client/session.go`)

**Files:**
- Create: `tunnelclient/internal/client/session.go`
- Test: `tunnelclient/internal/client/session_test.go`

**Interfaces:**
- Consumes: Task 1 (`protocol`), Task 2 (`config.Config`), `github.com/gorilla/websocket`.
- Produces: `client.Session`; `client.NewSession(cfg config.Config, log *slog.Logger) *Session`; `(*Session).Connect(ctx context.Context) error`; `(*Session).Run(ctx context.Context) error`; `(*Session).Registered() <-chan protocol.Message`; `(*Session).WS() *websocket.Conn`; `(*Session).Close() error`. Task 6 akan memasang `Multiplexer` ke `WS()` setelah `Registered()`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestConnectRegisterAndHeartbeat(t *testing.T) {
    srv := httptest.NewServer(http.HandlerFunc(func(w, r) {
        if r.Header.Get("Authorization") != "Bearer tok" { t.Error("token tidak terkirim") }
        if r.Header.Get("Sec-WebSocket-Protocol") != protocol.Subprotocol { t.Error("subprotokol salah") }
        c, _ := upgrader.Upgrade(w, r, nil)
        m, _ := protocol.ReadControl(c)
        if m.Type != protocol.TypeRegister || len(m.Routes) != 1 { t.Errorf("%+v", m) }
        protocol.WriteControl(c, protocol.Message{V:1, Type:protocol.TypeRegistered, SessionID:"s1", Routes: m.Routes, BaseURL:"https://x"})
        // balas ping dengan pong langsung dari gorilla
        for { if _, _, err := c.ReadMessage(); err != nil { return } }
    }))
    cfg := config.Config{Server: srv.URL, Token: "tok", Routes: []protocol.RouteSpec{{Prefix:"/ollama", Target:"http://127.0.0.1:11434"}}, PingInterval: 20*time.Millisecond, PongWait: 100*time.Millisecond}
    s := NewSession(cfg, slog.New(...))
    ctx, cancel := context.WithTimeout(context.Background(), time.Second); defer cancel()
    if err := s.Connect(ctx); err != nil { t.Fatal(err) }
    reg := <-s.Registered()
    if reg.SessionID != "s1" { t.Fatalf("%+v", reg) }
}
func TestRegisterRejectsBadRouteFromServer(t *testing.T) {
    // server membalas error "invalid route"; Connect harus mengembalikan error, bukan panic
}
func TestReconnectBackoff(t *testing.T) {
    // server menutup koneksi pertama setelah 10ms; Run harus reconnect;
    // dengan ReconnectMin=10ms, ReconnectMax=40ms, catat jeda: 10,20,40,40
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelclient && go test ./internal/client -v`
Expected: FAIL — `undefined: NewSession`.

- [ ] **Step 3: Implementasi session**

`Connect` membuat `url` dari `cfg.WSURL()`, `websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}, TLSClientConfig: &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}}`, header `Authorization: Bearer <token>`; setelah dial, kirim `register` berisi `cfg.Routes`, baca frame `registered` dengan deadline `PongWait`, simpan ke channel `Registered()` (buffer 1), lalu `SetPongHandler` memperbarui `SetReadDeadline(now+PongWait)` dan ticker `PingInterval` mengirim `websocket.PingMessage`. `Run` menjalankan reconnect loop dengan backoff `ReconnectMin * 2^n` dibatasi `ReconnectMax`, jitter ±20% via `crypto/rand`, dan `ctx.Done()` menghentikan loop. `Close` menutup WS dan channel. Token tidak pernah masuk ke `slog` field maupun error string (untai error menjadi `"authentication failed"` generik).

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelclient && go test ./internal/client -race -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelclient/internal/client
git commit -m "feat: add websocket client session with auth and reconnect"
```

---

### Task 4: Multiplexer stream (`internal/client/multiplexer.go`)

**Files:**
- Create: `tunnelclient/internal/client/multiplexer.go`
- Test: `tunnelclient/internal/client/multiplexer_test.go`

**Interfaces:**
- Consumes: Task 1 (`protocol.EncodeChunk`, `protocol.DecodeControl`, `protocol.DecodeChunk`), `github.com/gorilla/websocket`.
- Produces: `client.Stream` (field `ID uint64`, `Req protocol.Message`, `BodyCh chan []byte` — `nil` = EOF); `client.Multiplexer`; `client.NewMultiplexer(ws *websocket.Conn) *Multiplexer`; `(*Multiplexer).Run(ctx context.Context, onRequest func(*Stream)) error`; `(*Multiplexer).WriteControl(m protocol.Message) error`; `(*Multiplexer).WriteChunk(id uint64, payload []byte) error`; `(*Multiplexer).Close()`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestInterleavedChunksGoToCorrectStream(t *testing.T) {
    // kirim: request(id=1), request(id=2), chunk(1,"a"), chunk(2,"x"), chunk(1,"b"), EOF(2), EOF(1)
    // dua goroutine onRequest mengumpulkan BodyCh; hasil harus "ab" dan "x"
}
func TestWriteControlUsesSingleWriter(t *testing.T) {
    // 50 goroutine WriteControl + WriteChunk bersamaan; -race harus bersih dan urutan frame valid
}
func TestOversizedControlRejected(t *testing.T) {
    // DecodeControl dengan payload > MaxControlFrameBytes harus error
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelclient && go test ./internal/client -v`
Expected: FAIL — `undefined: NewMultiplexer`.

- [ ] **Step 3: Implementasi multiplexer**

`Run` adalah satu-satunya goroutine pembaca: `ws.ReadMessage()`; `TextMessage` → `protocol.DecodeControl`, jika `TypeRequest` buat `Stream{ID, Req, BodyCh: make(chan []byte, 8)}`, simpan di map, panggil `onRequest(s)` di goroutine baru; `BinaryMessage` → `protocol.DecodeChunk`, cari stream by id, kirim payload ke `BodyCh` (nil = EOF) lalu hapus dari map saat EOF. Jika id tidak dikenal, abaikan dengan log debug. Semua penulisan (`WriteControl`, `WriteChunk`) melewati `writeMu sync.Mutex` + `SetWriteDeadline(now+10s)` sesuai kontrak gorilla (satu writer konkuren). `Close` menutup semua `BodyCh` dan WS. Gunakan buffer channel 8 untuk backpressure.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelclient && go test ./internal/client -race -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelclient/internal/client
git commit -m "feat: add request-id stream multiplexer"
```

---

### Task 5: Local HTTP forwarder (`internal/client/forwarder.go`)

**Files:**
- Create: `tunnelclient/internal/client/forwarder.go`
- Test: `tunnelclient/internal/client/forwarder_test.go`

**Interfaces:**
- Consumes: Task 1, Task 4 (`client.Stream`), `config.Config`.
- Produces: `client.Forwarder`; `client.NewForwarder(cfg config.Config, mux *Multiplexer, log *slog.Logger) *Forwarder`; `(*Forwarder).Handle(ctx context.Context, s *Stream, route protocol.RouteSpec) error`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestForwardBasicRequest(t *testing.T) {
    local := httptest.NewServer(http.HandlerFunc(func(w, r) {
        if r.URL.Path != "/api/tags" { t.Errorf("path = %s", r.URL.Path) }
        if r.Header.Get("X-Aitunnel-Session") != "s1" { t.Error("header sesi hilang") }
        w.Header().Set("Content-Type", "application/json")
        fmt.Fprint(w, `{"models":[]}`)
    }))
    // jalankan mux + Forwarder, kirim request id=1 path=/ollama/api/tags, prefix=/ollama, strip=true
    // terima response_start status=200 dan chunk body `{"models":[]}` + EOF
}
func TestSSEStreamsEachChunkImmediately(t *testing.T) {
    local := httptest.NewServer(http.HandlerFunc(func(w, r) {
        w.Header().Set("Content-Type", "text/event-stream")
        flusher := w.(http.Flusher)
        fmt.Fprint(w, "data: first\n\n"); flusher.Flush()
        <-release // test menahan di sini
        fmt.Fprint(w, "data: second\n\n"); flusher.Flush()
    }))
    // terima chunk pertama SEBELUM menutup release; jika menunggu sampai response selesai -> timeout -> FAIL
}
func TestStripPrefixBoundary(t *testing.T) {
    // prefix /ollama; path /ollamaX/tags harus tetap /ollamaX/tags, bukan /X/tags
}
func TestForwardErrorBecomesStreamError(t *testing.T) {
    // local server tidak jalan -> harus kirim stream_error dengan id yang sama, bukan response_start
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelclient && go test ./internal/client -v`
Expected: FAIL — `undefined: NewForwarder`.

- [ ] **Step 3: Implementasi forwarder**

`Handle` membuat URL = `strings.TrimRight(route.Target, "/") + adjustedPath`, dengan `adjustedPath = protocol.StripPath(s.Req.Path, route.Prefix)` (helper dari Task 1: hanya strip jika path == prefix atau char setelah prefix adalah `/`), dan `RawQuery = s.Req.RawQuery`. Header disalin dari `s.Req.Headers` setelah membuang hop-by-hop, `Host` dihapus (Go akan mengisi dari URL), `X-Forwarded-For` dihapus, `X-Aitunnel-Session` dipertahankan. Body request dibuat dengan `io.Pipe`: goroutine menulis tiap `[]byte` dari `s.BodyCh` ke pipe writer, `nil` menutup pipe. `http.Client{Timeout: 0, Transport: &http.Transport{DisableCompression: true}}` dipakai agar SSE tidak buffering/timeout. Setelah mendapat response, kirim `response_start` dengan status + header yang sudah dibersihkan (tanpa `Content-Length`, tanpa hop-by-hop), lalu `io.Copy` dalam potongan 256 KiB ke `mux.WriteChunk(id, chunk)`, kirim chunk kosong sebagai EOF. Jika request gagal sebelum response diterima, kirim `stream_error` dengan `id` dan pesan generik; jika gagal setelah response_start, kirim `stream_error` juga.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelclient && go test ./internal/client -race -v`
Expected: PASS (termasuk test SSE).

- [ ] **Step 5: Commit**

```bash
git add tunnelclient/internal/client tunnelserver/internal/protocol/protocol.go tunnelclient/internal/protocol/protocol.go
git commit -m "feat: add local HTTP forwarder with SSE streaming"
```

Catatan: perubahan `protocol.StripPath` harus di-commit di dua repo; jika repo terpisah, buat dua commit dengan hash yang saling disebut di pesan commit.

---

### Task 6: CLI `connect` / `status` & state file (`internal/cli`)

**Files:**
- Create: `tunnelclient/internal/cli/cli.go`
- Create: `tunnelclient/cmd/tunnelclient/main.go`
- Test: `tunnelclient/internal/cli/cli_test.go`

**Interfaces:**
- Consumes: Task 2 (`config`), Task 3 (`Session`), Task 4 (`Multiplexer`), Task 5 (`Forwarder`).
- Produces: `cli.RunConnect(ctx context.Context, cfg config.Config) error`; `cli.RunStatus(ctx context.Context, cfg config.Config) error`; `cli.ReadState() (State, error)`; `cli.WriteState(s State) error`; tipe `State` dengan field `SessionID`, `Server`, `RegisteredAt time.Time`, `Routes []protocol.RouteSpec`.

- [ ] **Step 1: Tulis test gagal**

```go
func TestStateFileHasNoToken(t *testing.T) {
    dir := t.TempDir(); t.Setenv("HOME", dir)
    if err := WriteState(State{SessionID:"s1", Server:"wss://x", Routes: []protocol.RouteSpec{{Prefix:"/o", Target:"http://127.0.0.1:11434"}}}); err != nil { t.Fatal(err) }
    b, _ := os.ReadFile(filepath.Join(dir, ".aitunnel", "session.json"))
    if strings.Contains(string(b), "token") || strings.Contains(string(b), "tok") { t.Fatal("token bocor ke state file") }
    info, _ := os.Stat(filepath.Join(dir, ".aitunnel", "session.json"))
    if info.Mode().Perm() != 0600 { t.Fatalf("perm = %v", info.Mode().Perm()) }
}
func TestRunStatusPrintsSession(t *testing.T) {
    // server httptest: GET /api/tunnels/s1/status dengan Bearer tok -> JSON {"id":"s1","online":true}
    // RunStatus menulis "online" ke io.Writer yang di-inject
}
func TestConnectWritesStateAfterRegistered(t *testing.T) {
    // server WS palsu seperti Task 3; setelah Connect, state file harus berisi session_id "s1"
}
```

- [ ] **Step 2: Jalankan test, pastikan gagal**

Run: `cd tunnelclient && go test ./internal/cli -v`
Expected: FAIL — `undefined: RunConnect`.

- [ ] **Step 3: Implementasi CLI**

`RunConnect`: buat `Session`, jalankan `Session.Run(ctx)`; setelah `Registered()`, buat `Multiplexer` dengan WS dari session dan jalankan `mux.Run`; untuk tiap `Stream`, panggil `forwarder.Handle` (goroutine terpisah, batasi konkuren 32); tulis `State` ke `~/.aitunnel/session.json` dengan `os.WriteFile(..., 0600)`; tunggu `ctx.Done()` atau error, lalu `mux.Close()` + `session.Close()`. `RunStatus`: `ReadState()`, ubah `state.Server` dari `wss://`→`https://` dan `ws://`→`http://`, buat `http.NewRequestWithContext("GET", base+"/api/tunnels/"+url.PathEscape(state.SessionID)+"/status")`, header Bearer dari `cfg.Token`, tampilkan ringkasan `id`, `online`, `routes`, `uptime` dalam format JSON (`-json`) atau tabel ringan. `main.go`: `flag` dengan subcommand `connect` / `status`, memanggil `config.Load` lalu fungsi terkait; `log/slog` ke stderr dengan level dari cfg, tanpa field token.

- [ ] **Step 4: Jalankan test, pastikan lulus**

Run: `cd tunnelclient && go test ./... -race -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add tunnelclient/internal/cli tunnelclient/cmd
git commit -m "feat: add connect and status CLI commands"
```

---

### Task 7: Dokumentasi, contoh Ollama/LM Studio & build

**Files:**
- Create: `tunnelclient/README.md`
- Create: `tunnelclient/Makefile`, `tunnelclient/.github/workflows/release.yml`
- Modify: `tunnelclient/go.mod` (pastikan dependencies tercantum), `tunnelclient/config.example.yaml`

**Interfaces:**
- Consumes: semua task sebelumnya.
- Produces: binary `tunnelclient`; contoh pemakaian produksi.

- [ ] **Step 1: Tulis test/validasi gagal**

```bash
cd tunnelclient && go vet ./... && test -f README.md
```
Expected: FAIL sebelum README dibuat / vet menemukan issue.

- [ ] **Step 2: Implementasi dokumentasi**

README berisi: (1) instalasi `go install ./cmd/tunnelclient`; (2) contoh Ollama: `tunnelclient connect -server https://tunnel.example.com -token "$AITUNNEL_TOKEN" -route /ollama=http://127.0.0.1:11434`; (3) contoh LM Studio + web UI dua rute sekaligus; (4) config YAML dengan `strip_prefix`; (5) `tunnelclient status` dan outputnya; (6) penjelasan bahwa TLS ditangani reverse proxy, `-insecure` hanya untuk development; (7) peringatan target harus loopback. Makefile dengan target `build`, `test`, `vet`, `fmt`. Deklarasikan `var version = "dev"` di `cmd/tunnelclient/main.go` agar `-ldflags "-X main.version=..."` dari workflow release bisa mengisinya. Sertakan `.github/workflows/release.yml` yang sudah disediakan: build lintas-platform saat push tag `v*`, upload artifact, buat draft release berisi checksum dan cuplikan `CHANGELOG.md` (opsional).

- [ ] **Step 3: Jalankan validasi, pastikan lulus**

Run: `cd tunnelclient && gofmt -l . && go vet ./... && go test ./... -race && go build ./... && test -f README.md`
Expected: PASS, `gofmt -l` tidak mengeluarkan file.

- [ ] **Step 4: Commit**

```bash
git add tunnelclient
git commit -m "docs: add client usage examples and build targets"
```

---

## Execution Handoff

Rencana ini dan rencana server saling bergantung pada kontrak protokol yang identik. Disarankan menjalankan **Task 1 di kedua repo terlebih dahulu**, lalu task berikutnya bisa dikerjakan paralel. Pilih metode eksekusi (subagent-driven atau native) setelah review.
