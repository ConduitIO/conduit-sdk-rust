// Package wire drives the example connectors over the real connector protocol
// with the Go client Conduit itself uses (conduit-connector-protocol
// pconnector/client, go-plugin). It checks what the Rust unit tests cannot:
// the go-plugin handshake, the v3 wire encoding as the Go host decodes it,
// the log format go-plugin parses, and recovery after a real SIGKILL.
//
// It is not the acceptance suite v2. See ../README.md for why that suite cannot
// run against a binary yet and what is missing.
//
// Run: cargo build -p conduit-connector-generator-source-example \
//   -p conduit-connector-file-destination-example && (cd acceptance/wire && go test ./...)
package wire

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	"github.com/conduitio/conduit-connector-protocol/pconnector/client"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-plugin"
)

func binary(t *testing.T, name string) string {
	t.Helper()
	dir := os.Getenv("RUST_TARGET_DIR")
	if dir == "" {
		dir = "../../target/debug"
	}
	p, err := filepath.Abs(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("connector binary %s not built (cargo build --workspace): %v", p, err)
	}
	return p
}

// syncBuffer collects what go-plugin logs about the plugin.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// hclogger lets pconnector/client call StandardWriter(nil), as Conduit's own
// logger adapter allows; hclog's would dereference the nil options.
type hclogger struct{ hclog.Logger }

func (h hclogger) StandardWriter(*hclog.StandardLoggerOptions) io.Writer {
	return h.Logger.StandardWriter(&hclog.StandardLoggerOptions{})
}

type launched struct {
	client *plugin.Client
	logs   *syncBuffer
}

func launch(t *testing.T, name string) *launched {
	t.Helper()
	logs := &syncBuffer{}
	logger := hclog.New(&hclog.LoggerOptions{
		Name:       name,
		Output:     logs,
		Level:      hclog.Trace,
		JSONFormat: true,
	})
	c, err := client.New(hclogger{logger}, binary(t, name), client.WithEnvVar("CONDUIT_CONNECTOR_LOG_LEVEL", "debug"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Kill)
	if _, err := c.Client(); err != nil {
		t.Fatalf("handshake with %s failed: %v\nlogs:\n%s", name, err, logs.String())
	}
	if v := c.NegotiatedVersion(); v != 3 {
		t.Fatalf("negotiated protocol version %d, want 3", v)
	}
	return &launched{client: c, logs: logs}
}

func dispense[T any](t *testing.T, l *launched, kind string) T {
	t.Helper()
	rpc, err := l.client.Client()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := rpc.Dispense(kind)
	if err != nil {
		t.Fatal(err)
	}
	p, ok := raw.(T)
	if !ok {
		t.Fatalf("dispensed %T", raw)
	}
	return p
}

func TestSpecify(t *testing.T) {
	for _, tc := range []struct {
		bin, param, side string
	}{
		{"generator-source", "records", "source"},
		{"file-destination", "path", "destination"},
	} {
		t.Run(tc.bin, func(t *testing.T) {
			l := launch(t, tc.bin)
			spec, err := dispense[pconnector.SpecifierPlugin](t, l, "specifier").
				Specify(context.Background(), pconnector.SpecifierSpecifyRequest{})
			if err != nil {
				t.Fatal(err)
			}
			params := spec.Specification.SourceParams
			if tc.side == "destination" {
				params = spec.Specification.DestinationParams
			}
			if _, ok := params[tc.param]; !ok {
				t.Fatalf("%s params %v lack %q", tc.side, params, tc.param)
			}
		})
	}
}

// The plugin's stderr reaches go-plugin as structured entries, not raw lines.
func TestLogFormatIsParsedByGoPlugin(t *testing.T) {
	l := launch(t, "generator-source")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, line := range strings.Split(l.logs.String(), "\n") {
			// A parsed entry keeps the plugin's message as @message and its
			// fields as fields; an unparsed line would carry the raw JSON text
			// in @message.
			if strings.Contains(line, `"@message":"plugin listening"`) && strings.Contains(line, `"protocol":3`) {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("go-plugin did not log a parsed 'plugin listening' entry; logs:\n%s", l.logs.String())
}

type source struct {
	t      *testing.T
	l      *launched
	plugin pconnector.SourcePlugin
	stream pconnector.SourceRunStreamClient
	cancel context.CancelFunc
}

func openSource(t *testing.T, cfg config.Config, pos opencdc.Position) *source {
	t.Helper()
	l := launch(t, "generator-source")
	p := dispense[pconnector.SourcePlugin](t, l, "source")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if _, err := p.Configure(ctx, pconnector.SourceConfigureRequest{Config: cfg}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Open(ctx, pconnector.SourceOpenRequest{Position: pos}); err != nil {
		t.Fatal(err)
	}
	s := p.(interface{ NewStream() pconnector.SourceRunStream }).NewStream()
	if err := p.Run(ctx, s); err != nil {
		t.Fatal(err)
	}
	return &source{t: t, l: l, plugin: p, stream: s.Client(), cancel: cancel}
}

func (s *source) read(n int) []opencdc.Record {
	s.t.Helper()
	var out []opencdc.Record
	for len(out) < n {
		resp, err := s.stream.Recv()
		if err != nil {
			s.t.Fatalf("Recv after %d records: %v", len(out), err)
		}
		out = append(out, resp.Records...)
	}
	return out
}

func (s *source) ack(recs ...opencdc.Record) {
	s.t.Helper()
	var pos []opencdc.Position
	for _, r := range recs {
		pos = append(pos, r.Position)
	}
	if err := s.stream.Send(pconnector.SourceRunRequest{AckPositions: pos}); err != nil {
		s.t.Fatal(err)
	}
}

func TestSourceReadAckStopTeardown(t *testing.T) {
	s := openSource(t, config.Config{"records": "10"}, nil)
	recs := s.read(10)
	for i, r := range recs {
		if got, want := string(r.Position), strconv.Itoa(i); got != want {
			t.Fatalf("record %d has position %q, want %q", i, got, want)
		}
		if r.Operation != opencdc.OperationCreate {
			t.Fatalf("record %d operation %v", i, r.Operation)
		}
		sd, ok := r.Payload.After.(opencdc.StructuredData)
		if !ok {
			t.Fatalf("record %d payload %T", i, r.Payload.After)
		}
		// Lossless values: a uint64 near the top of its range arrives exact.
		if got, want := sd["big"], uint64(math.MaxUint64-uint64(i)); got != want {
			t.Fatalf("record %d big = %#v, want %d", i, got, want)
		}
		if got, want := sd["id"], int64(i); got != want {
			t.Fatalf("record %d id = %#v, want %d", i, got, want)
		}
	}
	s.ack(recs[:5]...)
	stop, err := s.plugin.Stop(context.Background(), pconnector.SourceStopRequest{})
	if err != nil {
		t.Fatal(err)
	}
	// Stop names the last record actually sent.
	if string(stop.LastPosition) != "9" {
		t.Fatalf("Stop returned last position %q, want \"9\"", stop.LastPosition)
	}
	s.ack(recs[5:]...)
	s.cancel()
	if _, err := s.plugin.Teardown(context.Background(), pconnector.SourceTeardownRequest{}); err != nil {
		t.Fatal(err)
	}
}

func TestSourceResumesAfterStoredPosition(t *testing.T) {
	s := openSource(t, config.Config{"records": "10"}, opencdc.Position("4"))
	recs := s.read(5)
	if string(recs[0].Position) != "5" {
		t.Fatalf("first record after position 4 is %q, want \"5\"", recs[0].Position)
	}
}

// Invariant 2: a position that is not the next one the source sent never
// reaches the connector; the stream fails with a coded error.
func TestSourceUnexpectedAckFailsClosed(t *testing.T) {
	s := openSource(t, config.Config{"records": "10"}, nil)
	recs := s.read(3)
	s.ack(recs[1])
	for {
		_, err := s.stream.Recv()
		if err == nil {
			continue
		}
		if !strings.Contains(err.Error(), "plugin.source.ack_unexpected_position") {
			t.Fatalf("stream ended with %v, want plugin.source.ack_unexpected_position", err)
		}
		return
	}
}

// Invariants 2, 3 and 7 for this connector: after SIGKILL at an arbitrary
// point, a new process opened at the last acknowledged position delivers
// every later record, starting with the next one.
func TestSourceSIGKILLThenResume(t *testing.T) {
	s := openSource(t, config.Config{"records": "0"}, nil)
	recs := s.read(50)
	s.ack(recs[:20]...)
	pid := s.l.client.ReattachConfig().Pid
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := s.stream.Recv(); err != nil {
			break
		}
	}
	// Conduit would store position 19 (the last ack) and reopen from it.
	r := openSource(t, config.Config{"records": "0"}, recs[19].Position)
	got := r.read(10)
	for i, rec := range got[:10] {
		if want := strconv.Itoa(20 + i); string(rec.Position) != want {
			t.Fatalf("after restart record %d has position %q, want %q", i, rec.Position, want)
		}
	}
}

func TestDestinationWriteAckStopTeardown(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.jsonl")
	l := launch(t, "file-destination")
	p := dispense[pconnector.DestinationPlugin](t, l, "destination")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := p.Configure(ctx, pconnector.DestinationConfigureRequest{Config: config.Config{"path": out}}); err != nil {
		t.Fatal(err)
	}
	open, err := p.Open(ctx, pconnector.DestinationOpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !open.OrderedAcks {
		t.Fatal("destination does not declare ordered_acks")
	}
	s := p.(interface {
		NewStream() pconnector.DestinationRunStream
	}).NewStream()
	if err := p.Run(ctx, s); err != nil {
		t.Fatal(err)
	}
	stream := s.Client()

	var sent []opencdc.Record
	for b := 0; b < 3; b++ {
		var batch []opencdc.Record
		for i := 0; i < 1+b*2; i++ {
			n := len(sent) + len(batch)
			batch = append(batch, opencdc.Record{
				Position:  opencdc.Position("p" + strconv.Itoa(n)),
				Operation: opencdc.OperationSnapshot,
				Key:       opencdc.RawData(strconv.Itoa(n)),
				Payload: opencdc.Change{After: opencdc.StructuredData{
					"n":   int64(n),
					"max": uint64(math.MaxUint64),
				}},
			})
		}
		if err := stream.Send(pconnector.DestinationRunRequest{Records: batch}); err != nil {
			t.Fatal(err)
		}
		sent = append(sent, batch...)
	}

	var acks []pconnector.DestinationRunResponseAck
	for len(acks) < len(sent) {
		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after %d acks: %v", len(acks), err)
		}
		acks = append(acks, resp.Acks...)
	}
	for i, a := range acks {
		if string(a.Position) != string(sent[i].Position) || a.Error != "" {
			t.Fatalf("ack %d = %+v, want success for %q (acks must follow receive order)", i, a, sent[i].Position)
		}
	}
	if _, err := p.Stop(ctx, pconnector.DestinationStopRequest{LastPosition: sent[len(sent)-1].Position}); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := p.Teardown(context.Background(), pconnector.DestinationTeardownRequest{}); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	lines := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if !strings.Contains(sc.Text(), `"max":18446744073709551615`) {
			t.Fatalf("line %d lost the exact uint64: %s", lines, sc.Text())
		}
		lines++
	}
	if lines != len(sent) {
		t.Fatalf("file has %d lines, want %d", lines, len(sent))
	}
}

func TestDestinationMissingRequiredConfig(t *testing.T) {
	l := launch(t, "file-destination")
	p := dispense[pconnector.DestinationPlugin](t, l, "destination")
	_, err := p.Configure(context.Background(), pconnector.DestinationConfigureRequest{Config: config.Config{}})
	if err == nil || !strings.Contains(err.Error(), "plugin.config.missing") || !strings.Contains(err.Error(), `"path"`) {
		t.Fatalf("Configure without path: %v, want plugin.config.missing naming \"path\"", err)
	}
}

func TestUnknownConfigKeyIsRefused(t *testing.T) {
	l := launch(t, "generator-source")
	p := dispense[pconnector.SourcePlugin](t, l, "source")
	_, err := p.Configure(context.Background(), pconnector.SourceConfigureRequest{Config: config.Config{"recrods": "1"}})
	if err == nil || !strings.Contains(err.Error(), "plugin.config.unrecognized") {
		t.Fatalf("Configure with a misspelt key: %v, want plugin.config.unrecognized", err)
	}
}

// GRPCController.Shutdown returns and the process exits within go-plugin's
// 2s grace, even with a Run stream open.
func TestShutdownIsBounded(t *testing.T) {
	s := openSource(t, config.Config{"records": "0"}, nil)
	s.read(1)
	pid := s.l.client.ReattachConfig().Pid
	start := time.Now()
	s.l.client.Kill()
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Kill took %v", d)
	}
	// The process is gone (signal 0 fails).
	if err := syscall.Kill(pid, 0); err == nil || !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("process %d still exists after Kill: %v", pid, err)
	}
}

// Conduit sends one small Run request per record when records trickle in, and
// a destination that syncs every write falls behind. h2 (0.4.21) closes the
// connection with ENHANCE_YOUR_CALM ("too_many_data_frames") when too many
// small DATA frames sit unread, which ended real pipelines on Conduit v0.22.0
// before the SDK sized its HTTP/2 windows for it. All records must be
// written and acked, in order.
func TestDestinationManySmallRequestsWithASlowWriter(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.jsonl")
	l := launch(t, "file-destination")
	p := dispense[pconnector.DestinationPlugin](t, l, "destination")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := p.Configure(ctx, pconnector.DestinationConfigureRequest{Config: config.Config{"path": out}}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Open(ctx, pconnector.DestinationOpenRequest{}); err != nil {
		t.Fatal(err)
	}
	s := p.(interface {
		NewStream() pconnector.DestinationRunStream
	}).NewStream()
	if err := p.Run(ctx, s); err != nil {
		t.Fatal(err)
	}
	stream := s.Client()
	const n = 3000
	sendErr := make(chan error, 1)
	go func() {
		for i := 0; i < n; i++ {
			rec := opencdc.Record{
				Position:  opencdc.Position(strconv.Itoa(i)),
				Operation: opencdc.OperationCreate,
				Payload:   opencdc.Change{After: opencdc.RawData("x")},
			}
			if err := stream.Send(pconnector.DestinationRunRequest{Records: []opencdc.Record{rec}}); err != nil {
				sendErr <- err
				return
			}
		}
		sendErr <- nil
	}()
	got := 0
	for got < n {
		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after %d acks: %v", got, err)
		}
		for _, a := range resp.Acks {
			if string(a.Position) != strconv.Itoa(got) || a.Error != "" {
				t.Fatalf("ack %d = %+v", got, a)
			}
			got++
		}
	}
	if err := <-sendErr; err != nil {
		t.Fatal(err)
	}
}
