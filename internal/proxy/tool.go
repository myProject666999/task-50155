package proxy

import (
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"sync"
	"time"

	"jsonrpcproxy/internal/framing"
	"jsonrpcproxy/internal/jsonlite"
)

// Stats snapshots per-tool and aggregate counters.
type Stats struct {
	Name           string
	Mode           framing.Mode
	Alive          bool
	Pending        int
	Requests       uint64
	Responses      uint64
	Notifications  uint64
	DuplicateReply uint64
	LateAfterTTL   uint64
	Timeouts       uint64
	FrameErrors    uint64
	Restarts       uint64
	Reader         framing.Stats
}

// call is one outstanding platform request forwarded to this tool.
type call struct {
	id      []byte // raw JSON id token (owned copy)
	idKind  byte
	created time.Time
	timer   *time.Timer
	// batch slot bookkeeping; nil for ordinary single requests.
	collector *batchCollector
	slot      int
}

// Tool owns one child process and its two pipes. All pending-map mutation
// happens under mu; the reader goroutine and timeout timers both contend for
// it, and compare-and-delete gives every request exactly one settlement.
type Tool struct {
	cfg    Config
	log    *slog.Logger
	parent *Proxy

	mu         sync.Mutex
	cmd        *exec.Cmd
	stdin      *framing.Writer
	reader     *framing.Reader
	pending    map[string]*call
	batchHooks map[string]batchHook // ids attached to a batch before forwarding
	alive      bool
	dead       bool
	restarts   uint64

	// done is closed when the process has exited and pending calls settled.
	done chan struct{}

	statsMu sync.Mutex
	stat    Stats
}

// launch starts the child process and its reader goroutine.
func (p *Proxy) launch(cfg Config) (*Tool, error) {
	t := &Tool{
		cfg:     cfg,
		log:     p.log.With("tool", cfg.Name),
		parent:  p,
		pending: make(map[string]*call),
		done:    make(chan struct{}),
	}
	t.stat.Name = cfg.Name
	if err := t.spawn(); err != nil {
		return nil, err
	}
	go t.readLoop()
	return t, nil
}

func (t *Tool) spawn() error {
	cmd := exec.Command(t.cfg.Command, t.cfg.Args...)
	cmd.Env = append(cmd.Environ(), "JSONRPC_PROXY=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	// Tool stderr is inherited by the proxy's stderr for debuggability, never
	// mixed into the JSON-RPC stdout channel.
	cmd.Stderr = t.parent.stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	t.cmd = cmd
	t.stdin = framing.NewWriter(stdin, t.cfg.OutputFraming)
	t.reader = framing.NewReader(stdout, t.cfg.Name, t.log)
	// The reader only delimits frames; this layer validates each message in
	// classify(), so large payloads are scanned exactly once.
	t.reader.SetSkipBodyValidation(true)
	t.mu.Lock()
	t.alive = true
	t.dead = false
	t.mu.Unlock()
	// Reap the process when it exits.
	go func() {
		err := cmd.Wait()
		t.log.Info("tool process exited", "err", err)
		t.handleExit(err)
	}()
	return nil
}

// restart replaces a dead process. Outstanding calls are not replayed; the
// platform may retry once it gets the failure responses.
func (t *Tool) restart() error {
	t.mu.Lock()
	if t.alive {
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()
	if err := t.spawn(); err != nil {
		return err
	}
	t.statsMu.Lock()
	t.stat.Restarts++
	t.stat.Mode = framing.ModeUnknown
	t.statsMu.Unlock()
	go t.readLoop()
	return nil
}

// readLoop is the single goroutine consuming this tool's stdout. Because only
// one goroutine ever reads the pipe and every outbound write goes through the
// shared platform writer under its lock, channels can never cross-talk.
func (t *Tool) readLoop() {
	for {
		frame, err := t.reader.ReadFrame()
		// Mirror framing internals (which this goroutine alone may touch) into
		// the stats snapshot read by other goroutines.
		t.statsMu.Lock()
		t.stat.Mode = t.reader.Mode()
		t.stat.Reader = t.reader.Stats()
		t.statsMu.Unlock()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return // handleExit via cmd.Wait settles everything
			}
			if errors.Is(err, framing.ErrStreamDead) {
				t.log.Error("tool stream unrecoverable; killing process")
				t.killProcess()
				return
			}
			var fe *framing.FrameError
			if errors.As(err, &fe) {
				t.statsMu.Lock()
				t.stat.FrameErrors++
				t.statsMu.Unlock()
				// Recovered violation: keep reading per the framing's resync.
				continue
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return
			}
			t.log.Warn("tool read failed", "err", err)
			return
		}
		t.dispatch(frame)
	}
}

// dispatch routes one inbound tool frame: responses match pending requests,
// notifications are forwarded to the platform, requests from the tool are
// answered with method-not-found (the platform is the sole client here).
func (t *Tool) dispatch(frame []byte) {
	env, ins, err := classify(frame)
	if err != nil || ins.Kind != jsonlite.Object {
		t.statsMu.Lock()
		t.stat.FrameErrors++
		t.statsMu.Unlock()
		t.parent.writePlatform(errResponse([]byte("null"), codeParseError, "tool sent unparseable message", errString(err)))
		return
	}
	switch env.class {
	case classResponse:
		t.matchResponse(frame, env)
	case classNotification:
		t.statsMu.Lock()
		t.stat.Notifications++
		t.statsMu.Unlock()
		t.parent.forwardNotification(t.cfg.Name, frame)
	case classRequest:
		// Tool-initiated requests are not supported; answer per JSON-RPC.
		t.statsMu.Lock()
		t.stat.Notifications++
		t.statsMu.Unlock()
		id := env.id
		if !env.hasID {
			id = []byte("null")
		}
		_ = t.stdin.WriteFrame(errResponse(id, codeMethodNotFound, "tools must not initiate requests", nil))
	default:
		t.statsMu.Lock()
		t.stat.FrameErrors++
		t.statsMu.Unlock()
		t.parent.writePlatform(errResponse(nil, codeInvalidRequest, "tool message is neither request, response nor notification", nil))
	}
}

// matchResponse delivers a response to its pending request exactly once.
func (t *Tool) matchResponse(frame []byte, env envelope) {
	if !env.hasID {
		t.statsMu.Lock()
		t.stat.FrameErrors++
		t.statsMu.Unlock()
		t.parent.writePlatform(errResponse(nil, codeInvalidRequest, "response missing id", nil))
		return
	}
	key := string(env.id)
	t.mu.Lock()
	c, ok := t.pending[key]
	if !ok {
		t.mu.Unlock()
		// Duplicate (first copy already delivered) or late (timed out): drop.
		t.statsMu.Lock()
		if t.parent.wasTimedOut(key) {
			t.stat.LateAfterTTL++
		} else {
			t.stat.DuplicateReply++
		}
		t.statsMu.Unlock()
		return
	}
	delete(t.pending, key)
	if c.timer != nil {
		c.timer.Stop()
	}
	t.mu.Unlock()

	t.parent.settleJournal(c.id)
	t.statsMu.Lock()
	t.stat.Responses++
	t.statsMu.Unlock()
	// Copy the frame: it aliases the reader buffer, which the next ReadFrame
	// reuses, and a batch collector may hold it across that call.
	t.deliver(c, append([]byte{}, frame...))
}

// deliver sends a settled frame either straight to the platform (single call)
// or into its batch collector slot.
func (t *Tool) deliver(c *call, frame []byte) {
	if c.collector != nil {
		c.collector.fill(c.slot, frame)
		return
	}
	t.parent.writePlatform(frame)
}

// attachBatch links a not-yet-registered call id to a batch collector slot.
// It must run before the request is forwarded so an instant response finds
// the slot in place.
func (t *Tool) attachBatch(p *Proxy, bc *batchCollector, slot int, id []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.batchHooks == nil {
		t.batchHooks = make(map[string]batchHook)
	}
	t.batchHooks[string(id)] = batchHook{collector: bc, slot: slot}
}

// detachBatch removes a pre-registered batch hook when forwarding fails.
func (t *Tool) detachBatch(id string) {
	t.mu.Lock()
	delete(t.batchHooks, id)
	t.mu.Unlock()
}

type batchHook struct {
	collector *batchCollector
	slot      int
}

// forward sends one frame to the tool's stdin. A dead tool fails immediately,
// keeping new-request failure inside the 1 ms budget.
func (t *Tool) forward(frame []byte) error {
	t.mu.Lock()
	w := t.stdin
	alive := t.alive && !t.dead
	t.mu.Unlock()
	if !alive {
		return errToolClosed
	}
	if err := w.WriteFrame(frame); err != nil {
		t.log.Warn("write to tool failed", "err", err)
		t.killProcess()
		return err
	}
	return nil
}

// registerCall records a forwarded request and arms its timeout. A batch hook
// registered in advance (attachBatch) is moved onto the call so its response,
// timeout or death all fill the same collector slot.
func (t *Tool) registerCall(id []byte, kind byte, timeout time.Duration, p *Proxy) *call {
	now := time.Now()
	c := &call{id: append([]byte{}, id...), idKind: kind, created: now}
	key := string(id)
	t.mu.Lock()
	if _, exists := t.pending[key]; exists {
		t.mu.Unlock()
		return nil
	}
	if hook, ok := t.batchHooks[key]; ok {
		c.collector = hook.collector
		c.slot = hook.slot
		delete(t.batchHooks, key)
	}
	if timeout > 0 {
		c.timer = time.AfterFunc(timeout, func() { t.timeoutCall(key) })
	}
	t.pending[key] = c
	t.mu.Unlock()
	t.statsMu.Lock()
	t.stat.Requests++
	t.statsMu.Unlock()
	return c
}

// unregister removes a call that was registered but could not be sent,
// stopping its timeout so it can never fire later.
func (t *Tool) unregister(id []byte) {
	key := string(id)
	t.mu.Lock()
	if c, ok := t.pending[key]; ok {
		if c.timer != nil {
			c.timer.Stop()
		}
		delete(t.pending, key)
	}
	t.mu.Unlock()
}

// timeoutCall settles a request with a timeout error. If the response arrives
// at the same instant, the map delete is the tie-breaker: exactly one side wins.
func (t *Tool) timeoutCall(key string) {
	t.mu.Lock()
	c, ok := t.pending[key]
	if !ok {
		t.mu.Unlock()
		return // response won the race
	}
	delete(t.pending, key)
	t.mu.Unlock()

	t.parent.markTimedOut(key)
	t.parent.settleJournal(c.id)
	t.statsMu.Lock()
	t.stat.Timeouts++
	t.statsMu.Unlock()
	t.deliver(c, errResponse(c.id, codeTimeout, "request timed out waiting for tool", map[string]any{
		"tool":  t.cfg.Name,
		"after": time.Since(c.created).String(),
	}))
}

// handleExit fails every pending request within the 50 ms budget and marks the
// channel dead so subsequent new requests fail in ~1 ms.
func (t *Tool) handleExit(exitErr error) {
	t.mu.Lock()
	if t.dead {
		t.mu.Unlock()
		return
	}
	t.dead = true
	t.alive = false
	pending := t.pending
	hooks := t.batchHooks
	t.pending = make(map[string]*call)
	t.batchHooks = make(map[string]batchHook)
	close(t.done)
	t.mu.Unlock()

	t.parent.onToolExit(t)
	for _, c := range pending {
		if c.timer != nil {
			c.timer.Stop()
		}
		t.parent.settleJournal(c.id)
		t.deliver(c, errResponse(c.id, codeToolDead, "tool process exited before answering", map[string]any{
			"tool":  t.cfg.Name,
			"error": errString(exitErr),
		}))
	}
	// Batch slots whose request never made it to a pending registration.
	for id, hook := range hooks {
		hook.collector.fill(hook.slot, errResponse([]byte(id), codeToolDead, "tool process exited before forwarding", map[string]any{
			"tool": t.cfg.Name,
		}))
	}
	t.statsMu.Lock()
	t.stat.Alive = false
	t.stat.Pending = 0
	t.statsMu.Unlock()
	t.log.Warn("settled pending requests after tool exit", "count", len(pending))
}

func (t *Tool) killProcess() {
	t.mu.Lock()
	cmd := t.cmd
	dead := t.dead
	t.mu.Unlock()
	if dead || cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill() // cmd.Wait -> handleExit does the cleanup
}

// pendingCount returns the number of in-flight requests.
func (t *Tool) pendingCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.pending)
}

func (t *Tool) snapshot() Stats {
	t.statsMu.Lock()
	s := t.stat
	t.statsMu.Unlock()
	s.Pending = t.pendingCount()
	t.mu.Lock()
	s.Alive = t.alive && !t.dead
	t.mu.Unlock()
	return s
}

// wait blocks until the tool has exited (used by tests and graceful shutdown).
func (t *Tool) wait() { <-t.done }

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
