package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"jsonrpcproxy/internal/framing"
	"jsonrpcproxy/internal/journal"
	"jsonrpcproxy/internal/jsonlite"
)

// DefaultTimeout applies when neither the call nor the tool config sets one.
const DefaultTimeout = 30 * time.Second

// Proxy is the whole multiplexer: one platform peer and N tool children.
type Proxy struct {
	log    *slog.Logger
	jrnl   *journal.Journal
	stderr io.Writer

	platformReader *framing.Reader
	platformWriter *framing.Writer
	outMu          sync.Mutex // serializes frames written to the platform

	mu    sync.RWMutex
	tools map[string]*Tool

	// timedOut remembers ids whose timeout has fired, so a late response can
	// be counted distinctly from a duplicate. Entries age out to stay bounded.
	timedOutMu sync.Mutex
	timedOut   map[string]time.Time

	DefaultTimeout time.Duration
	stopCh         chan struct{}
	stopped        bool
	stopMu         sync.Mutex
}

// Options wires a proxy. Journal may be nil when crash recovery is disabled.
type Options struct {
	PlatformIn   io.Reader
	PlatformOut  io.Writer
	PlatformMode framing.Mode
	Journal      *journal.Journal
	Log          *slog.Logger
	Stderr       io.Writer
	DefaultTTL   time.Duration
}

// New constructs a proxy without starting any tool yet.
func New(opts Options) *Proxy {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	stderr := opts.Stderr
	if stderr == nil {
		stderr = io.Discard
	}
	ttl := opts.DefaultTTL
	if ttl == 0 {
		ttl = DefaultTimeout
	}
	p := &Proxy{
		log:            log,
		jrnl:           opts.Journal,
		stderr:         stderr,
		platformReader: framing.NewReader(opts.PlatformIn, "platform", log),
		platformWriter: framing.NewWriter(opts.PlatformOut, opts.PlatformMode),
		tools:          make(map[string]*Tool),
		timedOut:       make(map[string]time.Time),
		DefaultTimeout: ttl,
		stopCh:         make(chan struct{}),
	}
	go p.sweepTimedOut()
	return p
}

// AddTool registers and launches a configured tool.
func (p *Proxy) AddTool(cfg Config) error {
	t, err := p.launch(cfg)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.tools[cfg.Name] = t
	p.mu.Unlock()
	return nil
}

func (p *Proxy) tool(name string) (*Tool, bool) {
	p.mu.RLock()
	t, ok := p.tools[name]
	p.mu.RUnlock()
	return t, ok
}

// Run consumes platform messages until EOF or Stop. Recovered framing errors
// are reported to the platform and the loop continues.
func (p *Proxy) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.stopCh:
			return nil
		default:
		}
		frame, err := p.platformReader.ReadFrame()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			var fe *framing.FrameError
			if errors.As(err, &fe) {
				p.writePlatform(errResponse(nil, codeFraming, "platform framing violation recovered", fe.Reason))
				continue
			}
			if errors.Is(err, framing.ErrStreamDead) {
				return err
			}
			return err
		}
		p.handlePlatformFrame(frame)
	}
}

// handlePlatformFrame parses one frame and dispatches object vs batch.
func (p *Proxy) handlePlatformFrame(frame []byte) {
	ins, err := jsonlite.InspectSimple(frame)
	if err != nil {
		p.writePlatform(errResponse(nil, codeParseError, "invalid JSON", errString(err)))
		return
	}
	switch ins.Kind {
	case jsonlite.Object:
		if resp := p.handleObject(frame, ins); resp != nil {
			p.writePlatform(resp)
		}
	case jsonlite.Array:
		p.handleBatch(frame, ins)
	default:
		p.writePlatform(errResponse(nil, codeInvalidRequest, "top-level JSON value must be object or array", nil))
	}
}

// handleBatch implements JSON-RPC batch semantics, including the empty-batch
// error, per-element validation and bounded fan-out.
func (p *Proxy) handleBatch(frame []byte, ins jsonlite.Result) {
	n := len(ins.Elements)
	if n == 0 {
		p.writePlatform(errResponse(nil, codeInvalidRequest, "batch must contain at least one element", nil))
		return
	}
	if n > MaxBatch {
		p.writePlatform(errResponse(nil, codeOversizeBatch,
			fmt.Sprintf("batch size %d exceeds limit %d", n, MaxBatch), nil))
		return
	}
	// Responses preserve element order. Notification slots stay nil and are
	// omitted from the reply; an all-notification batch yields no reply.
	results := make([][]byte, n)
	type asyncSlot struct {
		index int
		tool  *Tool
		env   envelope
	}
	var async []asyncSlot
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	for i, sp := range ins.Elements {
		elem := frame[sp.Start:sp.End]
		elemIns, derr := jsonlite.InspectSimple(elem)
		if derr != nil || elemIns.Kind != jsonlite.Object {
			results[i] = errResponse(nil, codeInvalidRequest, "batch element is not a valid JSON-RPC object", errString(derr))
			continue
		}
		env, _, _ := classify(elem)
		if env.class == classNotification {
			p.routeNotification(elem, elemIns)
			continue
		}
		if env.class != classRequest {
			results[i] = errResponse(safeID(env), codeInvalidRequest, "batch element is not a request", nil)
			continue
		}
		// Proxy-owned control methods answer inline (bounded goroutine fan-out).
		if isControlMethod(unquote(env.method)) {
			wg.Add(1)
			sem <- struct{}{}
			go func(i int, elem []byte, elemIns jsonlite.Result) {
				defer wg.Done()
				defer func() { <-sem }()
				if r := p.handleObject(elem, elemIns); r != nil {
					results[i] = r
				}
			}(i, elem, elemIns)
			continue
		}
		method := unquote(env.method)
		toolName, _, ok := resolveTarget(method, elem, elemIns)
		if !ok {
			results[i] = errResponse(env.id, codeInvalidRequest, "could not determine target tool", nil)
			continue
		}
		t, exists := p.tool(toolName)
		if !exists {
			results[i] = errResponse(env.id, codeToolNotFound, "unknown tool: "+toolName, nil)
			continue
		}
		async = append(async, asyncSlot{index: i, tool: t, env: env})
	}
	wg.Wait()
	if len(async) == 0 {
		out := make([][]byte, 0, n)
		for _, r := range results {
			if r != nil {
				out = append(out, r)
			}
		}
		if len(out) == 0 {
			return
		}
		p.writePlatform(joinArray(out))
		return
	}
	// Async batch: one collector; register it BEFORE forwarding so a response
	// can never arrive ahead of the slot registration.
	bc := &batchCollector{
		results:   results,
		remaining: int64(len(async)),
		done:      make(chan struct{}),
		proxy:     p,
	}
	for _, s := range async {
		s.tool.attachBatch(p, bc, s.index, s.env.id)
	}
	go bc.await()
	for _, s := range async {
		elem := frame[ins.Elements[s.index].Start:ins.Elements[s.index].End]
		elemIns, _ := jsonlite.InspectSimple(elem)
		env := s.env
		_, toolMethod, _ := resolveTarget(unquote(env.method), elem, elemIns)
		timeout := p.callTimeout(elem, elemIns, s.tool)
		if err := p.forwardToTool(s.tool, elem, elemIns, env, toolMethod, timeout); err != nil {
			// Immediate failure fills the slot directly and drops the pending
			// registration that forwardToTool did not create.
			s.tool.detachBatch(string(env.id))
			if errors.Is(err, errToolClosed) {
				bc.fill(s.index, errResponse(env.id, codeToolDead, "tool is not running", nil))
			} else if errors.Is(err, errDuplicateID) {
				bc.fill(s.index, errResponse(env.id, codeInvalidRequest, "duplicate request id already in flight", nil))
			} else {
				bc.fill(s.index, errResponse(env.id, codeToolFailure, "forward failed: "+err.Error(), nil))
			}
		}
	}
}

// handleObject routes one platform request. It returns a frame to write back,
// or nil when the response will arrive asynchronously (tool call) or never
// (notification).
func (p *Proxy) handleObject(frame []byte, ins jsonlite.Result) []byte {
	env, _, err := classify(frame)
	if err != nil {
		return errResponse(nil, codeParseError, "invalid JSON object", errString(err))
	}
	switch env.class {
	case classNotification:
		p.routeNotification(frame, ins)
		return nil
	case classRequest:
		return p.routeRequest(frame, ins, env)
	case classResponse:
		p.log.Debug("ignoring unsolicited response from platform")
		return nil
	default:
		return errResponse(safeID(env), codeInvalidRequest, "not a valid JSON-RPC 2.0 message", nil)
	}
}

func isControlMethod(method string) bool {
	switch method {
	case "tools/list", "proxy.tools.list",
		"tools/stats", "proxy.tools.stats",
		"tools/pending", "proxy.pending",
		"tools/restart", "proxy.tools.restart":
		return true
	}
	return false
}

// routeRequest handles proxy-owned methods itself and forwards tool methods.
func (p *Proxy) routeRequest(frame []byte, ins jsonlite.Result, env envelope) []byte {
	method := unquote(env.method)
	switch method {
	case "tools/list", "proxy.tools.list":
		return resultResponse(env.id, p.listTools())
	case "tools/stats", "proxy.tools.stats":
		return resultResponse(env.id, p.allStats())
	case "tools/pending", "proxy.pending":
		return resultResponse(env.id, p.pendingEntries())
	case "tools/restart", "proxy.tools.restart":
		return p.restartTool(frame, env, ins)
	}
	toolName, toolMethod, ok := resolveTarget(method, frame, ins)
	if !ok {
		return errResponse(env.id, codeInvalidRequest, "could not determine target tool; use tool/method or {\"tool\":...}", nil)
	}
	t, exists := p.tool(toolName)
	if !exists {
		return errResponse(env.id, codeToolNotFound, "unknown tool: "+toolName, nil)
	}
	timeout := p.callTimeout(frame, ins, t)
	if err := p.forwardToTool(t, frame, ins, env, toolMethod, timeout); err != nil {
		if errors.Is(err, errToolClosed) {
			return errResponse(env.id, codeToolDead, "tool is not running", map[string]any{"tool": toolName})
		}
		if errors.Is(err, errDuplicateID) {
			return errResponse(env.id, codeInvalidRequest, "duplicate request id already in flight", nil)
		}
		return errResponse(env.id, codeToolFailure, "forward failed: "+err.Error(), nil)
	}
	return nil // response arrives on the tool's reader loop
}

// resolveTarget maps a platform call to (tool, method).
func resolveTarget(method string, frame []byte, ins jsonlite.Result) (string, string, bool) {
	if sp, ok := ins.Field("tool", frame); ok {
		tool := unquote(spanBytes(frame, sp))
		if tool == "" {
			return "", "", false
		}
		m := method
		if sp2, ok2 := ins.Field("method", frame); ok2 {
			m = unquote(spanBytes(frame, sp2))
		}
		return tool, m, true
	}
	for i := 0; i < len(method); i++ {
		if method[i] == '/' {
			return method[:i], method[i+1:], true
		}
	}
	return "", "", false
}

// forwardToTool records the pending call and journal, then writes the frame to
// the tool. Registration MUST precede the write: a fast tool can answer before
// this function returns, and the reader goroutine must always find the pending
// entry already in place. A failed write rolls the registration back.
func (p *Proxy) forwardToTool(t *Tool, frame []byte, ins jsonlite.Result, env envelope, toolMethod string, timeout time.Duration) error {
	out := frame
	_, hasToolField := ins.Field("tool", frame)
	if !hasToolField {
		out = rewriteMethod(frame, ins, toolMethod)
	}
	c := t.registerCall(env.id, env.idKind, timeout, p)
	if c == nil {
		return errDuplicateID
	}
	p.recordJournal(t.cfg.Name, env.id, env.idKind)
	if err := t.forward(out); err != nil {
		// Roll back the registration so the id is not leaked as permanently
		// in-flight; no response can arrive for a request that never sent.
		t.unregister(env.id)
		p.settleJournal(env.id)
		return err
	}
	return nil
}

var errDuplicateID = errors.New("duplicate request id already in flight")

func (p *Proxy) callTimeout(frame []byte, ins jsonlite.Result, t *Tool) time.Duration {
	if sp, ok := ins.Field("timeout", frame); ok {
		if n, err := scanInt(frame, sp); err == nil && n > 0 {
			return msTimeout(n)
		}
	}
	if t.cfg.Timeout > 0 {
		return t.cfg.Timeout
	}
	return p.DefaultTimeout
}

// routeNotification forwards notifications (no journal, no pending entry).
func (p *Proxy) routeNotification(frame []byte, ins jsonlite.Result) {
	env, _, err := classify(frame)
	if err != nil || env.method == nil {
		return
	}
	toolName, toolMethod, ok := resolveTarget(unquote(env.method), frame, ins)
	if !ok {
		return
	}
	t, exists := p.tool(toolName)
	if !exists {
		return
	}
	out := frame
	if _, hasToolField := ins.Field("tool", frame); !hasToolField {
		out = rewriteMethod(frame, ins, toolMethod)
	}
	_ = t.forward(out)
}

// forwardNotification wraps a tool-initiated notification for the platform
// without decoding its params.
func (p *Proxy) forwardNotification(toolName string, frame []byte) {
	env, ins, err := classify(frame)
	if err != nil || env.method == nil {
		p.writePlatform(frame)
		return
	}
	method := unquote(env.method)
	var params []byte
	if sp, ok := ins.Field("params", frame); ok {
		params = spanBytes(frame, sp)
	} else {
		params = []byte("null")
	}
	wrapped := fmt.Appendf(nil,
		`{"jsonrpc":"2.0","method":"%s/event","params":{"tool":%q,"event":%q,"payload":%s}}`,
		toolName, toolName, method, params)
	p.writePlatform(wrapped)
}

// ---- journal helpers ----

func (p *Proxy) recordJournal(tool string, id []byte, kind byte) {
	if p.jrnl == nil {
		return
	}
	if err := p.jrnl.Add(tool, id, kind); err != nil {
		p.log.Warn("journal add failed", "err", err)
	}
}

func (p *Proxy) settleJournal(id []byte) {
	if p.jrnl == nil {
		return
	}
	if err := p.jrnl.Remove(id); err != nil {
		p.log.Warn("journal remove failed", "err", err)
	}
}

func (p *Proxy) pendingEntries() []journal.Entry {
	if p.jrnl == nil {
		return []journal.Entry{}
	}
	return p.jrnl.Pending()
}

// ---- timeout bookkeeping ----

func (p *Proxy) markTimedOut(id string) {
	p.timedOutMu.Lock()
	p.timedOut[id] = time.Now()
	p.timedOutMu.Unlock()
}

func (p *Proxy) wasTimedOut(id string) bool {
	p.timedOutMu.Lock()
	_, ok := p.timedOut[id]
	p.timedOutMu.Unlock()
	return ok
}

func (p *Proxy) sweepTimedOut() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case now := <-ticker.C:
			p.timedOutMu.Lock()
			for k, t := range p.timedOut {
				if now.Sub(t) > 5*time.Minute {
					delete(p.timedOut, k)
				}
			}
			p.timedOutMu.Unlock()
		}
	}
}

// ---- lifecycle ----

func (p *Proxy) onToolExit(t *Tool) {
	p.log.Warn("tool channel closed", "tool", t.cfg.Name)
}

// writePlatform is the single chokepoint for outbound platform frames.
func (p *Proxy) writePlatform(frame []byte) {
	p.outMu.Lock()
	defer p.outMu.Unlock()
	if err := p.platformWriter.WriteFrame(frame); err != nil {
		p.log.Warn("write to platform failed", "err", err)
	}
}

func (p *Proxy) listTools() []map[string]any {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]map[string]any, 0, len(p.tools))
	for name, t := range p.tools {
		s := t.snapshot()
		out = append(out, map[string]any{
			"name":    name,
			"alive":   s.Alive,
			"framing": s.Mode.String(),
			"pending": s.Pending,
		})
	}
	return out
}

func (p *Proxy) allStats() map[string]Stats {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make(map[string]Stats, len(p.tools))
	for name, t := range p.tools {
		out[name] = t.snapshot()
	}
	return out
}

func (p *Proxy) restartTool(frame []byte, env envelope, ins jsonlite.Result) []byte {
	sp, ok := ins.Field("params", frame)
	if !ok {
		return errResponse(env.id, codeInvalidParams, "params with tool name required", nil)
	}
	var params struct {
		Tool string `json:"tool"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(spanBytes(frame, sp), &params); err != nil {
		return errResponse(env.id, codeInvalidParams, "invalid params: "+err.Error(), nil)
	}
	name := params.Tool
	if name == "" {
		name = params.Name
	}
	t, exists := p.tool(name)
	if !exists {
		return errResponse(env.id, codeToolNotFound, "unknown tool: "+name, nil)
	}
	if err := t.restart(); err != nil {
		return errResponse(env.id, codeToolFailure, "restart failed: "+err.Error(), nil)
	}
	return resultResponse(env.id, map[string]any{"restarted": name})
}

// Stop gracefully terminates all tool processes.
func (p *Proxy) Stop() {
	p.stopMu.Lock()
	if p.stopped {
		p.stopMu.Unlock()
		return
	}
	p.stopped = true
	close(p.stopCh)
	p.stopMu.Unlock()

	p.mu.RLock()
	tools := make([]*Tool, 0, len(p.tools))
	for _, t := range p.tools {
		tools = append(tools, t)
	}
	p.mu.RUnlock()
	for _, t := range tools {
		t.killProcess()
	}
	if p.jrnl != nil {
		_ = p.jrnl.Flush()
	}
}
