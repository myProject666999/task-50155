// Package proxy implements the JSON-RPC 2.0 multiplexing proxy between the
// platform (one peer over stdin/stdout) and many tool child processes (each on
// its own pipe pair).
//
// Design properties demanded by the specification:
//
//   - Response routing uses the raw JSON id token as map key, so numeric,
//     string and null ids all work and huge integers keep their precision.
//   - Frames are forwarded as the exact bytes the peer sent; payloads are
//     never decoded into interface{} trees (bounded memory, no hot-path
//     reflection).
//   - Each tool channel is handled by one reader goroutine plus the shared
//     output writer's lock, so messages from different channels can never mix.
//   - Timeouts, late responses and process death all settle a request exactly
//     once via compare-and-delete on the pending map.
package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jsonrpcproxy/internal/framing"
	"jsonrpcproxy/internal/jsonlite"
)

// JSON-RPC 2.0 error codes (standard) plus a proxy-specific range.
const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603
	// -32000..-32099 is the reserved implementation-defined range.
	codeToolDead      = -32000
	codeTimeout       = -32001
	codeToolNotFound  = -32002
	codeFraming       = -32003
	codeToolFailure   = -32004
	codeOversizeBatch = -32005
)

// Limits.
const (
	// MaxBatch is the largest batch accepted in one message. Larger batches
	// get an invalid-request error rather than consuming unbounded memory.
	MaxBatch = 100_000
	// maxInFlight bounds goroutine fan-out when fanning a platform batch.
	maxInFlight = 4096
)

// Config describes one tool child process.
type Config struct {
	Name    string
	Command string
	Args    []string
	// OutputFraming selects the framing used when writing to the tool's stdin;
	// zero means line framing, which every line-oriented tool accepts.
	OutputFraming framing.Mode
	// Timeout is the default per-request timeout; zero uses Proxy.DefaultTimeout.
	Timeout time.Duration
}

// envelopeClass is what a top-level JSON object looks like to the router.
type envelopeClass uint8

const (
	classUnknown      envelopeClass = iota
	classRequest                    // has method + non-null id
	classNotification               // has method, no id or null id
	classResponse                   // has result/error + id
)

// envelope is the routing view of one JSON object. Spans index the frame
// bytes passed to classify and must not outlive that frame's handling.
type envelope struct {
	class  envelopeClass
	method []byte // raw string token including quotes, nil if absent
	id     []byte // raw id token including quotes; nil means absent
	hasID  bool
	idKind byte
}

// classify validates and inspects a frame, returning its routing envelope.
// The returned slices alias frame.
func classify(frame []byte) (envelope, jsonlite.Result, error) {
	ins, err := jsonlite.InspectSimple(frame)
	if err != nil {
		return envelope{}, ins, err
	}
	var e envelope
	if s, ok := ins.Field("method", frame); ok {
		e.method = frame[s.Start:s.End]
	}
	if s, ok := ins.Field("id", frame); ok {
		e.hasID = true
		e.id = frame[s.Start:s.End]
		e.idKind = idKindOf(e.id)
	}
	_, hasResult := ins.Field("result", frame)
	_, hasError := ins.Field("error", frame)
	switch {
	case e.method != nil:
		// Per JSON-RPC 2.0 a notification has NO id member at all. An explicit
		// null id is still a request that expects a response.
		if e.hasID {
			e.class = classRequest
		} else {
			e.class = classNotification
		}
	case hasResult || hasError:
		e.class = classResponse
	default:
		e.class = classUnknown
	}
	return e, ins, nil
}

const (
	journalIDNull   = 0
	journalIDBool   = 1
	journalIDNumber = 2
	journalIDString = 3
)

func idKindOf(token []byte) byte {
	if len(token) == 0 {
		return journalIDNull
	}
	switch token[0] {
	case '"':
		return journalIDString
	case 'n':
		return journalIDNull
	case 't', 'f':
		return journalIDBool
	default:
		return journalIDNumber
	}
}

// rpcError is the JSON-RPC error object shape.
type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// errResponse builds a complete JSON-RPC error response. id is the raw token
// (use []byte("null") when the request id is unknown) and is copied verbatim.
func errResponse(id []byte, code int, message string, data any) []byte {
	var dataRaw json.RawMessage
	if data != nil {
		b, err := json.Marshal(data)
		if err == nil {
			dataRaw = b
		}
	}
	e := rpcError{Code: code, Message: message, Data: dataRaw}
	eb, _ := json.Marshal(e)
	if id == nil {
		id = []byte("null")
	}
	return []byte(fmt.Sprintf(`{"jsonrpc":"2.0","error":%s,"id":%s}`, eb, id))
}

// resultResponse is used for the proxy's own platform methods.
func resultResponse(id []byte, result any) []byte {
	rb, _ := json.Marshal(result)
	if id == nil {
		id = []byte("null")
	}
	return []byte(fmt.Sprintf(`{"jsonrpc":"2.0","result":%s,"id":%s}`, rb, id))
}

// errToolClosed is returned by calls when their tool exits mid-flight.
var errToolClosed = errors.New("tool process exited")
