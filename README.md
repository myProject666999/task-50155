# jsonrpc-proxy

A multiplexing JSON-RPC 2.0 proxy between an agent platform (one peer over
stdin/stdout) and many community tool child processes, each on its own pipe
pair. It matches responses to requests by id, forwards progress notifications,
and fails every outstanding request the instant a tool process dies.

## Why it exists

Tool streams arrive with two different byte-level framings and a lot of rough
edges: non-JSON welcome banners, headers split across reads, duplicated or
missing length fields, oversize bodies, and processes that crash or never
answer. The proxy gives the platform one well-behaved JSON-RPC channel while
hiding all of that.

## Layout

```
cmd/jsonrpc-proxy      CLI: config + journal wiring, stdin/stdout loop
internal/jsonlite      allocation-free JSON validator and span scanner
internal/framing       line + Content-Length readers/writers, auto-detect, recovery
internal/journal       crash-recovery log (outstanding request ids)
internal/proxy         process lifecycle, id routing, timeouts, batching
testdata               python test tool + high-throughput Go benchmark tool
configs                example tool configuration
```

## Running

```sh
jsonrpc-proxy -config configs/tools.example.json -journal ./run/proxy.journal
```

The platform speaks JSON-RPC on the proxy's stdin/stdout. Each tool is a child
process declared in the config.

### Request forms

Shorthand (the part before `/` is the tool name):

```json
{"jsonrpc":"2.0","id":7,"method":"calculator/add","params":{"a":1,"b":2}}
```

Envelope form (a `tool` field selects the process):

```json
{"jsonrpc":"2.0","id":8,"method":"add","tool":"calculator","params":{"a":1}}
```

Per-call timeout override (milliseconds): add `"timeout": 2000`.

### Control methods (answered by the proxy itself)

- `tools/list` — registered tools and liveness
- `tools/stats` — per-tool counters and framing stats
- `tools/pending` — journaled outstanding requests
- `tools/restart` — relaunch a tool (`params: {"tool":"calculator"}`)

## Framing contract

Both tool framings are read by the same auto-detecting reader, and frame
boundaries depend only on the framing rules — never on how the OS happens to
segment the bytes.

- **Line framing**: one JSON message per `\n`-terminated line (a trailing `\r`
  is tolerated).
- **Content-Length framing**: RFC 822-style headers (case-insensitive names,
  CRLF or LF), a blank line, then exactly `Content-Length` bytes.

Non-JSON lines before the first frame are welcome banners: skipped, counted,
and logged. Recovery rules:

| Condition | Behavior |
|---|---|
| missing / non-numeric Content-Length | reported, resync at next frame, stream stays usable |
| duplicate Content-Length | agreeing duplicates accepted; conflicting ones reported |
| body shorter than declared | reported as a body error; next frame resyncs |
| length > 64 MiB | rejected; up to 1 GiB is drained to stay aligned, beyond that the channel is marked dead |
| malformed line after start | counted as a framing error and skipped |
| non-JSON welcome line | skipped and counted before the first message |

Exactly 64 MiB is accepted; 64 MiB + 1 is rejected.

## Routing and lifecycle semantics

- The response id is used as a raw JSON token map key, so numeric, string, and
  `null` ids all work and integers beyond float64 precision round-trip exactly.
- Payloads are forwarded byte-for-byte; messages are never decoded into
  `interface{}` trees on the hot path.
- A response arriving twice is delivered once; the second copy is counted as a
  duplicate and dropped.
- Timeouts are independent of tool behavior. A response that arrives after the
  timeout is dropped and counted as late. If timeout and response land at the
  same instant, the pending-map compare-and-delete settles the request exactly
  once.
- On process exit or pipe close, every pending request fails within ~50 ms with
  a clear tool-dead error; new requests against the dead tool fail in ~1 ms.
- Empty batches get an invalid-request error; batches up to 100,000 elements
  are routed element-by-element and reassembled in order, with notifications
  omitted from the reply.

## Crash recovery

The journal durably records each forwarded request and removes it on
settlement. On restart the proxy lists exactly the ids still unanswered —
never missing, never duplicated.

- A truncated/incomplete record at the end of the file costs only that one
  record.
- A checksum mismatch or structural damage anywhere in the middle is a hard
  error naming the byte offset, because silently skipping a middle record could
  make an id vanish.
- The log compacts automatically when removals make it much larger than the
  live set, so disk and memory stay flat over very long runs.

## Performance

Measured on this machine (single core for the per-channel numbers):

- Small (~200 B) line-framed messages: ~1.6M messages/s, zero heap
  allocations per frame (the 600k/s target is met with headroom).
- Content-Length large-message framing: ~1.5 GB/s; line-framed large
  messages: ~600 MB/s (targets were 400 and 200 MB/s).
- Full JSON validation of a message costs ~800 ns and also allocates nothing.
- A 50 MiB result adds ~1.28x its size in heap (64 MiB doubled buffer), inside
  the 1.5x budget; other channels are not blocked.
- 100k messages over one channel: heap and goroutine count stay flat; 500
  concurrent tool processes show no cross-talk and goroutines return to
  baseline after exit.

The framing reader only delimits frames; each message is JSON-validated once,
by the routing layer, so large payloads are scanned a single time.

## Testing

```sh
go test ./...                 # correctness + recovery + e2e
go test ./... -race           # data-race detector
go test ./... -bench .        # throughput and allocation benchmarks
```

The jsonlite package is cross-checked against `encoding/json` on tens of
thousands of generated and corrupted documents; the framing reader is run
through randomized byte segmentations to prove frame sequences are identical
regardless of read boundaries.
