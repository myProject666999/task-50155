package proxy

import (
	"sync"
	"sync/atomic"
)

// batchCollector reassembles one ordered JSON-RPC batch response whose tool
// calls settle asynchronously on different tool reader goroutines. Every slot
// is filled exactly once (response, timeout or tool-death failure); when the
// last slot lands the assembled array is emitted once.
type batchCollector struct {
	results   [][]byte // indexed by original batch position; nil = not settled
	remaining int64
	once      sync.Once
	done      chan struct{}
	proxy     *Proxy
}

// fill writes one slot. It is safe to call concurrently; only the first fill
// of each slot counts, matching the single-settlement rule for requests.
func (bc *batchCollector) fill(index int, frame []byte) {
	if index < 0 || index >= len(bc.results) {
		return
	}
	if bc.results[index] != nil {
		return
	}
	bc.results[index] = frame
	if atomic.AddInt64(&bc.remaining, -1) == 0 {
		bc.once.Do(func() { close(bc.done) })
	}
}

// await blocks until every async slot settles, then writes one ordered batch
// frame. Notification slots stay nil and are omitted per JSON-RPC.
func (bc *batchCollector) await() {
	<-bc.done
	out := make([][]byte, 0, len(bc.results))
	for _, r := range bc.results {
		if r != nil {
			out = append(out, r)
		}
	}
	if len(out) == 0 {
		return
	}
	bc.proxy.writePlatform(joinArray(out))
}
