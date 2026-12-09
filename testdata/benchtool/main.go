// Command benchtool is a minimal high-throughput JSON-RPC tool used only by
// the proxy benchmarks. It echoes each request id with a fixed result, speaks
// line framing on stdio, and does no real work so the measured cost is the
// proxy's, not the tool's.
package main

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
)

func main() {
	r := bufio.NewReaderSize(os.Stdin, 1<<20)
	w := bufio.NewWriterSize(os.Stdout, 1<<20)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			return
		}
		// Extract the raw id token without a full decode: find "id" then the
		// value up to the next comma/brace. Good enough for benchmark input.
		id := extractID(line)
		var out bytes.Buffer
		fmt.Fprintf(&out, `{"jsonrpc":"2.0","result":"ok","id":%s}`+"\n", id)
		w.Write(out.Bytes())
		w.Flush()
	}
}

func extractID(line []byte) []byte {
	key := []byte(`"id"`)
	i := bytes.Index(line, key)
	if i < 0 {
		return []byte("null")
	}
	j := i + len(key)
	for j < len(line) && (line[j] == ' ' || line[j] == '\t' || line[j] == ':') {
		j++
	}
	start := j
	if j < len(line) && line[j] == '"' {
		// String id: include quotes.
		k := j + 1
		for k < len(line) && line[k] != '"' {
			k++
		}
		return line[start : k+1]
	}
	for k := j; k < len(line); k++ {
		c := line[k]
		if c == ',' || c == '}' || c == ' ' || c == '\r' || c == '\n' {
			return line[start:k]
		}
	}
	return line[start:]
}
