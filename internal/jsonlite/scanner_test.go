package jsonlite

import (
	"encoding/json"
	"math/rand"
	"testing"
)

func TestInspectBasics(t *testing.T) {
	cases := []struct {
		name string
		in   string
		kind Kind
	}{
		{"object", `{"a":1}`, Object},
		{"nested object", `{"a":{"b":[1,2,{}]}}`, Object},
		{"array", `[1,"two",null,true,false]`, Array},
		{"number", `42`, Scalar},
		{"string", `"hi"`, Scalar},
		{"null", `null`, Scalar},
		{"true", `true`, Scalar},
		{"empty object", `{}`, Object},
		{"empty array", `[]`, Array},
		{"whitespace", "  \n\t { \"a\" : 1 } \r\n", Object},
		{"unicode", `{"中文":"😀 emoji","emoji":"🎉"}`, Object},
		{"escapes", `{"a":"\n\t\"\\\/\b\f\r"}`, Object},
		{"surrogate pair", `{"a":"😀"}`, Object},
		{"big int", `{"id":900719925474099312345}`, Object},
		{"neg fraction exp", `{"a":-1.25e-3}`, Object},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := InspectSimple([]byte(tc.in))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Kind != tc.kind {
				t.Fatalf("kind = %d, want %d", res.Kind, tc.kind)
			}
		})
	}
}

func TestFieldSpans(t *testing.T) {
	frame := `{"jsonrpc":"2.0","method":"calc/add","id":7,"params":{"x":1}}`
	res, err := InspectSimple([]byte(frame))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"jsonrpc": `"2.0"`,
		"method":  `"calc/add"`,
		"id":      `7`,
		"params":  `{"x":1}`,
	}
	for k, v := range want {
		sp, ok := res.Field(k, []byte(frame))
		if !ok {
			t.Fatalf("missing field %s", k)
		}
		if got := frame[sp.Start:sp.End]; got != v {
			t.Fatalf("field %s = %q, want %q", k, got, v)
		}
	}
}

func TestArrayElementSpans(t *testing.T) {
	frame := ` [1 , "two" ,{"a":2}, null ] `
	res, err := InspectSimple([]byte(frame))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Elements) != 4 {
		t.Fatalf("elements = %d, want 4", len(res.Elements))
	}
	want := []string{"1", `"two"`, `{"a":2}`, "null"}
	for i, sp := range res.Elements {
		if got := frame[sp.Start:sp.End]; got != want[i] {
			t.Fatalf("elem %d = %q, want %q", i, got, want[i])
		}
	}
}

func TestInvalidJSON(t *testing.T) {
	bad := []string{
		``, `{`, `}`, `[`, `]`, `,`, `{"a"}`, `{"a":}`, `{'a':1}`,
		`{"a" 1}`, `[1,]`, `{"a":1,}`, `tru`, `nul`, `undefined`,
		`01`, `1.`, `1.e3`, `-.5`, `[1 2]`, `{"a":"unterminated}`,
		`"bad\escape"`, `"bad\u12zz"`, `"\x00"`,
		`{"a":1} trailing`, `123abc`, `[1,2`, `{"a":NaN}`,
		`"lone high surrogate \uD800"`,
	}
	for _, in := range bad {
		if err := Valid([]byte(in)); err == nil {
			t.Errorf("expected error for %q", in)
		}
	}
}

func TestValidControlInString(t *testing.T) {
	// Escaped control char is fine; raw control byte is not.
	if err := Valid([]byte(`{"a":"\u0000"}`)); err != nil {
		t.Fatalf("escaped control rejected: %v", err)
	}
	raw := []byte("{\"a\":\"\x00\"}")
	if err := Valid(raw); err == nil {
		t.Fatal("raw control byte should be rejected")
	}
}

func TestDepthLimit(t *testing.T) {
	deep := make([]byte, 0, MaxDepth*2+10)
	for i := 0; i < MaxDepth+10; i++ {
		deep = append(deep, '[')
	}
	for i := 0; i < MaxDepth+10; i++ {
		deep = append(deep, ']')
	}
	if err := Valid(deep); err == nil {
		t.Fatal("expected depth-limit error")
	}
	// Exactly at the limit is accepted.
	ok := make([]byte, 0, MaxDepth*2)
	for i := 0; i < MaxDepth; i++ {
		ok = append(ok, '[')
	}
	for i := 0; i < MaxDepth; i++ {
		ok = append(ok, ']')
	}
	if err := Valid(ok); err != nil {
		t.Fatalf("depth at limit rejected: %v", err)
	}
}

// TestDifferentialFuzz compares validity verdicts and structural counts
// against encoding/json on thousands of random documents.
func TestDifferentialFuzz(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for iter := 0; iter < 20000; iter++ {
		doc := genJSON(rng, rng.Intn(6), true)
		ourErr := Valid(doc)
		var ref any
		refErr := json.Unmarshal(doc, &ref)
		if (ourErr == nil) != (refErr == nil) {
			t.Fatalf("verdict mismatch for %q: ours=%v ref=%v", doc, ourErr, refErr)
		}
	}
	// Same for deliberately corrupted documents.
	for iter := 0; iter < 20000; iter++ {
		doc := genJSON(rng, rng.Intn(5), false)
		ourErr := Valid(doc)
		var ref any
		refErr := json.Unmarshal(doc, &ref)
		if (ourErr == nil) != (refErr == nil) {
			t.Fatalf("corrupt verdict mismatch for %q: ours=%v ref=%v", doc, ourErr, refErr)
		}
	}
}

// TestValidatorMatchesScanner pins the allocation-free Valid path to the
// span-collecting Inspect path and to encoding/json, including strings with
// escaped quotes that previously confused a fast/slow split.
func TestValidatorMatchesScanner(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	corpus := [][]byte{
		[]byte(`"中\"BBA中A"`),
		[]byte(`{"a":"x\"y","b":"z"}`),
		[]byte(`["a\"b","c\\d","e\nf"]`),
		[]byte(`"tab\there"`),
		[]byte(`{"u":"A中😀"}`),
		[]byte(`"trailing backslash \\ \" done"`),
		[]byte(`{"nested":{"deep":{"s":"a\\\"b"}}}`),
	}
	for iter := 0; iter < 30000; iter++ {
		corpus = append(corpus, genJSON(rng, rng.Intn(6), iter%2 == 0))
	}
	for _, doc := range corpus {
		verr := Valid(doc)
		_, _, _, ierr := Inspect(doc, nil, nil)
		var ref any
		refErr := json.Unmarshal(doc, &ref)
		if (verr == nil) != (ierr == nil) {
			t.Fatalf("Valid/Inspect disagree for %q: valid=%v inspect=%v", doc, verr, ierr)
		}
		if (verr == nil) != (refErr == nil) {
			t.Fatalf("Valid/json disagree for %q: valid=%v ref=%v", doc, verr, refErr)
		}
	}
}

func genJSON(rng *rand.Rand, depth int, wellFormed bool) []byte {
	var b []byte
	genValue(rng, &b, depth)
	if !wellFormed && len(b) > 2 {
		// Corrupt a random byte or truncate.
		switch rng.Intn(3) {
		case 0:
			b = b[:rng.Intn(len(b))]
		case 1:
			i := rng.Intn(len(b))
			b[i] = byte(" \x00,}["[rng.Intn(5)])
		case 2:
			i := rng.Intn(len(b))
			b = append(b[:i], append([]byte{'X'}, b[i:]...)...)
		}
	}
	return b
}

func genValue(rng *rand.Rand, b *[]byte, depth int) {
	if depth == 0 {
		genScalar(rng, b)
		return
	}
	switch rng.Intn(4) {
	case 0:
		genScalar(rng, b)
	case 1:
		*b = append(*b, '[')
		n := rng.Intn(4)
		for i := 0; i < n; i++ {
			if i > 0 {
				*b = append(*b, ',')
			}
			genValue(rng, b, depth-1)
		}
		*b = append(*b, ']')
	case 2:
		*b = append(*b, '{')
		n := rng.Intn(4)
		for i := 0; i < n; i++ {
			if i > 0 {
				*b = append(*b, ',')
			}
			*b = append(*b, quote(genKey(rng))...)
			*b = append(*b, ':')
			genValue(rng, b, depth-1)
		}
		*b = append(*b, '}')
	default:
		*b = append(*b, ' ')
		genValue(rng, b, depth-1)
	}
}

func genScalar(rng *rand.Rand, b *[]byte) {
	switch rng.Intn(6) {
	case 0:
		*b = append(*b, []byte(quote(randString(rng)))...)
	case 1:
		*b = append(*b, []byte(itoa(rng.Intn(1000)-500))...)
	case 2:
		*b = append(*b, 'n', 'u', 'l', 'l')
	case 3:
		*b = append(*b, 't', 'r', 'u', 'e')
	case 4:
		*b = append(*b, 'f', 'a', 'l', 's', 'e')
	case 5:
		*b = append(*b, []byte(floatLit(rng))...)
	}
}

func genKey(rng *rand.Rand) string {
	keys := []string{"a", "method", "id", "中文", "x y", "emoji😀"}
	return keys[rng.Intn(len(keys))]
}

func randString(rng *rand.Rand) string {
	runes := []rune("abcABC 中文😀\n\t\\\"")
	n := rng.Intn(8)
	out := make([]rune, n)
	for i := range out {
		out[i] = runes[rng.Intn(len(runes))]
	}
	return string(out)
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func floatLit(rng *rand.Rand) string {
	f := float64(rng.Intn(10000)) / 17.0
	b, _ := json.Marshal(f)
	return string(b)
}
