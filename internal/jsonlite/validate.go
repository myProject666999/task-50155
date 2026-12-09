package jsonlite

// validateAll reports whether buf is exactly one complete JSON document.
// It allocates nothing and captures no spans, which is the cheapest path for
// framing code that only needs a yes/no answer (the proxy separately runs the
// span-collecting Inspect when it must route a message).
func validateAll(buf []byte) error {
	if len(buf) == 0 {
		return &Error{Offset: 0, Msg: "empty document"}
	}
	v := validator{buf: buf}
	i := v.skipWS(0)
	if i == len(buf) {
		return &Error{Offset: i, Msg: "empty document"}
	}
	ni, err := v.value(i, 1)
	if err != nil {
		return err
	}
	j := v.skipWS(ni)
	if j != len(buf) {
		return &Error{Offset: j, Msg: ErrTrailingData.Error()}
	}
	return nil
}

type validator struct{ buf []byte }

func (v *validator) skipWS(i int) int {
	b := v.buf
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func (v *validator) fail(i int) (int, error) {
	return i, &Error{Offset: i, Msg: "invalid JSON"}
}

func (v *validator) value(i, depth int) (int, error) {
	if depth > MaxDepth {
		return v.fail(i)
	}
	b := v.buf
	if i >= len(b) {
		return v.fail(i)
	}
	switch b[i] {
	case '{':
		return v.object(i, depth)
	case '[':
		return v.array(i, depth)
	case '"':
		return v.str(i)
	case 't':
		return v.lit(i, "true")
	case 'f':
		return v.lit(i, "false")
	case 'n':
		return v.lit(i, "null")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return v.num(i)
	default:
		return v.fail(i)
	}
}

func (v *validator) object(i, depth int) (int, error) {
	b := v.buf
	i++
	i = v.skipWS(i)
	if i >= len(b) {
		return v.fail(i)
	}
	if b[i] == '}' {
		return i + 1, nil
	}
	for {
		i = v.skipWS(i)
		if i >= len(b) || b[i] != '"' {
			return v.fail(i)
		}
		ni, err := v.str(i)
		if err != nil {
			return ni, err
		}
		i = v.skipWS(ni)
		if i >= len(b) || b[i] != ':' {
			return v.fail(i)
		}
		i = v.skipWS(i + 1)
		if i >= len(b) {
			return v.fail(i)
		}
		ni, err = v.value(i, depth+1)
		if err != nil {
			return ni, err
		}
		i = v.skipWS(ni)
		if i >= len(b) {
			return v.fail(i)
		}
		switch b[i] {
		case ',':
			i++
			continue
		case '}':
			return i + 1, nil
		default:
			return v.fail(i)
		}
	}
}

func (v *validator) array(i, depth int) (int, error) {
	b := v.buf
	i++
	i = v.skipWS(i)
	if i >= len(b) {
		return v.fail(i)
	}
	if b[i] == ']' {
		return i + 1, nil
	}
	for {
		i = v.skipWS(i)
		if i >= len(b) {
			return v.fail(i)
		}
		ni, err := v.value(i, depth+1)
		if err != nil {
			return ni, err
		}
		i = v.skipWS(ni)
		if i >= len(b) {
			return v.fail(i)
		}
		switch b[i] {
		case ',':
			i++
			continue
		case ']':
			return i + 1, nil
		default:
			return v.fail(i)
		}
	}
}

func (v *validator) lit(i int, word string) (int, error) {
	b := v.buf
	if i+len(word) > len(b) || string(b[i:i+len(word)]) != word {
		return v.fail(i)
	}
	return i + len(word), nil
}

func (v *validator) str(i int) (int, error) {
	b := v.buf
	i++ // opening quote
	for i < len(b) {
		// Tight scan over ordinary content. A long plain string (the common
		// shape of large tool results) stays in this inner loop.
		j := i
		for j < len(b) && b[j] != '"' && b[j] != '\\' && b[j] >= 0x20 {
			j++
		}
		if j == len(b) {
			return v.fail(len(b))
		}
		switch {
		case b[j] == '"':
			return j + 1, nil
		case b[j] == '\\':
			if j+1 >= len(b) {
				return v.fail(j)
			}
			switch b[j+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i = j + 2
			case 'u':
				if j+6 > len(b) {
					return v.fail(j)
				}
				for k := j + 2; k < j+6; k++ {
					if !isHex(b[k]) {
						return v.fail(k)
					}
				}
				if isHighSurrogate(b[j:]) {
					if j+12 > len(b) || b[j+6] != '\\' || b[j+7] != 'u' ||
						!isLowSurrogate(b[j+6:]) {
						return v.fail(j)
					}
					i = j + 12
				} else {
					i = j + 6
				}
			default:
				return v.fail(j + 1)
			}
		default:
			// b[j] < 0x20: unescaped control character.
			return v.fail(j)
		}
	}
	return v.fail(i)
}

func (v *validator) num(i int) (int, error) {
	b := v.buf
	start := i
	if b[i] == '-' {
		i++
		if i >= len(b) {
			return v.fail(start)
		}
	}
	switch {
	case b[i] == '0':
		i++
	case b[i] >= '1' && b[i] <= '9':
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	default:
		return v.fail(i)
	}
	if i < len(b) && b[i] == '.' {
		i++
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return v.fail(i)
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return v.fail(i)
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i, nil
}
