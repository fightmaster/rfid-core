package tcp

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

type countingReader struct {
	r io.Reader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.n += int64(n)
	return n, err
}

func TestDecodeJSONStreamBoundsMalformedAndOversizedFrames(t *testing.T) {
	for _, input := range []string{
		strings.Repeat("{@", 1_000_000),
		`{"value":"` + strings.Repeat("x", 1_000_000) + `"}`,
	} {
		const limit = 10240
		source := &countingReader{r: strings.NewReader(input)}
		calls := 0
		err := decodeJSONStream(source, limit, func([]byte) bool { calls++; return true })
		if !errors.Is(err, io.ErrShortBuffer) || calls != 0 {
			t.Fatalf("oversized frame: err=%v callbacks=%d", err, calls)
		}
		if source.n > limit+65536 {
			t.Fatalf("framer consumed %d bytes beyond bounded lookahead", source.n)
		}
	}
}

func TestDecodeJSONStreamPreservesFramesAndRecoversWithoutReaderChains(t *testing.T) {
	frames := []string{`{"text":"} [ \\\"","nested":[{"x":1}]}`, `[{"battery":79}]`}
	input := "ok\n" + frames[0] + "@@@{invalid}" + strings.Repeat("{bad}", 1000) + frames[1]
	var got []string
	err := decodeJSONStream(strings.NewReader(input), 10240, func(raw []byte) bool {
		got = append(got, string(raw))
		return true
	})
	if !errors.Is(err, io.EOF) || !reflect.DeepEqual(frames, got) {
		t.Fatalf("recovered frames=%q err=%v, want %q", got, err, frames)
	}
}

func TestDecodeJSONStreamAppliesDefaultLimitAndAllowsExactBoundary(t *testing.T) {
	frame := `{"x":1}`
	for _, limit := range []int64{0, -1, int64(len(frame))} {
		calls := 0
		err := decodeJSONStream(strings.NewReader(frame), limit, func([]byte) bool { calls++; return true })
		if !errors.Is(err, io.EOF) || calls != 1 {
			t.Fatalf("limit=%d: err=%v callbacks=%d", limit, err, calls)
		}
	}
	err := decodeJSONStream(strings.NewReader(strings.Repeat("[", defaultMaxLineLenBytes+1)), 0, func([]byte) bool {
		t.Fatal("oversized default-limit frame reached callback")
		return true
	})
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("default limit error=%v", err)
	}
}
