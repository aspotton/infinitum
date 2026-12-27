package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"unicode/utf8"

	"github.com/ulikunitz/xz"
)

const maxEventBytes = 64 << 20

// DecodeEvent mirrors database.py::_row_to_event. A non-NULL blob wins even
// if corrupt. Never silently substitute the usually empty text column.
func DecodeEvent(plain string, blob []byte) (string, error) {
	if blob != nil {
		if len(blob) < 2 || blob[0] != 1 {
			return "", errors.New("missing or unknown event codec")
		}
		r, err := (xz.ReaderConfig{DictCap: 8 << 20}).NewReader(bytes.NewReader(blob[1:]))
		if err != nil {
			return "", err
		}
		raw, err := io.ReadAll(io.LimitReader(r, maxEventBytes+1))
		if err != nil {
			return "", err
		}
		if len(raw) > maxEventBytes {
			return "", errors.New("event exceeds 64 MiB decode budget")
		}
		plain = string(raw)
	}
	if !utf8.ValidString(plain) {
		return "", errors.New("invalid event UTF-8")
	}
	return plain, nil
}

// EncodeEvent uses the Python event format and its 2,048-character threshold.
func EncodeEvent(text string) (string, []byte, error) {
	if !utf8.ValidString(text) || len(text) > maxEventBytes {
		return "", nil, errors.New("invalid or oversized event")
	}
	if utf8.RuneCountInString(text) <= 2048 {
		return text, nil, nil
	}
	var buf bytes.Buffer
	buf.WriteByte(1)
	w, err := (xz.WriterConfig{DictCap: 1 << 20}).NewWriter(&buf)
	if err != nil {
		return "", nil, err
	}
	if _, err = io.WriteString(w, text); err != nil {
		return "", nil, err
	}
	if err = w.Close(); err != nil {
		return "", nil, err
	}
	return "", buf.Bytes(), nil
}

// decodeVector mirrors np.frombuffer(raw, float32, count=dim): an empty
// BLOB with dim 0 (which Python writes when a model returns an empty
// vector) reads as an empty slice, while any byte/length disagreement
// fails loud on both sides. Cosine scores an empty operand at zero, so
// the memory stays usable lexically.
func decodeVector(raw []byte, dim int) ([]float32, error) {
	if dim < 0 || len(raw)%4 != 0 || len(raw)/4 != dim {
		return nil, errors.New("invalid float32 vector length")
	}
	v := make([]float32, dim)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4:]))
		if math.IsNaN(float64(v[i])) || math.IsInf(float64(v[i]), 0) {
			return nil, errors.New("non-finite vector")
		}
	}
	return v, nil
}
