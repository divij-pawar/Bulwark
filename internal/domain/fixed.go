// Package domain holds the core trading types shared by every service.
package domain

import (
	"errors"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// Scale is the fixed-point denominator: 1 unit == 1e-8.
const Scale = 100_000_000

const scaleDigits = 8

// Fixed is a signed fixed-point decimal with 8 fractional digits. It is used
// for every quantity, price and money amount so that risk arithmetic is exact
// and allocation free. The representable range is roughly ±92 billion.
type Fixed int64

// ErrOverflow is returned by checked operations whose result does not fit.
var ErrOverflow = errors.New("fixed-point overflow")

// FromInt converts a whole number.
func FromInt(i int64) Fixed { return Fixed(i * Scale) }

// FromFloat converts a float, rounding to the nearest representable value.
// Intended for configuration and simulation, never for accounting.
func FromFloat(f float64) Fixed { return Fixed(math.Round(f * Scale)) }

// Float converts to float64 for analytics (VaR, metrics) only.
func (f Fixed) Float() float64 { return float64(f) / Scale }

// Abs returns |f|.
func (f Fixed) Abs() Fixed {
	if f < 0 {
		return -f
	}
	return f
}

// Sign returns -1, 0 or 1.
func (f Fixed) Sign() int {
	switch {
	case f > 0:
		return 1
	case f < 0:
		return -1
	}
	return 0
}

// MulChecked returns a*b, truncated toward zero, using a 128-bit
// intermediate so that the product never silently wraps.
func MulChecked(a, b Fixed) (Fixed, error) {
	neg := (a < 0) != (b < 0)
	hi, lo := bits.Mul64(uabs(a), uabs(b))
	if hi >= Scale {
		return 0, ErrOverflow
	}
	q, _ := bits.Div64(hi, lo, Scale)
	return signed(q, neg)
}

// Mul is MulChecked that saturates instead of failing. Risk checks treat a
// saturated value as "too large", which always fails safe.
func Mul(a, b Fixed) Fixed {
	r, err := MulChecked(a, b)
	if err != nil {
		if (a < 0) != (b < 0) {
			return math.MinInt64 + 1
		}
		return math.MaxInt64
	}
	return r
}

// DivChecked returns a/b truncated toward zero.
func DivChecked(a, b Fixed) (Fixed, error) {
	if b == 0 {
		return 0, errors.New("fixed-point division by zero")
	}
	neg := (a < 0) != (b < 0)
	hi, lo := bits.Mul64(uabs(a), Scale)
	ub := uabs(b)
	if hi >= ub {
		return 0, ErrOverflow
	}
	q, _ := bits.Div64(hi, lo, ub)
	return signed(q, neg)
}

// Div is DivChecked that returns 0 on division by zero and saturates on
// overflow.
func Div(a, b Fixed) Fixed {
	r, err := DivChecked(a, b)
	if err != nil {
		if b == 0 {
			return 0
		}
		if (a < 0) != (b < 0) {
			return math.MinInt64 + 1
		}
		return math.MaxInt64
	}
	return r
}

// MulBps returns f * bps / 10_000.
func MulBps(f Fixed, bps int32) Fixed {
	return Mul(f, Fixed(int64(bps)*Scale/10_000))
}

// AddSat adds with saturation.
func AddSat(a, b Fixed) Fixed {
	s := a + b
	if a > 0 && b > 0 && s < 0 {
		return math.MaxInt64
	}
	if a < 0 && b < 0 && s >= 0 {
		return math.MinInt64 + 1
	}
	return s
}

func uabs(f Fixed) uint64 {
	if f < 0 {
		return uint64(-f)
	}
	return uint64(f)
}

func signed(q uint64, neg bool) (Fixed, error) {
	if q > math.MaxInt64 {
		return 0, ErrOverflow
	}
	if neg {
		return -Fixed(q), nil
	}
	return Fixed(q), nil
}

// String renders the shortest exact decimal, e.g. "1.5", "-0.00000001".
func (f Fixed) String() string {
	neg := f < 0
	u := uabs(f)
	whole := u / Scale
	frac := u % Scale
	var sb strings.Builder
	if neg {
		sb.WriteByte('-')
	}
	sb.WriteString(strconv.FormatUint(whole, 10))
	if frac != 0 {
		s := strconv.FormatUint(frac, 10)
		s = strings.Repeat("0", scaleDigits-len(s)) + s
		sb.WriteByte('.')
		sb.WriteString(strings.TrimRight(s, "0"))
	}
	return sb.String()
}

// Parse parses a decimal string with at most 8 fractional digits.
func Parse(s string) (Fixed, error) {
	if s == "" {
		return 0, errors.New("empty decimal")
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	whole, frac, hasFrac := strings.Cut(s, ".")
	if whole == "" && (!hasFrac || frac == "") {
		return 0, errors.New("invalid decimal")
	}
	if len(frac) > scaleDigits {
		return 0, errors.New("more than 8 fractional digits")
	}
	var w uint64
	if whole != "" {
		var err error
		if w, err = strconv.ParseUint(whole, 10, 64); err != nil {
			return 0, err
		}
	}
	var fr uint64
	if frac != "" {
		var err error
		if fr, err = strconv.ParseUint(frac+strings.Repeat("0", scaleDigits-len(frac)), 10, 64); err != nil {
			return 0, err
		}
	}
	hi, lo := bits.Mul64(w, Scale)
	sum, carry := bits.Add64(lo, fr, 0)
	if hi != 0 || carry != 0 {
		return 0, ErrOverflow
	}
	return signed(sum, neg)
}

// MustParse panics on invalid input. For tests and static configuration.
func MustParse(s string) Fixed {
	f, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return f
}

// MarshalText encodes as a decimal string so JSON never loses precision.
func (f Fixed) MarshalText() ([]byte, error) { return []byte(f.String()), nil }

// UnmarshalText decodes a decimal string.
func (f *Fixed) UnmarshalText(b []byte) error {
	v, err := Parse(string(b))
	if err != nil {
		return err
	}
	*f = v
	return nil
}
