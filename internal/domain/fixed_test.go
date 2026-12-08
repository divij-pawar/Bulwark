package domain

import (
	"errors"
	"math"
	"math/rand/v2"
	"testing"
)

func TestParseString(t *testing.T) {
	cases := []struct {
		in   string
		want Fixed
		out  string
	}{
		{"0", 0, "0"},
		{"1", Scale, "1"},
		{"-1.5", -150_000_000, "-1.5"},
		{"0.00000001", 1, "0.00000001"},
		{".25", 25_000_000, "0.25"},
		{"+42.10", 4_210_000_000, "42.1"},
		{"92233720368.54775807", math.MaxInt64, "92233720368.54775807"},
	}
	for _, c := range cases {
		got, err := Parse(c.in)
		if err != nil {
			t.Fatalf("Parse(%q): %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("Parse(%q) = %d, want %d", c.in, got, c.want)
		}
		if got.String() != c.out {
			t.Errorf("String(%d) = %q, want %q", got, got.String(), c.out)
		}
	}
	for _, bad := range []string{"", "-", ".", "1.123456789", "abc", "1e5", "92233720368.54775808"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) succeeded, want error", bad)
		}
	}
}

func TestMulDiv(t *testing.T) {
	cases := []struct{ a, b, mul string }{
		{"2", "3", "6"},
		{"0.5", "0.5", "0.25"},
		{"-1.25", "4", "-5"},
		{"65000.12345678", "0.001", "65.00012345"}, // truncated toward zero
		{"-0.00000001", "0.5", "0"},
	}
	for _, c := range cases {
		got := Mul(MustParse(c.a), MustParse(c.b))
		if got != MustParse(c.mul) {
			t.Errorf("%s*%s = %s, want %s", c.a, c.b, got, c.mul)
		}
	}
	if got := Div(MustParse("1"), MustParse("3")); got != MustParse("0.33333333") {
		t.Errorf("1/3 = %s", got)
	}
	if got := Div(MustParse("-10"), MustParse("4")); got != MustParse("-2.5") {
		t.Errorf("-10/4 = %s", got)
	}
}

func TestMulOverflowSaturates(t *testing.T) {
	big := FromInt(10_000_000_000)
	if _, err := MulChecked(big, big); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected overflow, got %v", err)
	}
	if Mul(big, big) != math.MaxInt64 {
		t.Fatal("positive overflow should saturate to max")
	}
	if Mul(big, -big) >= 0 {
		t.Fatal("negative overflow should saturate negative")
	}
}

// Property: for values whose exact product fits, Mul matches big-float math
// to within one unit of truncation.
func TestMulMatchesFloatProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 100_000 {
		a := Fixed(r.Int64N(2_000_000*Scale) - 1_000_000*Scale)
		b := Fixed(r.Int64N(2_000*Scale) - 1_000*Scale)
		got := Mul(a, b)
		want := a.Float() * b.Float()
		if math.Abs(got.Float()-want) > 1e-7*math.Max(1, math.Abs(want)*1e-8) && math.Abs(got.Float()-want) > 2e-8 {
			t.Fatalf("%s*%s = %s, float says %v", a, b, got, want)
		}
	}
}

func TestTextRoundTrip(t *testing.T) {
	f := MustParse("-123.456")
	b, _ := f.MarshalText()
	var g Fixed
	if err := g.UnmarshalText(b); err != nil || g != f {
		t.Fatalf("round trip %s -> %s (%v)", f, g, err)
	}
}

func BenchmarkMul(b *testing.B) {
	x, y := MustParse("65000.5"), MustParse("0.125")
	var sink Fixed
	for b.Loop() {
		sink = Mul(x, y)
	}
	_ = sink
}
