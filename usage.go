package batchsum

import (
	"math"
	"math/big"
	"strconv"
)

// usageVal is an exact integer for usage values and totals. Values that fit an
// int64 stay on the fast path (no allocation); anything larger uses math/big so
// sums never lose precision.
type usageVal struct {
	v   int64
	big *big.Int
}

func (u *usageVal) value() int64 {
	if u.big != nil && u.big.IsInt64() {
		return u.big.Int64()
	}
	return u.v
}

func (u *usageVal) addInt64(x int64) {
	if u.big != nil {
		u.big.Add(u.big, big.NewInt(x))
		return
	}
	if (x > 0 && u.v > math.MaxInt64-x) || (x < 0 && u.v < math.MinInt64-x) {
		u.big = new(big.Int).SetInt64(u.v)
		u.big.Add(u.big, big.NewInt(x))
		return
	}
	u.v += x
}

func (u *usageVal) subInt64(x int64) { u.addInt64(-x) }

func (u *usageVal) add(o *usageVal) {
	if o.big == nil {
		u.addInt64(o.v)
		return
	}
	if u.big == nil {
		u.big = new(big.Int).SetInt64(u.v)
	}
	u.big.Add(u.big, o.big)
}

func (u *usageVal) bigValue() *big.Int {
	if u.big != nil {
		return new(big.Int).Set(u.big)
	}
	return big.NewInt(u.v)
}

func (u *usageVal) addBig(b *big.Int) {
	if u.big == nil {
		u.big = new(big.Int).SetInt64(u.v)
	}
	u.big.Add(u.big, b)
}

func (u *usageVal) String() string {
	if u.big != nil {
		return u.big.String()
	}
	return strconv.FormatInt(u.v, 10)
}

// parseUsageInteger parses an integer token into u exactly. When replace is
// true the value replaces u, otherwise it is added. It reports whether tok was
// an integer (the caller has narrowed it to a JSON number already).
func parseUsageInteger(tok []byte, u *usageVal, replace bool) bool {
	if len(tok) == 0 || tok[0] == '+' {
		return false
	}
	neg := tok[0] == '-'
	start := 0
	if neg {
		start = 1
	}
	if start >= len(tok) || tok[start] < '0' || tok[start] > '9' {
		return false
	}
	var v int64
	for i := start; i < len(tok); i++ {
		c := tok[i]
		if c < '0' || c > '9' {
			return false // fractional or exponent: not an integer
		}
		if v > (math.MaxInt64-int64(c-'0'))/10 {
			b, ok := new(big.Int).SetString(string(tok), 10)
			if !ok {
				return false
			}
			if replace {
				u.v = 0
				u.big = b
			} else {
				u.addBig(b)
			}
			return true
		}
		v = v*10 + int64(c-'0')
	}
	if neg {
		v = -v
	}
	if replace {
		u.v = v
		u.big = nil
	} else {
		u.addInt64(v)
	}
	return true
}
