package config

import (
	"testing"

	"github.com/zaibyte/zaipkg/xmath/xrand"

	"github.com/stretchr/testify/assert"
)

func TestMakeGroupAttr(t *testing.T) {
	for i := 0; i < 1024; i++ {
		ver := uint32(xrand.Int63())
		dt := uint32(xrand.Int63())

		a := MakeGroupAttr(ver, dt)

		actV, actDT := ParseGroupAttr(a)

		assert.Equal(t, ver, actV)
		assert.Equal(t, dt, actDT)
	}
}

func TestGroupAttrToStr(t *testing.T) {
	for i := 0; i < 1024; i++ {
		ver := uint32(xrand.Int63())
		dt := uint32(xrand.Int63n(4)) // the max disk type in metapb is 3.

		a := MakeGroupAttr(ver, dt)

		as := GroupAttrToStr(a)

		aa := ParseGroupAttrFromStr(as)

		assert.Equal(t, a, aa)
	}
}
