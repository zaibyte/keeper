package config

import (
	"testing"

	"g.tesamc.com/IT/zaipkg/xmath/xrand"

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
