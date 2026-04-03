package filter

import (
	"testing"

	"github.com/zaibyte/zaipkg/uid"

	"github.com/zaibyte/zaipkg/config/settings"
	"github.com/zaibyte/zproto/pkg/metapb"

	"github.com/stretchr/testify/assert"
)

func TestExtVersionFilter_Target(t *testing.T) {

	f := &ExtVersionFilter{
		Exp: settings.ExtV1,
	}

	buf := make([]byte, 4096)

	insIDs := uid.GenSeqInstanceID(256)

	off := 0
	for i := range insIDs {

		if i < 100 {
			n := AddExtVerExce(insIDs[i], []uint32{uint32(settings.ExtV1)}, buf, off)
			off += n
		} else if i >= 100 && i < 200 {
			n := AddExtVerExce(insIDs[i], []uint32{uint32(settings.ExtV1) + 1, uint32(settings.ExtV1)}, buf, off)
			off += n
		} else {
			n := AddExtVerExce(insIDs[i], []uint32{uint32(settings.ExtV1) - 1}, buf, off)
			off += n
		}
	}

	f.Exception = buf[:off]

	for i := range insIDs {
		disk := &metapb.Disk{InstanceId: insIDs[i]}

		ok := f.Target(disk)

		if i < 100 {
			assert.True(t, ok)
		} else if i >= 100 && i < 200 {
			assert.True(t, ok)
		} else {
			assert.False(t, ok)
		}
	}
}
