package filter

import (
	"testing"

	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/stretchr/testify/assert"
)

func TestExtVersionFilter_Target(t *testing.T) {

	f := &ExtVersionFilter{
		Exp:   uint32(settings.ExtV1),
		ZBufs: nil,
	}

	f.ZBufs = make([]*metapb.ZBuf, 1)
	f.ZBufs[0] = new(metapb.ZBuf)
	f.ZBufs[0].Id = 1

	cases := []struct {
		version []uint32
		ok      bool
	}{
		{
			[]uint32{uint32(settings.ExtV1 - 1)},
			false,
		},
		{
			[]uint32{uint32(settings.ExtV1)},
			true,
		},
		{
			[]uint32{uint32(settings.ExtV1 + 1), uint32(settings.ExtV1)},
			true,
		},
	}

	disk := &metapb.Disk{InstanceId: 1}

	for _, c := range cases {
		f.ZBufs[0].SupportedVersions = c.version

		assert.Equal(t, c.ok, f.Target(disk))
	}
}
