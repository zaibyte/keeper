package filter

import (
	"testing"

	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

func TestExtVersionFilter_Target(t *testing.T) {

	f := &ExtVersionFilter{
		Exp:   uint32(settings.ExtV1),
		ZBufs: nil,
	}

	f.ZBufs = make([]*metapb.ZBuf, 1)
	f.ZBufs[0] = new(metapb.ZBuf)
	f.ZBufs[0].Id = uuid.NewString()

	cases := []struct {
		version []uint32
		exp     bool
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

	disk := &metapb.Disk{InstanceId: f.ZBufs[0].Id}

	for _, c := range cases {
		f.ZBufs[0].SupportedVersions = c.version

		assert.Equal(t, c.exp, f.Target(disk))
	}
}
