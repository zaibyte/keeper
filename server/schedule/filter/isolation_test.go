package filter

import (
	"fmt"
	"testing"

	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/stretchr/testify/assert"
)

func TestIsolationFilter_Target(t *testing.T) {

	disks := []*core.DiskInfo{
		&core.DiskInfo{
			InstanceID: 0,
			Disk: metapb.Disk{
				Id: 0,
			},
		},
		&core.DiskInfo{
			InstanceID: 0,
			Disk: metapb.Disk{
				Id: 1,
			},
		},
		&core.DiskInfo{
			InstanceID: 1,
			Disk: metapb.Disk{
				Id: 2,
			},
		},
	}

	cases := []struct {
		lvl string
		di  *core.DiskInfo
		exp bool
	}{
		{config.IsolationInstance, &core.DiskInfo{
			InstanceID: 2,
			Disk: metapb.Disk{
				Id: 3,
			},
		}, true},
		{config.IsolationInstance, &core.DiskInfo{
			InstanceID: 2,
			Disk: metapb.Disk{
				Id: 2, // Actually diskID won't be same in different instances, here is for testing only.
			},
		}, true},
		{config.IsolationDisk, &core.DiskInfo{
			InstanceID: 1,
			Disk: metapb.Disk{
				Id: 3,
			},
		}, true},
		{config.IsolationInstance, &core.DiskInfo{
			InstanceID: 1,
			Disk: metapb.Disk{
				Id: 1,
			},
		}, false},
		{config.IsolationNone, &core.DiskInfo{
			InstanceID: 0,
			Disk: metapb.Disk{
				Id: 1,
			},
		}, true},
	}

	for i, c := range cases {
		f := NewIsolationFilter(config.MakeIsolationLevels(c.lvl), disks)
		assert.Equal(t, f.Target(c.di), c.exp, fmt.Sprintf("failed to pass case: %d", i))
	}
}
