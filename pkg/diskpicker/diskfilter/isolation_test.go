package diskfilter

import (
	"fmt"
	"testing"

	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/stretchr/testify/assert"
)

func TestIsolationFilter_Target(t *testing.T) {

	disks := []*metapb.Disk{

		&metapb.Disk{
			Id:         0,
			InstanceId: 0,
		},
		&metapb.Disk{
			Id:         1,
			InstanceId: 0,
		},
		&metapb.Disk{
			Id:         2,
			InstanceId: 1,
		},
	}

	cases := []struct {
		lvl string
		di  *metapb.Disk
		exp bool
	}{
		{config.IsolationInstance, &metapb.Disk{

			Id:         3,
			InstanceId: 2,
		},
			true},
		{config.IsolationInstance, &metapb.Disk{

			Id:         2,
			InstanceId: 2,
		},
			true},
		{config.IsolationDisk, &metapb.Disk{

			Id:         3,
			InstanceId: 1,
		},
			true},
		{config.IsolationInstance, &metapb.Disk{

			Id:         1,
			InstanceId: 1,
		},
			false},
		{config.IsolationNone, &metapb.Disk{

			Id:         1,
			InstanceId: 0,
		},
			true},
	}

	for i, c := range cases {
		f := NewIsolationFilter(config.MakeIsolationLevels(c.lvl), disks)
		assert.Equal(t, c.exp, f.Target(c.di), fmt.Sprintf("failed to pass case: %d", i))
	}
}
