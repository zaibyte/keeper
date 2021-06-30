package filter

import (
	"fmt"
	"testing"

	"g.tesamc.com/IT/keeper/pkg/config"
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/stretchr/testify/assert"
)

func TestIsolationFilter_Target(t *testing.T) {

	insIDs := make([]string, 3)
	for i := range insIDs {
		insIDs[i] = uid.GenRandInstanceID()
	}

	disks := []*metapb.Disk{

		&metapb.Disk{
			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
			InstanceId: insIDs[0],
		},
		&metapb.Disk{
			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxy",
			InstanceId: insIDs[0],
		},
		&metapb.Disk{
			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxz",
			InstanceId: insIDs[1],
		},
	}

	cases := []struct {
		lvl string
		di  *metapb.Disk
		exp bool
	}{
		{settings.IsolationInstance, &metapb.Disk{

			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxz",
			InstanceId: insIDs[2],
		},
			true},
		{settings.IsolationInstance, &metapb.Disk{

			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxy",
			InstanceId: insIDs[2],
		},
			true},
		{settings.IsolationDisk, &metapb.Disk{

			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxi",
			InstanceId: insIDs[1],
		},
			true},
		{settings.IsolationInstance, &metapb.Disk{
			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
			InstanceId: insIDs[1],
		},
			false},
		{settings.IsolationNone, &metapb.Disk{

			Id:         "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
			InstanceId: insIDs[0],
		},
			true},
	}

	los := make([]DiskLocation, len(disks))

	for i := 0; i < len(los); i++ {
		los[i] = DiskLocation{
			DiskID:     disks[i].GetId(),
			InstanceID: disks[i].GetInstanceId(),
		}
	}

	for i, c := range cases {
		f := NewIsolationFilter(config.MakeIsolationLevels(c.lvl), los)
		assert.Equal(t, c.exp, f.Target(c.di), fmt.Sprintf("failed to pass case: %d", i))
	}
}
