package diskfilter

import (
	"math/rand"
	"sort"

	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskCandidates wraps store list and provide utilities to select source or
// target disk to schedule.
type DiskCandidates struct {
	Disks []*metapb.Disk
}

// NewCandidates creates DiskCandidates with disk list.
func NewCandidates(disks []*metapb.Disk) *DiskCandidates {
	return &DiskCandidates{Disks: disks}
}

// FilterTarget keeps disks that can pass all target filters.
func (c *DiskCandidates) FilterTarget(filters ...Filter) *DiskCandidates {
	c.Disks = SelectTargetDisks(c.Disks, filters)
	return c
}

// Sort sorts disk list by given comparer in ascending order.
func (c *DiskCandidates) Sort(less DiskComparer) *DiskCandidates {
	sort.Slice(c.Disks, func(i, j int) bool { return less(c.Disks[i], c.Disks[j]) < 0 })
	return c
}

// Reverse reverses the candidate disk list.
func (c *DiskCandidates) Reverse() *DiskCandidates {
	for i := len(c.Disks)/2 - 1; i >= 0; i-- {
		opp := len(c.Disks) - 1 - i
		c.Disks[i], c.Disks[opp] = c.Disks[opp], c.Disks[i]
	}
	return c
}

// Shuffle reorders all candidates randomly.
func (c *DiskCandidates) Shuffle() *DiskCandidates {
	rand.Shuffle(len(c.Disks), func(i, j int) { c.Disks[i], c.Disks[j] = c.Disks[j], c.Disks[i] })
	return c
}

// Top keeps all disks that have the same priority with the first disk.
// The disk list should be sorted before calling Top.
func (c *DiskCandidates) Top(less DiskComparer) *DiskCandidates {
	var i int
	for i < len(c.Disks) && less(c.Disks[0], c.Disks[i]) == 0 {
		i++
	}
	c.Disks = c.Disks[:i]
	return c
}

// PickFirst returns the first disk in candidate list.
func (c *DiskCandidates) PickFirst() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}
	return c.Disks[0]
}

func (c *DiskCandidates) PickLast() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}
	return c.Disks[len(c.Disks)-1]
}

// RandomPick returns a random disk from the list.
func (c *DiskCandidates) RandomPick() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}
	return c.Disks[rand.Intn(len(c.Disks))]
}
