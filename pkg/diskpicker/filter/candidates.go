package filter

import (
	"math/rand"
	"sort"

	"github.com/zaibyte/zproto/pkg/metapb"
)

// Candidates wraps store list and provide utilities to select target disk to picker.
type Candidates struct {
	Disks []*metapb.Disk
}

// NewCandidates creates Candidates with disk list.
func NewCandidates(disks []*metapb.Disk) *Candidates {
	return &Candidates{Disks: disks}
}

// FilterTarget keeps disks that can pass all target filters.
func (c *Candidates) FilterTarget(selected []*metapb.Disk, filters ...Filter) *Candidates {
	c.Disks = SelectTargetDisks(c.Disks, selected, filters)
	return c
}

// Sort sorts disk list by given comparer in ascending order.
func (c *Candidates) Sort(less DiskComparer) *Candidates {
	sort.Slice(c.Disks, func(i, j int) bool { return less(c.Disks[i], c.Disks[j]) < 0 })
	return c
}

// Reverse reverses the candidate disk list.
func (c *Candidates) Reverse() *Candidates {
	for i := len(c.Disks)/2 - 1; i >= 0; i-- {
		opp := len(c.Disks) - 1 - i
		c.Disks[i], c.Disks[opp] = c.Disks[opp], c.Disks[i]
	}
	return c
}

// Shuffle reorders all candidates randomly.
func (c *Candidates) Shuffle() *Candidates {
	rand.Shuffle(len(c.Disks), func(i, j int) { c.Disks[i], c.Disks[j] = c.Disks[j], c.Disks[i] })
	return c
}

// Top keeps all disks that have the same priority with the first disk.
// The disk list should be sorted before calling Top.
func (c *Candidates) Top(less DiskComparer) *Candidates {
	var i int
	for i < len(c.Disks) && less(c.Disks[0], c.Disks[i]) == 0 {
		i++
	}
	c.Disks = c.Disks[:i]
	return c
}

// PickFirst returns the first disk in candidate list.
func (c *Candidates) PickFirst() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}
	return c.Disks[0]
}

// PickLast returns last disk in candidate list.
func (c *Candidates) PickLast() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}
	return c.Disks[len(c.Disks)-1]
}

func (c *Candidates) PickMaxScore() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}

	var max float64 = 0
	idx := 0
	for i, d := range c.Disks {
		if SpaceScore(d) > max {
			max = SpaceScore(d)
			idx = i
		}
	}
	return c.Disks[idx]
}

// RandomPick returns a random disk from the list.
func (c *Candidates) RandomPick() *metapb.Disk {
	if len(c.Disks) == 0 {
		return nil
	}
	return c.Disks[rand.Intn(len(c.Disks))]
}
