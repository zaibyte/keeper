package client

import (
	"os"
	"testing"

	"github.com/zaibyte/zaipkg/xmath/xrand"
	"github.com/zaibyte/zaipkg/xtest"
)

func TestMain(m *testing.M) {

	if xtest.IsPropEnabled() { // Only run testing when properties testing is enabled.
		os.Exit(m.Run())
	}
}

type cc struct {
	load map[int]int
}

// Two rand choice maybe better choice for picking up writable group.
// zai.Client could record its own load by counting size written to groups through it.
//
// These testing is just for showing two rand choice may help a bit.
func TestTwoRandChoiceBalanced(t *testing.T) {

	if !xtest.IsPropEnabled() {
		t.Skip("skip prop testing")
	}

	testRandChoiceBalanced(t, 1024, true)
}

func TestOneRandChoiceBalanced(t *testing.T) {
	testRandChoiceBalanced(t, 1024, false)
}

// a smaller round could find imbalanced quicker, and the imbalance will be more significant.
func testRandChoiceBalanced(t *testing.T, round int, isRandTwo bool) {

	gscnt := 24
	gs := make([]int, gscnt)

	c := 24

	ccs := make([]*cc, c)
	for i := range ccs {
		ccs[i] = &cc{load: make(map[int]int)}
	}

	for i := 0; i < round; i++ {
		for j := 0; j < c; j++ {

			if isRandTwo {
				a, b := xrand.PickTwo(int64(gscnt))

				va, vb := ccs[j].load[int(a)], ccs[j].load[int(b)]
				if va < vb {
					ccs[j].load[int(a)] += 1
					gs[int(a)] += 1
				} else if vb > va {
					ccs[j].load[int(b)] += 1
					gs[int(b)] += 1
				} else {
					k := xrand.Int63n(2)
					if k == 0 {
						ccs[j].load[int(a)] += 1
						gs[int(a)] += 1
					} else {
						ccs[j].load[int(b)] += 1
						gs[int(b)] += 1
					}
				}
			} else { // Rand One.
				a := xrand.Int63n(int64(gscnt))
				ccs[j].load[int(a)] += 1
				gs[int(a)] += 1
			}
		}
	}

	name := "rand_two"
	if !isRandTwo {
		name = "rand_one"
	}

	max, min, total := 0, round*c, 0
	for i := range gs {
		if gs[i] > max {
			max = gs[i]
		}
		if gs[i] < min {
			min = gs[i]
		}
		total += gs[i]
	}

	t.Logf("%s, clients: %d back-end: %d round: %d max-min: %d avg: %d",
		name, c, gscnt, round, max-min, total/gscnt)
}
