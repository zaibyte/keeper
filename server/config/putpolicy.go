package config

// PutPolicy is the policy of putting request, it defines the destination extent version of
// a certain size object.
//
// [Min, Max): Version, Grain is 4KB.
// e.g.
// [0, 4): 1 means object >= 0B && < 4KB will be put into version 1 extent.
// [0, 0): 2 means if object can't fit in any range or there is not enough extent in this range for putting,
// using extent version 2 for putting.
type PutPolicy struct {
	Min     uint16 `toml:"min"`
	Max     uint16 `toml:"max"`
	Version uint16 `toml:"version"`
}

// defaultPutPolicy is the default put policy when there is no user-defined put policy.
var defaultPutPolicy = PutPolicy{
	Min:     0,
	Max:     0,
	Version: 0,
}
