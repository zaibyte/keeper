package core

import "g.tesamc.com/IT/zproto/pkg/metapb"

// UpdateExtentState updates extent state, return swap ok or not.
// groupSealed in return values indicates should the group which extent belongs to being set sealed.
func UpdateExtentState(extent *metapb.Extent, newState metapb.ExtentState) (ok, groupSealed bool, oldState metapb.ExtentState) {

	if newState != metapb.ExtentState_Extent_ReadWrite {
		groupSealed = true
	}

	oldState = extent.GetState()

	if oldState == newState {
		return true, groupSealed, oldState
	}

	switch oldState {
	case metapb.ExtentState_Extent_Broken:
		return false, groupSealed, oldState
	case metapb.ExtentState_Extent_Ghost:
		return false, groupSealed, oldState
	default:

	}

	extent.State = newState

	return true, groupSealed, oldState
}
