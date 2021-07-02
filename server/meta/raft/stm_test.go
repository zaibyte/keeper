package raft

import (
	"encoding/binary"
	"testing"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"github.com/stretchr/testify/assert"
)

func TestISTM_Keeper(t *testing.T) {

	s := newISTM(1, 1)

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, 1)

	sm := &stmpb.Statement{
		Scope:  ScopeMember,
		Method: MethodKeeperAdd,
		Key:    key,
		Value:  []byte("addr"),
	}

	_, err := s.addKeeper(sm)
	if err != nil {
		t.Fatal(err)
	}

	v, err := s.getKeeper(nil)
	if err != nil {
		t.Fatal(err)
	}

	kps := v.(map[uint64]string)

	assert.Equal(t, 1, len(kps))
	assert.Equal(t, "addr", kps[1])

	_, err = s.removeKeeper(&stmpb.Statement{
		Scope:  ScopeMember,
		Method: MethodKeeperRemove,
		Key:    key,
	})
	if err != nil {
		t.Fatal(err)
	}

	v, err = s.getKeeper(nil)
	if err != nil {
		t.Fatal(err)
	}

	kps = v.(map[uint64]string)

	assert.Equal(t, 0, len(kps))
	assert.Equal(t, "", kps[1])
}
