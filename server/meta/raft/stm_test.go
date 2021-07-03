package raft

import (
	"strconv"
	"testing"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/stretchr/testify/assert"
)

func TestISTM_Keeper(t *testing.T) {

	s := newISTM(1, 1)

	var nodeID uint64 = 1
	addr := "addr"

	sm, _ := makeStatement(MethodKeeperAdd, &uintm{nodeID}, &stringm{addr}, 0)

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
	assert.Equal(t, addr, kps[nodeID])

	sm, _ = makeStatement(MethodKeeperRemove, &uintm{nodeID}, nil, 0)

	_, err = s.removeKeeper(sm)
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

func TestISTM_ZBufPutGet(t *testing.T) {

	s := newISTM(1, 1)

	for i := 0; i < 4; i++ {
		sm, _ := makeStatement(MethodZBufPut, nil, &metapb.ZBuf{
			Id:    strconv.Itoa(i),
			State: metapb.ZBufState(uint32(i)),
		}, 0)

		_, err := s.putZBuf(sm)
		if err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < 4; i++ {
		sm, _ := makeStatement(MethodZBufsGet, &uintm{uint64(i)}, nil, 0)

		v, err := s.getZBufs(sm)
		if err != nil {
			t.Fatal(err)
		}

		zBufs := v.([]*metapb.ZBuf)

		assert.Equal(t, 1, len(zBufs))
		assert.Equal(t, strconv.Itoa(i), zBufs[0].Id)
		assert.Equal(t, uint32(metapb.ZBufState(i)), uint32(zBufs[0].GetState()))
	}

	for i := 0; i < 4; i++ {
		sm, _ := makeStatement(MethodZBufGet, &stringm{strconv.Itoa(i)}, nil, 0)

		v, err := s.getZBuf(sm)
		if err != nil {
			t.Fatal(err)
		}

		zBuf := v.(*metapb.ZBuf)

		assert.Equal(t, strconv.Itoa(i), zBuf.Id)
		assert.Equal(t, uint32(metapb.ZBufState(i)), uint32(zBuf.GetState()))
	}
}

func TestISTM_ZBufParamsPutGet(t *testing.T) {
	s := newISTM(1, 1)

	sm, _ := makeStatement(MethodZBufParamsPut, nil, &stmpb.ZBufParams{
		Replicas:   2,
		ExtsParams: nil,
	}, 0)

	_, err := s.putZBufParams(sm)
	if err != nil {
		t.Fatal(err)
	}

	v, err := s.getZBufParams(nil)
	if err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, uint32(2), v.(*stmpb.ZBufParams).GetReplicas())
}
