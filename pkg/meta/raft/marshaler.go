package raft

import (
	"encoding/binary"

	"g.tesamc.com/IT/zaipkg/xstrconv"

	"g.tesamc.com/IT/zproto/pkg/stmpb"
)

type marshaler interface {
	Marshal() ([]byte, error)
}

func makeStatement(method uint32, key, value marshaler, version uint64) (*stmpb.Statement, error) {

	var k, v []byte
	var err error

	if key != nil {
		k, err = key.Marshal()
		if err != nil {
			return nil, err
		}
	}

	if value != nil {
		v, err = value.Marshal()
		if err != nil {
			return nil, err
		}
	}

	return &stmpb.Statement{
		Method:  method,
		Key:     k,
		Value:   v,
		Version: version,
	}, nil
}

func makeCmd(method uint32, key, value marshaler, version uint64) ([]byte, error) {

	sm, err := makeStatement(method, key, value, version)
	if err != nil {
		return nil, err
	}

	return sm.Marshal()
}

type uintm struct {
	v uint64
}

func (u *uintm) Marshal() ([]byte, error) {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, u.v)
	return b, nil
}

func (u *uintm) Unmarshal(b []byte) error {
	u.v = binary.LittleEndian.Uint64(b)
	return nil
}

type stringm struct {
	v string
}

func (u *stringm) Marshal() ([]byte, error) {

	return xstrconv.ToBytes(u.v), nil
}

func (u *stringm) Unmarshal(b []byte) error {
	u.v = xstrconv.ToString(b)
	return nil
}
