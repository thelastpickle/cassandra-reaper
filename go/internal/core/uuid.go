package core

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Java field / member           | Go field / member    | Notes
// UUID.mostSigBits (long)       | UUID[0:8] big-endian | Compare uses int64(msb) then int64(lsb), as Java's signed compareTo.
// UUID.leastSigBits (long)      | UUID[8:16] big-endian|
// UUID.fromString(String)       | ParseUUID            | JDK 11 rules: 5 dash-separated groups, 1-8/1-4/1-4/1-4/1-12 hex digits,
//                               |                      | either case, short groups zero-padded. DEVIATION: Java also masks
//                               |                      | over-long groups silently and accepts a leading +/- sign; Go rejects both.
// UUID.toString()               | String()             | Lower-case canonical 8-4-4-4-12.
// UUID.compareTo(UUID)          | Compare              | Returns -1/0/1.
// null UUID                     | UUID{} / IsZero()    | Zero value stands for null.
// Uuids.timeBased() (driver)    | NewTimeUUID          | Version-1, strictly increasing within the process.
// Uuids.unixTimestamp (driver)  | UnixTimestamp        | Java throws on a non-v1 UUID; Go reads the timestamp fields whatever the version.

// UUID is a 128-bit identifier.
type UUID [16]byte

var groupMax = [5]int{8, 4, 4, 4, 12}

// ParseUUID parses s following Java's UUID.fromString, minus its sloppy corners.
func ParseUUID(s string) (UUID, error) {
	bad := func() (UUID, error) { return UUID{}, fmt.Errorf("invalid UUID string: %s", s) }
	if len(s) > 36 {
		return bad()
	}
	parts := strings.Split(s, "-")
	if len(parts) != 5 {
		return bad()
	}
	var v [5]uint64
	for i, p := range parts {
		if len(p) < 1 || len(p) > groupMax[i] {
			return bad()
		}
		for _, c := range p {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return bad()
			}
		}
		n, err := strconv.ParseUint(p, 16, 64)
		if err != nil {
			return bad()
		}
		v[i] = n
	}
	msb := v[0]<<32 | v[1]<<16 | v[2]
	lsb := v[3]<<48 | v[4]
	var u UUID
	binary.BigEndian.PutUint64(u[0:8], msb)
	binary.BigEndian.PutUint64(u[8:16], lsb)
	return u, nil
}

// MustParseUUID is like ParseUUID but panics on error.
func MustParseUUID(s string) UUID {
	u, err := ParseUUID(s)
	if err != nil {
		panic(err)
	}
	return u
}

// String returns the lower-case canonical form.
func (u UUID) String() string {
	var b [36]byte
	hex.Encode(b[0:8], u[0:4])
	b[8] = '-'
	hex.Encode(b[9:13], u[4:6])
	b[13] = '-'
	hex.Encode(b[14:18], u[6:8])
	b[18] = '-'
	hex.Encode(b[19:23], u[8:10])
	b[23] = '-'
	hex.Encode(b[24:36], u[10:16])
	return string(b[:])
}

// IsZero reports whether u is the zero UUID (Java null).
func (u UUID) IsZero() bool { return u == UUID{} }

// Compare orders UUIDs like Java's UUID.compareTo (signed longs, msb first).
func (u UUID) Compare(o UUID) int {
	a, b := int64(binary.BigEndian.Uint64(u[0:8])), int64(binary.BigEndian.Uint64(o[0:8])) //nolint:gosec // G115: Java compares the halves as signed longs
	if a == b {
		a, b = int64(binary.BigEndian.Uint64(u[8:16])), int64(binary.BigEndian.Uint64(o[8:16])) //nolint:gosec // G115: Java compares the halves as signed longs
	}
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// gregorianOffset is the number of 100ns ticks from 1582-10-15 to the Unix epoch.
const gregorianOffset = 0x01B21DD213814000

var (
	tuMu       sync.Mutex
	tuLast     uint64
	tuClockSeq uint16
	tuNode     [6]byte
	tuInit     bool
)

// NewTimeUUID returns a version-1 UUID, strictly increasing within the process.
func NewTimeUUID() UUID {
	tuMu.Lock()
	defer tuMu.Unlock()
	if !tuInit {
		var r [8]byte
		if _, err := rand.Read(r[:]); err != nil {
			panic(err)
		}
		tuClockSeq = binary.BigEndian.Uint16(r[0:2]) & 0x3FFF
		copy(tuNode[:], r[2:8])
		tuNode[0] |= 0x01 // multicast bit: not a real MAC
		tuInit = true
	}
	ts := uint64(time.Now().UnixNano()/100) + gregorianOffset
	if ts <= tuLast {
		ts = tuLast + 1
	}
	tuLast = ts

	var u UUID
	binary.BigEndian.PutUint32(u[0:4], uint32(ts))     //nolint:gosec // G115: time_low is the low 32 bits of ts
	binary.BigEndian.PutUint16(u[4:6], uint16(ts>>32)) //nolint:gosec // G115: time_mid is bits 32-47 of ts
	binary.BigEndian.PutUint16(u[6:8], uint16(ts>>48)&0x0FFF|0x1000)
	binary.BigEndian.PutUint16(u[8:10], tuClockSeq|0x8000)
	copy(u[10:], tuNode[:])
	return u
}

// UnixTimestamp returns the milliseconds since the Unix epoch held by a version-1 UUID.
func (u UUID) UnixTimestamp() int64 {
	low := uint64(binary.BigEndian.Uint32(u[0:4]))
	mid := uint64(binary.BigEndian.Uint16(u[4:6]))
	hi := uint64(binary.BigEndian.Uint16(u[6:8]) & 0x0FFF)
	ts := hi<<48 | mid<<32 | low
	return int64(ts/10000) - gregorianOffset/10000 //nolint:gosec // G115: ts has 60 bits
}
