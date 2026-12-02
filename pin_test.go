/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package ristretto

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPolicyPinnedItemsAreNotVictims(t *testing.T) {
	p := newDefaultPolicy[int](100, 20)
	p.CollectMetrics(newMetrics())

	require.Equal(t, addAccepted, addItemForTest(p, 1, 1, 5, true))
	require.Equal(t, addAccepted, addItemForTest(p, 2, 2, 10, false))

	victims, result := p.add(3, 3, 10, false)
	require.Equal(t, addAccepted, result)
	require.Len(t, victims, 1)
	require.Equal(t, uint64(2), victims[0].Key)
	require.True(t, p.Has(1))
	require.True(t, p.Has(3))
	require.False(t, p.Has(2))
}

func TestPolicyPinnedCapacityIsNotAdmissionRejection(t *testing.T) {
	m := newMetrics()
	p := newDefaultPolicy[int](100, 20)
	p.CollectMetrics(m)

	require.Equal(t, addAccepted, addItemForTest(p, 1, 1, 10, true))
	require.Equal(t, addAccepted, addItemForTest(p, 2, 2, 5, false))

	victims, result := p.add(3, 3, 11, false)
	require.Equal(t, addNoSpace, result)
	require.Empty(t, victims)
	require.True(t, p.Has(1))
	require.True(t, p.Has(2))
	require.False(t, p.Has(3))
	require.Equal(t, uint64(0), m.SetsRejected())
}

func TestPolicyPinnedConflictIsExact(t *testing.T) {
	p := newDefaultPolicy[int](100, 20)

	require.Equal(t, addAccepted, addItemForTest(p, 1, 1, 10, true))
	p.SetPinned(1, 2, false)
	require.True(t, p.evict.isPinned(1, 1))
	p.SetPinned(1, 2, true)
	require.True(t, p.evict.isPinned(1, 1))
}

func addItemForTest[V any](p *defaultPolicy[V], key, conflict uint64, cost int64, pinned bool) addResult {
	_, result := p.add(key, conflict, cost, pinned)
	return result
}

func TestCachePinBeforeSet(t *testing.T) {
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            20,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(1))
	require.True(t, c.Set(1, 1, 5))
	c.Wait()

	_, ok := c.Get(1)
	require.True(t, ok)

	require.True(t, c.Set(2, 2, 10))
	require.True(t, c.Set(3, 3, 10))
	c.Wait()

	_, ok = c.Get(1)
	require.True(t, ok)
	_, ok = c.Get(2)
	require.False(t, ok)
	_, ok = c.Get(3)
	require.True(t, ok)
}

func TestCachePinAfterSet(t *testing.T) {
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            20,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Set(1, 1, 5))
	c.Wait()
	require.True(t, c.Pin(1))
	c.Wait()

	require.True(t, c.Set(2, 2, 10))
	require.True(t, c.Set(3, 3, 10))
	c.Wait()

	_, ok := c.Get(1)
	require.True(t, ok)
	_, ok = c.Get(2)
	require.False(t, ok)
	_, ok = c.Get(3)
	require.True(t, ok)
}

func TestCacheUnpinAllowsEviction(t *testing.T) {
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            10,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(1))
	require.True(t, c.Set(1, 1, 5))
	c.Wait()
	require.True(t, c.Unpin(1))
	c.Wait()

	require.True(t, c.Set(2, 2, 6))
	c.Wait()

	_, ok := c.Get(1)
	require.False(t, ok)
	_, ok = c.Get(2)
	require.True(t, ok)
}

func TestCacheDelClearsPin(t *testing.T) {
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            10,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(1))
	require.True(t, c.Set(1, 1, 5))
	c.Wait()
	c.Del(1)
	c.Wait()

	require.True(t, c.Set(1, 11, 5))
	require.True(t, c.Set(2, 2, 6))
	c.Wait()

	_, ok := c.Get(1)
	require.False(t, ok)
	_, ok = c.Get(2)
	require.True(t, ok)
}

func TestCachePinCapacityFailure(t *testing.T) {
	var rejected atomic.Uint64
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            10,
		BufferItems:        64,
		IgnoreInternalCost: true,
		Metrics:            true,
		OnReject: func(*Item[int]) {
			rejected.Add(1)
		},
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(1))
	require.True(t, c.Set(1, 1, 6))
	c.Wait()
	require.True(t, c.Pin(2))
	require.True(t, c.Set(2, 2, 6))
	c.Wait()

	_, ok := c.Get(1)
	require.True(t, ok)
	_, ok = c.Get(2)
	require.False(t, ok)
	require.Equal(t, uint64(0), rejected.Load())
	require.Equal(t, uint64(0), c.Metrics.SetsRejected())
}

func TestCachePinDoesNotFollowHashCollision(t *testing.T) {
	const sharedHash = uint64(42)
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            10,
		BufferItems:        64,
		IgnoreInternalCost: true,
		KeyToHash: func(key int) (uint64, uint64) {
			switch key {
			case 1:
				return sharedHash, 1
			case 2:
				return sharedHash, 2
			default:
				return uint64(key), uint64(key)
			}
		},
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(2))
	require.True(t, c.Set(1, 1, 5))
	c.Wait()
	require.True(t, c.Set(3, 3, 6))
	c.Wait()

	_, ok := c.Get(1)
	require.False(t, ok)
	_, ok = c.Get(2)
	require.False(t, ok)
}

func TestCacheClearClearsPin(t *testing.T) {
	c, err := NewCache(&Config[int, int]{
		NumCounters:        100,
		MaxCost:            10,
		BufferItems:        64,
		IgnoreInternalCost: true,
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(1))
	require.True(t, c.Set(1, 1, 5))
	c.Wait()
	c.Clear()

	require.True(t, c.Set(1, 11, 5))
	require.True(t, c.Set(2, 2, 6))
	c.Wait()

	_, ok := c.Get(1)
	require.False(t, ok)
	_, ok = c.Get(2)
	require.True(t, ok)
}

func TestCacheTTLExpiryClearsPin(t *testing.T) {
	c, err := NewCache(&Config[int, int]{
		NumCounters:            100,
		MaxCost:                10,
		BufferItems:            64,
		IgnoreInternalCost:     true,
		TtlTickerDurationInSec: 1,
	})
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Pin(1))
	require.True(t, c.SetWithTTL(1, 1, 5, 100*time.Millisecond))
	c.Wait()

	deadline := time.Now().Add(3 * time.Second)
	for c.cachePolicy.Has(1) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	require.False(t, c.cachePolicy.Has(1))

	require.True(t, c.Set(1, 11, 5))
	require.True(t, c.Set(2, 2, 6))
	c.Wait()

	_, ok := c.Get(1)
	require.False(t, ok)
	_, ok = c.Get(2)
	require.True(t, ok)
}
