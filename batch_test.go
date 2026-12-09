/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package ristretto

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newBatchTestCache[K Key, V any](numCounters int64) (*Cache[K, V], error) {
	return NewCache(&Config[K, V]{
		NumCounters:        numCounters,
		MaxCost:            10000,
		BufferItems:        64,
		IgnoreInternalCost: true,
		Metrics:            true,
	})
}

func TestCacheGetMultiReturnsAllPositions(t *testing.T) {
	c, err := newBatchTestCache[int, int](10000)
	require.NoError(t, err)
	defer c.Close()

	const total = 200
	for i := 0; i < total; i++ {
		require.True(t, c.Set(i, i*10, 1))
	}
	c.Wait()

	keys := make([]int, 0, total)
	wantValues := make([]int, 0, total)
	wantFound := make([]bool, 0, total)
	for i := 0; i < total; i++ {
		keys = append(keys, i)
		wantValues = append(wantValues, i*10)
		wantFound = append(wantFound, true)
	}

	values, found := c.GetMulti(keys)
	require.Len(t, values, len(keys))
	require.Len(t, found, len(keys))
	require.Equal(t, wantValues, values)
	require.Equal(t, wantFound, found)
	require.Equal(t, uint64(total), c.Metrics.Hits())
	require.Equal(t, uint64(0), c.Metrics.Misses())
}

func TestCacheGetMultiPartialAndDuplicateKeys(t *testing.T) {
	c, err := newBatchTestCache[int, int](1000)
	require.NoError(t, err)
	defer c.Close()

	for i := 0; i < 100; i++ {
		require.True(t, c.Set(i, i, 1))
	}
	c.Wait()

	keys := []int{0, 1, 100, 2, 100, 3, 4, 100}
	values, found := c.GetMulti(keys)
	require.Equal(t, []int{0, 1, 0, 2, 0, 3, 4, 0}, values)
	require.Equal(t, []bool{true, true, false, true, false, true, true, false}, found)

	_, misses := c.GetMultiMisses(keys)
	require.Equal(t, []int{100, 100, 100}, misses)

	// Every occurrence counts as one lookup, matching repeated Get calls.
	require.Equal(t, uint64(5*2), c.Metrics.Hits())
	require.Equal(t, uint64(3*2), c.Metrics.Misses())
}

func TestCacheGetMultiExpiredItemStaysInStore(t *testing.T) {
	c, err := newBatchTestCache[int, int](100)
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.SetWithTTL(1, 1, 1, 50*time.Millisecond))
	c.Wait()

	time.Sleep(80 * time.Millisecond)
	values, found := c.GetMulti([]int{1})
	require.Zero(t, values[0])
	require.False(t, found[0])

	// GetMulti uses the shared store's read path, so an expired entry is a
	// miss but is not deleted under the read lock.
	m := c.storedItems.(*shardedMap[int])
	keyHash, _ := c.keyToHash(1)
	shard := m.shards[keyHash%numShards]
	shard.RLock()
	_, present := shard.data[keyHash]
	shard.RUnlock()
	require.True(t, present)
}

func TestCacheGetMultiByteKeys(t *testing.T) {
	c, err := newBatchTestCache[[]byte, string](100)
	require.NoError(t, err)
	defer c.Close()

	require.True(t, c.Set([]byte("a"), "A", 1))
	require.True(t, c.Set([]byte("b"), "B", 1))
	c.Wait()

	keys := [][]byte{[]byte("a"), []byte("missing"), []byte("b")}
	values, found := c.GetMulti(keys)
	require.Equal(t, []string{"A", "", "B"}, values)
	require.Equal(t, []bool{true, false, true}, found)
}

func TestCacheGetMultiEmptyAndNil(t *testing.T) {
	var nilCache *Cache[string, string]
	values, found := nilCache.GetMulti([]string{"a", "b"})
	require.Equal(t, []string{"", ""}, values)
	require.Equal(t, []bool{false, false}, found)

	c, err := newBatchTestCache[string, string](100)
	require.NoError(t, err)
	defer c.Close()

	values, found = c.GetMulti(nil)
	require.Empty(t, values)
	require.Empty(t, found)
}

func TestCacheGetMultiUsesBatchLane(t *testing.T) {
	c, err := newBatchTestCache[int, int](1000)
	require.NoError(t, err)
	defer c.Close()

	keys := make([]int, 64)
	_, _ = c.GetMulti(keys)

	// A batch must feed admission directly instead of pushing into the
	// single-get ring buffer, whose samples health checks and backfill rely on.
	require.Equal(t, 0, len(c.cachePolicy.itemsCh))
	require.Eventually(t, func() bool {
		return c.Metrics.GetsKept() == uint64(len(keys))
	}, time.Second, time.Millisecond)
}

func TestCacheGetMultiDoesNotDropSingleSamples(t *testing.T) {
	c, err := newBatchTestCache[int, int](10000)
	require.NoError(t, err)
	defer c.Close()

	const batchSize = 200
	keys := make([]int, batchSize)
	for i := range keys {
		keys[i] = i
		require.True(t, c.Set(i, i, 1))
	}
	c.Wait()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = c.GetMulti(keys)
				}
			}
		}()
	}

	// While batch traffic is saturating the policy, the low-volume single-get
	// lane must still get its samples accepted.
	for i := 0; i < 2000; i++ {
		_, _ = c.Get(0)
		time.Sleep(10 * time.Microsecond)
	}
	close(stop)
	wg.Wait()

	// A handful of drops is possible from map/goroutine scheduling; the single
	// lane should not be starved.
	require.LessOrEqual(t, c.Metrics.GetsDropped(), uint64(20))
}

func BenchmarkCacheGetLoop200(b *testing.B) {
	keys := make([]int, 200)
	c, err := newBatchTestCache[int, int](100000)
	require.NoError(b, err)
	for i := range keys {
		keys[i] = i
		require.True(b, c.Set(i, i, 1))
	}
	c.Wait()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, key := range keys {
			_, _ = c.Get(key)
		}
	}
}

func BenchmarkCacheGetMulti200(b *testing.B) {
	keys := make([]int, 200)
	c, err := newBatchTestCache[int, int](100000)
	require.NoError(b, err)
	for i := range keys {
		keys[i] = i
		require.True(b, c.Set(i, i, 1))
	}
	c.Wait()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.GetMulti(keys)
	}
}

func BenchmarkCacheGetMultiSizes(b *testing.B) {
	for _, size := range []int{50, 100, 200} {
		b.Run(fmt.Sprintf("keys-%d", size), func(b *testing.B) {
			keys := make([]int, size)
			c, err := newBatchTestCache[int, int](100000)
			require.NoError(b, err)
			for i := range keys {
				keys[i] = i
				require.True(b, c.Set(i, i, 1))
			}
			c.Wait()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = c.GetMulti(keys)
			}
		})
	}
}

func BenchmarkCacheGetMulti200Parallel(b *testing.B) {
	keys := make([]int, 200)
	c, err := newBatchTestCache[int, int](100000)
	require.NoError(b, err)
	for i := range keys {
		keys[i] = i
		require.True(b, c.Set(i, i, 1))
	}
	c.Wait()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = c.GetMulti(keys)
		}
	})
}

func BenchmarkCacheBatchReadMixed(b *testing.B) {
	const (
		requests  = 2000
		keySpace  = 1000
		probeKeys = 5
	)

	rnd := rand.New(rand.NewSource(42))
	zipf := rand.NewZipf(rnd, 1.0001, 1, keySpace-1)
	sequence := make([]int, requests*200)
	for i := range sequence {
		sequence[i] = int(zipf.Uint64())
	}

	for _, size := range []int{50, 100, 200} {
		for _, batch := range []bool{false, true} {
			mode := "loop"
			if batch {
				mode = "batch"
			}
			b.Run(fmt.Sprintf("%s-keys-%d", mode, size), func(b *testing.B) {
				c, err := NewCache(&Config[int, int]{
					NumCounters:        10000,
					MaxCost:            100,
					BufferItems:        64,
					IgnoreInternalCost: true,
					Metrics:            true,
				})
				require.NoError(b, err)
				defer c.Close()

				keys := make([]int, size)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					offset := (i % requests) * size
					copy(keys, sequence[offset:offset+size])

					if batch {
						values, found := c.GetMulti(keys)
						for j, ok := range found {
							if !ok {
								c.Set(keys[j], values[j], 1)
							}
						}
					} else {
						for _, key := range keys {
							if _, ok := c.Get(key); !ok {
								c.Set(key, key, 1)
							}
						}
					}

					// Health-check traffic stays low volume in both modes.
					for p := 0; p < probeKeys; p++ {
						probe := sequence[(i*probeKeys+p)%len(sequence)]
						if _, ok := c.Get(probe); !ok {
							c.Set(probe, probe, 1)
						}
					}
				}
				b.ReportMetric(c.Metrics.Ratio(), "hit-ratio")
			})
		}
	}
}
