/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package ristretto

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/dgraph-io/ristretto/v2/z"
)

const (
	// lfuSample is the number of items to sample when looking at eviction
	// candidates. 5 seems to be the most optimal number [citation needed].
	lfuSample = 5
)

func newPolicy[V any](numCounters, maxCost int64) *defaultPolicy[V] {
	return newDefaultPolicy[V](numCounters, maxCost)
}

type defaultPolicy[V any] struct {
	sync.Mutex
	admit    *tinyLFU
	evict    *sampledLFU
	itemsCh  chan []uint64
	stop     chan struct{}
	done     chan struct{}
	isClosed bool
	metrics  *Metrics
}

func newDefaultPolicy[V any](numCounters, maxCost int64) *defaultPolicy[V] {
	p := &defaultPolicy[V]{
		admit:   newTinyLFU(numCounters),
		evict:   newSampledLFU(maxCost),
		itemsCh: make(chan []uint64, 3),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go p.processItems()
	return p
}

func (p *defaultPolicy[V]) CollectMetrics(metrics *Metrics) {
	p.metrics = metrics
	p.evict.metrics = metrics
}

type policyPair struct {
	key  uint64
	cost int64
}

type addResult uint8

const (
	addRejected addResult = iota
	addAccepted
	addTooLarge
	addNoSpace
)

func (p *defaultPolicy[V]) processItems() {
	for {
		select {
		case items := <-p.itemsCh:
			p.Lock()
			p.admit.Push(items)
			p.Unlock()
		case <-p.stop:
			p.done <- struct{}{}
			return
		}
	}
}

func (p *defaultPolicy[V]) Push(keys []uint64) bool {
	if p.isClosed {
		return false
	}

	if len(keys) == 0 {
		return true
	}

	select {
	case p.itemsCh <- keys:
		p.metrics.add(keepGets, keys[0], uint64(len(keys)))
		return true
	default:
		p.metrics.add(dropGets, keys[0], uint64(len(keys)))
		return false
	}
}

// Add decides whether the item with the given key and cost should be accepted by
// the policy. It returns the list of victims that have been evicted and a boolean
// indicating whether the incoming item should be accepted.
func (p *defaultPolicy[V]) Add(key uint64, cost int64) ([]*Item[V], bool) {
	victims, result := p.add(key, 0, cost, false)
	return victims, result == addAccepted
}

// add decides whether an item should be accepted. The conflict is used to
// ensure that pinning is scoped to the exact key represented by the hash pair.
func (p *defaultPolicy[V]) add(key, conflict uint64, cost int64, pinned bool) ([]*Item[V], addResult) {
	p.Lock()
	defer p.Unlock()

	// Cannot add an item bigger than entire cache.
	if cost > p.evict.getMaxCost() {
		if pinned {
			return nil, addNoSpace
		}
		return nil, addTooLarge
	}

	// No need to go any further if the item is already in the cache.
	if p.evict.conflictMismatch(key, conflict) {
		return nil, addRejected
	}
	if has := p.evict.updateIfHas(key, cost); has {
		p.evict.setPinned(key, conflict, pinned)
		// An update does not count as an addition, so return false.
		return nil, addRejected
	}

	// Pinned items are not eviction candidates, so their cost is a hard floor
	// on the room available to any incoming item.
	if p.evict.getMaxCost()-(p.evict.pinnedCost+cost) < 0 {
		return nil, addNoSpace
	}

	// If the execution reaches this point, the key doesn't exist in the cache.
	// Calculate the remaining room in the cache (usually bytes).
	room := p.evict.roomLeft(cost)
	if room >= 0 {
		// There's enough room in the cache to store the new item without
		// overflowing. Do that now and stop here.
		p.evict.addWithConflict(key, conflict, cost, pinned)
		p.metrics.add(costAdd, key, uint64(cost))
		return nil, addAccepted
	}

	// incHits is the hit count for the incoming item.
	incHits := p.admit.Estimate(key)
	// sample is the eviction candidate pool to be filled via random sampling.
	// TODO: perhaps we should use a min heap here. Right now our time
	// complexity is N for finding the min. Min heap should bring it down to
	// O(lg N).
	sample := make([]*policyPair, 0, lfuSample)
	// As items are evicted they will be appended to victims.
	victims := make([]*Item[V], 0)

	// Delete victims until there's enough space or a minKey is found that has
	// more hits than incoming item.
	for ; room < 0; room = p.evict.roomLeft(cost) {
		// Fill up empty slots in sample.
		sample = p.evict.fillSample(sample)
		if len(sample) == 0 {
			// Pinned items occupy all remaining space. Do not report this as
			// an admission rejection.
			return victims, addNoSpace
		}

		// Find minimally used item in sample.
		minKey, minHits, minId, minCost := uint64(0), int64(math.MaxInt64), 0, int64(0)
		for i, pair := range sample {
			// Look up hit count for sample key.
			if hits := p.admit.Estimate(pair.key); hits < minHits {
				minKey, minHits, minId, minCost = pair.key, hits, i, pair.cost
			}
		}

		// If the incoming item isn't worth keeping in the policy, reject.
		if incHits < minHits {
			p.metrics.add(rejectSets, key, 1)
			return victims, addRejected
		}

		// Delete the victim from metadata.
		p.evict.del(minKey)

		// Delete the victim from sample.
		sample[minId] = sample[len(sample)-1]
		sample = sample[:len(sample)-1]
		// Store victim in evicted victims slice.
		victims = append(victims, &Item[V]{
			Key:      minKey,
			Conflict: 0,
			Cost:     minCost,
		})
	}

	p.evict.addWithConflict(key, conflict, cost, pinned)
	p.metrics.add(costAdd, key, uint64(cost))
	return victims, addAccepted
}

func (p *defaultPolicy[V]) Has(key uint64) bool {
	p.Lock()
	_, exists := p.evict.keyCosts[key]
	p.Unlock()
	return exists
}

func (p *defaultPolicy[V]) Del(key uint64) {
	p.Lock()
	p.evict.del(key)
	p.Unlock()
}

// DelWithConflict deletes the item only if it matches the given conflict.
func (p *defaultPolicy[V]) DelWithConflict(key, conflict uint64) {
	p.Lock()
	p.evict.delWithConflict(key, conflict)
	p.Unlock()
}

func (p *defaultPolicy[V]) Cap() int64 {
	p.Lock()
	capacity := p.evict.getMaxCost() - p.evict.used
	p.Unlock()
	return capacity
}

func (p *defaultPolicy[V]) Update(key uint64, cost int64) {
	p.Lock()
	p.evict.updateIfHas(key, cost)
	p.Unlock()
}

// UpdateWithConflict updates an item and synchronizes its pin state.
func (p *defaultPolicy[V]) UpdateWithConflict(key, conflict uint64, cost int64, pinned bool) {
	p.Lock()
	if !p.evict.conflictMismatch(key, conflict) {
		p.evict.updateIfHas(key, cost)
		p.evict.setPinned(key, conflict, pinned)
	}
	p.Unlock()
}

// SetPinned synchronizes the pin state of an existing item.
func (p *defaultPolicy[V]) SetPinned(key, conflict uint64, pinned bool) {
	p.Lock()
	p.evict.setPinned(key, conflict, pinned)
	p.Unlock()
}

func (p *defaultPolicy[V]) Cost(key uint64) int64 {
	p.Lock()
	if cost, found := p.evict.keyCosts[key]; found {
		p.Unlock()
		return cost
	}
	p.Unlock()
	return -1
}

func (p *defaultPolicy[V]) Clear() {
	p.Lock()
	p.admit.clear()
	p.evict.clear()
	p.Unlock()
}

func (p *defaultPolicy[V]) Close() {
	if p.isClosed {
		return
	}

	// Block until the p.processItems goroutine returns.
	p.stop <- struct{}{}
	<-p.done
	close(p.stop)
	close(p.done)
	close(p.itemsCh)
	p.isClosed = true
}

func (p *defaultPolicy[V]) MaxCost() int64 {
	if p == nil || p.evict == nil {
		return 0
	}
	return p.evict.getMaxCost()
}

func (p *defaultPolicy[V]) UpdateMaxCost(maxCost int64) {
	if p == nil || p.evict == nil {
		return
	}
	p.evict.updateMaxCost(maxCost)
}

// sampledLFU is an eviction helper storing key-cost pairs.
type sampledLFU struct {
	// NOTE: align maxCost to 64-bit boundary for use with atomic.
	// As per https://golang.org/pkg/sync/atomic/: "On ARM, x86-32,
	// and 32-bit MIPS, it is the caller’s responsibility to arrange
	// for 64-bit alignment of 64-bit words accessed atomically.
	// The first word in a variable or in an allocated struct, array,
	// or slice can be relied upon to be 64-bit aligned."
	maxCost  int64
	used     int64
	metrics  *Metrics
	keyCosts map[uint64]int64
	// keyConflicts tracks the conflict hash of each resident item so that a
	// different key with the same 64-bit hash cannot inherit its pin or cost.
	keyConflicts map[uint64]uint64
	// pinned maps a key hash to the conflict of the resident pinned item.
	pinned     map[uint64]uint64
	pinnedCost int64
}

func newSampledLFU(maxCost int64) *sampledLFU {
	return &sampledLFU{
		keyCosts:     make(map[uint64]int64),
		keyConflicts: make(map[uint64]uint64),
		pinned:       make(map[uint64]uint64),
		maxCost:      maxCost,
	}
}

func (p *sampledLFU) getMaxCost() int64 {
	return atomic.LoadInt64(&p.maxCost)
}

func (p *sampledLFU) updateMaxCost(maxCost int64) {
	atomic.StoreInt64(&p.maxCost, maxCost)
}

func (p *sampledLFU) roomLeft(cost int64) int64 {
	return p.getMaxCost() - (p.used + cost)
}

func (p *sampledLFU) fillSample(in []*policyPair) []*policyPair {
	if len(in) >= lfuSample {
		return in
	}
	for key, cost := range p.keyCosts {
		if _, ok := p.pinned[key]; ok {
			continue
		}
		in = append(in, &policyPair{key, cost})
		if len(in) >= lfuSample {
			return in
		}
	}
	return in
}

func (p *sampledLFU) del(key uint64) {
	p.delWithConflict(key, 0)
}

func (p *sampledLFU) delWithConflict(key, conflict uint64) {
	cost, ok := p.keyCosts[key]
	if !ok {
		return
	}
	if existing := p.keyConflicts[key]; conflict != 0 && existing != 0 && conflict != existing {
		return
	}
	if pinnedConflict, ok := p.pinned[key]; ok && (conflict == 0 || pinnedConflict == 0 || pinnedConflict == conflict) {
		p.pinnedCost -= cost
		delete(p.pinned, key)
	}
	p.used -= cost
	delete(p.keyCosts, key)
	delete(p.keyConflicts, key)
	p.metrics.add(costEvict, key, uint64(cost))
	p.metrics.add(keyEvict, key, 1)
}

func (p *sampledLFU) add(key uint64, cost int64) {
	p.addWithConflict(key, 0, cost, false)
}

func (p *sampledLFU) addWithConflict(key, conflict uint64, cost int64, pinned bool) {
	p.keyCosts[key] = cost
	p.keyConflicts[key] = conflict
	p.used += cost
	if pinned {
		p.pinned[key] = conflict
		p.pinnedCost += cost
	}
}

func (p *sampledLFU) updateIfHas(key uint64, cost int64) bool {
	if prev, found := p.keyCosts[key]; found {
		// Update the cost of an existing key, but don't worry about evicting.
		// Evictions will be handled the next time a new item is added.
		p.metrics.add(keyUpdate, key, 1)
		if prev > cost {
			diff := prev - cost
			p.metrics.add(costAdd, key, ^(uint64(diff) - 1))
		} else if cost > prev {
			diff := cost - prev
			p.metrics.add(costAdd, key, uint64(diff))
		}
		p.used += cost - prev
		if _, ok := p.pinned[key]; ok {
			p.pinnedCost += cost - prev
		}
		p.keyCosts[key] = cost
		return true
	}
	return false
}

func (p *sampledLFU) conflictMismatch(key, conflict uint64) bool {
	if conflict == 0 {
		return false
	}
	existing, ok := p.keyConflicts[key]
	return ok && existing != 0 && existing != conflict
}

func (p *sampledLFU) isPinned(key, conflict uint64) bool {
	pinnedConflict, ok := p.pinned[key]
	return ok && (conflict == 0 || pinnedConflict == 0 || pinnedConflict == conflict)
}

func (p *sampledLFU) setPinned(key, conflict uint64, pinned bool) {
	cost, ok := p.keyCosts[key]
	if !ok || p.conflictMismatch(key, conflict) {
		return
	}

	existing, isPinned := p.pinned[key]
	if pinned {
		if isPinned && (conflict == 0 || existing == 0 || existing == conflict) {
			return
		}
		if isPinned {
			p.pinnedCost -= cost
		}
		p.pinned[key] = p.keyConflicts[key]
		p.pinnedCost += cost
		return
	}

	if isPinned && (conflict == 0 || existing == 0 || existing == conflict) {
		p.pinnedCost -= cost
		delete(p.pinned, key)
	}
}

func (p *sampledLFU) clear() {
	p.used = 0
	p.keyCosts = make(map[uint64]int64)
	p.keyConflicts = make(map[uint64]uint64)
	p.pinned = make(map[uint64]uint64)
	p.pinnedCost = 0
}

// tinyLFU is an admission helper that keeps track of access frequency using
// tiny (4-bit) counters in the form of a count-min sketch.
// tinyLFU is NOT thread safe.
type tinyLFU struct {
	freq    *cmSketch
	door    *z.Bloom
	incrs   int64
	resetAt int64
}

func newTinyLFU(numCounters int64) *tinyLFU {
	return &tinyLFU{
		freq:    newCmSketch(numCounters),
		door:    z.NewBloomFilter(float64(numCounters), 0.01),
		resetAt: numCounters,
	}
}

func (p *tinyLFU) Push(keys []uint64) {
	for _, key := range keys {
		p.Increment(key)
	}
}

func (p *tinyLFU) Estimate(key uint64) int64 {
	hits := p.freq.Estimate(key)
	if p.door.Has(key) {
		hits++
	}
	return hits
}

func (p *tinyLFU) Increment(key uint64) {
	// Flip doorkeeper bit if not already done.
	if added := p.door.AddIfNotHas(key); !added {
		// Increment count-min counter if doorkeeper bit is already set.
		p.freq.Increment(key)
	}
	p.incrs++
	if p.incrs >= p.resetAt {
		p.reset()
	}
}

func (p *tinyLFU) reset() {
	// Zero out incrs.
	p.incrs = 0
	// clears doorkeeper bits
	p.door.Clear()
	// halves count-min counters
	p.freq.Reset()
}

func (p *tinyLFU) clear() {
	p.incrs = 0
	p.door.Clear()
	p.freq.Clear()
}
