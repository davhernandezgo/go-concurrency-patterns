package consistenthash

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
)

type vnode struct {
	hash    uint64
	nodeIdx int
}

type nodeState[N comparable] struct {
	id     N
	key    string
	weight int
	load   atomic.Int64
}

// Lease represents an active bounded-load assignment on a physical node.
// Callers MUST invoke Release() once work against the leased node finishes.
type Lease[N comparable] struct {
	node      N
	state     *nodeState[N]
	totalLoad *atomic.Int64
	once      sync.Once
}

// Node returns the physical node assigned to this lease.
func (l *Lease[N]) Node() N {
	return l.node
}

// Release decrements the active load on both the leased node and the ring.
// Safe to call multiple times; subsequent calls are no-ops.
func (l *Lease[N]) Release() {
	if l == nil || l.state == nil {
		return
	}
	l.once.Do(func() {
		l.state.load.Add(-1)
		l.totalLoad.Add(-1)
	})
}

// Ring is a thread-safe consistent hashing ring with virtual nodes, weighted capacity,
// replication-aware LocateN, and Mirrokni-Thorup-Zadimoghaddam bounded-load admission.
type Ring[N comparable] struct {
	cfg config[N]

	mu          sync.RWMutex
	ring        []vnode
	nodes       []*nodeState[N]
	indexByID   map[N]int
	totalWeight int

	totalLoad         atomic.Int64
	lookups           atomic.Uint64
	boundedSpillovers atomic.Uint64
	overloadedRejects atomic.Uint64
}

// New creates an empty consistent hash Ring configured with opts.
func New[N comparable](opts ...Option[N]) (*Ring[N], error) {
	cfg := defaultConfig[N]()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.nodeKeyFunc == nil {
		cfg.nodeKeyFunc = defaultNodeKey[N]
	}

	return &Ring[N]{
		cfg:       cfg,
		indexByID: make(map[N]int),
	}, nil
}

// Add registers a physical node with unit weight (1) onto the ring.
func (r *Ring[N]) Add(node N) error {
	return r.AddWeighted(node, 1)
}

// AddWeighted registers a physical node with weight*replicas virtual nodes on the ring.
func (r *Ring[N]) AddWeighted(node N, weight int) error {
	if weight <= 0 {
		return fmt.Errorf("%w: node weight must be > 0 (got %d)", ErrInvalidConfig, weight)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.indexByID[node]; exists {
		return fmt.Errorf("%w: %v", ErrNodeExists, node)
	}

	key := r.cfg.nodeKeyFunc(node)
	ns := &nodeState[N]{
		id:     node,
		key:    key,
		weight: weight,
	}

	nodeIdx := len(r.nodes)
	r.nodes = append(r.nodes, ns)
	r.indexByID[node] = nodeIdx
	r.totalWeight += weight

	vnodeCount := r.cfg.replicas * weight
	for i := 0; i < vnodeCount; i++ {
		vkey := key + "#" + strconv.Itoa(i)
		r.ring = append(r.ring, vnode{
			hash:    r.cfg.hashFunc(vkey),
			nodeIdx: nodeIdx,
		})
	}
	r.sortRingLocked()
	return nil
}

// Remove deletes a physical node and all of its virtual nodes from the ring.
// Existing in-flight Leases targeting the removed node can still call Release() safely.
func (r *Ring[N]) Remove(node N) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	idx, exists := r.indexByID[node]
	if !exists {
		return fmt.Errorf("%w: %v", ErrNodeNotFound, node)
	}

	removed := r.nodes[idx]
	r.totalWeight -= removed.weight
	delete(r.indexByID, node)

	lastIdx := len(r.nodes) - 1
	if idx != lastIdx {
		moved := r.nodes[lastIdx]
		r.nodes[idx] = moved
		r.indexByID[moved.id] = idx
	}
	r.nodes[lastIdx] = nil
	r.nodes = r.nodes[:lastIdx]

	// Rebuild ring in-place to drop virtual nodes belonging to idx and remap lastIdx -> idx.
	n := 0
	for _, vn := range r.ring {
		if vn.nodeIdx == idx {
			continue
		}
		if vn.nodeIdx == lastIdx {
			vn.nodeIdx = idx
		}
		r.ring[n] = vn
		n++
	}
	r.ring = r.ring[:n]
	return nil
}

func (r *Ring[N]) sortRingLocked() {
	slices.SortFunc(r.ring, func(a, b vnode) int {
		if a.hash < b.hash {
			return -1
		}
		if a.hash > b.hash {
			return 1
		}
		if a.nodeIdx < b.nodeIdx {
			return -1
		}
		if a.nodeIdx > b.nodeIdx {
			return 1
		}
		return 0
	})
}

// searchRingLocked returns the clockwise starting index in r.ring for h.
func (r *Ring[N]) searchRingLocked(h uint64) int {
	lo, hi := 0, len(r.ring)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if r.ring[mid].hash < h {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == len(r.ring) {
		return 0
	}
	return lo
}

// Locate returns the primary physical node responsible for key with zero heap allocations.
func (r *Ring[N]) Locate(key string) (N, error) {
	var zero N
	r.mu.RLock()
	if len(r.ring) == 0 {
		r.mu.RUnlock()
		return zero, ErrEmptyRing
	}
	h := r.cfg.hashFunc(key)
	idx := r.searchRingLocked(h)
	node := r.nodes[r.ring[idx].nodeIdx].id
	r.mu.RUnlock()

	r.lookups.Add(1)
	return node, nil
}

// LocateN returns up to n distinct physical nodes in clockwise ring order for key.
// Useful for N-way replication and quorum reads across independent failure domains.
func (r *Ring[N]) LocateN(key string, n int) ([]N, error) {
	if n <= 0 {
		return nil, fmt.Errorf("%w: n must be > 0 (got %d)", ErrInvalidConfig, n)
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	numNodes := len(r.nodes)
	if numNodes == 0 || len(r.ring) == 0 {
		return nil, ErrEmptyRing
	}

	target := n
	if target > numNodes {
		target = numNodes
	}

	result := make([]N, 0, target)
	h := r.cfg.hashFunc(key)
	start := r.searchRingLocked(h)

	var stackVisited uint64
	var heapVisited []bool
	if numNodes > 64 {
		heapVisited = make([]bool, numNodes)
	}

	ringLen := len(r.ring)
	for offset := 0; offset < ringLen && len(result) < target; offset++ {
		vn := r.ring[(start+offset)%ringLen]
		if numNodes <= 64 {
			bit := uint64(1) << uint(vn.nodeIdx)
			if stackVisited&bit != 0 {
				continue
			}
			stackVisited |= bit
		} else {
			if heapVisited[vn.nodeIdx] {
				continue
			}
			heapVisited[vn.nodeIdx] = true
		}
		result = append(result, r.nodes[vn.nodeIdx].id)
	}

	r.lookups.Add(1)
	return result, nil
}

// Acquire selects a node for key respecting bounded-load constraints and returns an active Lease.
// If the primary node exceeds ceil((totalLoad + 1) * loadFactor * weight / totalWeight), Acquire
// walks clockwise to the next eligible node, preventing hot-key overload cascades.
func (r *Ring[N]) Acquire(key string) (*Lease[N], error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	numNodes := len(r.nodes)
	ringLen := len(r.ring)
	if numNodes == 0 || ringLen == 0 {
		return nil, ErrEmptyRing
	}

	h := r.cfg.hashFunc(key)
	start := r.searchRingLocked(h)
	r.lookups.Add(1)

	if r.cfg.loadFactor == 0 {
		ns := r.nodes[r.ring[start].nodeIdx]
		ns.load.Add(1)
		r.totalLoad.Add(1)
		return &Lease[N]{
			node:      ns.id,
			state:     ns,
			totalLoad: &r.totalLoad,
		}, nil
	}

	const maxAttempts = 3
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var stackVisited uint64
		var heapVisited []bool
		if numNodes > 64 {
			heapVisited = make([]bool, numNodes)
		}

		seenNodes := 0
		primarySkipped := false

		for offset := 0; offset < ringLen && seenNodes < numNodes; offset++ {
			vn := r.ring[(start+offset)%ringLen]
			nodeIdx := vn.nodeIdx

			if numNodes <= 64 {
				bit := uint64(1) << uint(nodeIdx)
				if stackVisited&bit != 0 {
					continue
				}
				stackVisited |= bit
			} else {
				if heapVisited[nodeIdx] {
					continue
				}
				heapVisited[nodeIdx] = true
			}
			seenNodes++

			ns := r.nodes[nodeIdx]
			if r.tryClaimNode(ns) {
				if primarySkipped {
					r.boundedSpillovers.Add(1)
				}
				return &Lease[N]{
					node:      ns.id,
					state:     ns,
					totalLoad: &r.totalLoad,
				}, nil
			}
			primarySkipped = true
		}
	}

	r.overloadedRejects.Add(1)
	return nil, ErrAllNodesOverloaded
}

func (r *Ring[N]) tryClaimNode(ns *nodeState[N]) bool {
	for {
		total := r.totalLoad.Load()
		capLimit := r.nodeCapLocked(total, ns.weight)
		cur := ns.load.Load()
		if cur >= capLimit {
			return false
		}
		if ns.load.CompareAndSwap(cur, cur+1) {
			r.totalLoad.Add(1)
			return true
		}
	}
}

func (r *Ring[N]) nodeCapLocked(totalLoad int64, weight int) int64 {
	// Mirrokni-Thorup-Zadimoghaddam bounded-load ceiling:
	// ceil((totalLoad + 1) * loadFactor * (weight / totalWeight))
	raw := float64(totalLoad+1) * r.cfg.loadFactor * (float64(weight) / float64(r.totalWeight))
	capLimit := int64(math.Ceil(raw))
	if capLimit < 1 {
		return 1
	}
	return capLimit
}

// NodeLoad returns the current active lease count for node.
func (r *Ring[N]) NodeLoad(node N) (int64, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	idx, ok := r.indexByID[node]
	if !ok {
		return 0, fmt.Errorf("%w: %v", ErrNodeNotFound, node)
	}
	return r.nodes[idx].load.Load(), nil
}

// Stats returns a point-in-time snapshot of ring topology, active loads, and spillover metrics.
func (r *Ring[N]) Stats() Stats[N] {
	r.mu.RLock()
	defer r.mu.RUnlock()

	loads := make(map[N]int64, len(r.nodes))
	for _, ns := range r.nodes {
		loads[ns.id] = ns.load.Load()
	}

	return Stats[N]{
		Nodes:             len(r.nodes),
		VirtualNodes:      len(r.ring),
		TotalWeight:       r.totalWeight,
		TotalLoad:         r.totalLoad.Load(),
		Lookups:           r.lookups.Load(),
		BoundedSpillovers: r.boundedSpillovers.Load(),
		OverloadedRejects: r.overloadedRejects.Load(),
		NodeLoads:         loads,
	}
}
