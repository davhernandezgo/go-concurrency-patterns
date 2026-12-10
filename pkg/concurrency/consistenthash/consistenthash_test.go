package consistenthash_test

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/consistenthash"
)

func TestConsistentHash_ConfigValidation(t *testing.T) {
	if _, err := consistenthash.New[string](consistenthash.WithReplicas[string](0)); !errors.Is(err, consistenthash.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for replicas=0, got %v", err)
	}
	if _, err := consistenthash.New[string](consistenthash.WithLoadFactor[string](0.8)); !errors.Is(err, consistenthash.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for loadFactor=0.8, got %v", err)
	}
	if _, err := consistenthash.New[string](consistenthash.WithHashFunc[string](nil)); !errors.Is(err, consistenthash.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil hashFunc, got %v", err)
	}

	ring, err := consistenthash.New[string]()
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := ring.AddWeighted("node-a", 0); !errors.Is(err, consistenthash.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for weight=0, got %v", err)
	}
	if _, err := ring.Locate("k"); !errors.Is(err, consistenthash.ErrEmptyRing) {
		t.Fatalf("expected ErrEmptyRing on Locate, got %v", err)
	}
	if _, err := ring.LocateN("k", 2); !errors.Is(err, consistenthash.ErrEmptyRing) {
		t.Fatalf("expected ErrEmptyRing on LocateN, got %v", err)
	}
	if _, err := ring.Acquire("k"); !errors.Is(err, consistenthash.ErrEmptyRing) {
		t.Fatalf("expected ErrEmptyRing on Acquire, got %v", err)
	}
	if _, err := ring.LocateN("k", 0); !errors.Is(err, consistenthash.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig on LocateN(0), got %v", err)
	}
}

func TestConsistentHash_AddRemoveErrors(t *testing.T) {
	ring, err := consistenthash.New[string](consistenthash.WithReplicas[string](32))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if err := ring.Add("node-1"); err != nil {
		t.Fatalf("Add failed: %v", err)
	}
	if err := ring.Add("node-1"); !errors.Is(err, consistenthash.ErrNodeExists) {
		t.Fatalf("expected ErrNodeExists, got %v", err)
	}
	if err := ring.Remove("missing"); !errors.Is(err, consistenthash.ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound, got %v", err)
	}
	if _, err := ring.NodeLoad("missing"); !errors.Is(err, consistenthash.ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound on NodeLoad, got %v", err)
	}

	if err := ring.Remove("node-1"); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
	if _, err := ring.Locate("any"); !errors.Is(err, consistenthash.ErrEmptyRing) {
		t.Fatalf("expected ErrEmptyRing after removing sole node, got %v", err)
	}
}

func TestConsistentHash_MinimalKeyChurn(t *testing.T) {
	ring, err := consistenthash.New[string](consistenthash.WithReplicas[string](150))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	initialNodes := []string{"shard-a", "shard-b", "shard-c", "shard-d"}
	for _, n := range initialNodes {
		if err := ring.Add(n); err != nil {
			t.Fatalf("Add(%s) failed: %v", n, err)
		}
	}

	const numKeys = 10_000
	before := make([]string, numKeys)
	counts := make(map[string]int, len(initialNodes))
	for i := 0; i < numKeys; i++ {
		node, err := ring.Locate(fmt.Sprintf("tenant:key:%d", i))
		if err != nil {
			t.Fatalf("Locate failed: %v", err)
		}
		before[i] = node
		counts[node]++
	}

	// Verify reasonable distribution uniformity across 4 nodes (~2500 each).
	for n, c := range counts {
		if c < 1800 || c > 3200 {
			t.Fatalf("unbalanced distribution for %s: %d / %d", n, c, numKeys)
		}
	}

	// Add a 5th node: ideally ~1/5 = 20% of keys relocate.
	if err := ring.Add("shard-e"); err != nil {
		t.Fatalf("Add(shard-e) failed: %v", err)
	}

	moved := 0
	for i := 0; i < numKeys; i++ {
		after, err := ring.Locate(fmt.Sprintf("tenant:key:%d", i))
		if err != nil {
			t.Fatalf("Locate after Add failed: %v", err)
		}
		if after != before[i] {
			moved++
		}
	}

	churnRatio := float64(moved) / float64(numKeys)
	if churnRatio < 0.12 || churnRatio > 0.30 {
		t.Fatalf("unexpected key churn on adding 5th node: %.2f%% (%d/%d)", churnRatio*100, moved, numKeys)
	}
}

func TestConsistentHash_WeightedDistribution(t *testing.T) {
	ring, err := consistenthash.New[string](consistenthash.WithReplicas[string](128))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if err := ring.AddWeighted("small-node", 1); err != nil {
		t.Fatalf("AddWeighted small failed: %v", err)
	}
	if err := ring.AddWeighted("large-node", 3); err != nil {
		t.Fatalf("AddWeighted large failed: %v", err)
	}

	counts := map[string]int{}
	const total = 8000
	for i := 0; i < total; i++ {
		n, err := ring.Locate(fmt.Sprintf("order-%d", i))
		if err != nil {
			t.Fatalf("Locate failed: %v", err)
		}
		counts[n]++
	}

	ratio := float64(counts["large-node"]) / float64(counts["small-node"])
	if ratio < 2.2 || ratio > 3.8 {
		t.Fatalf("expected ~3:1 weighted distribution, got %.2f (large=%d small=%d)",
			ratio, counts["large-node"], counts["small-node"])
	}
}

func TestConsistentHash_LocateN_DistinctPhysicalNodes(t *testing.T) {
	ring, err := consistenthash.New[string](consistenthash.WithReplicas[string](64))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	for _, n := range []string{"az-1", "az-2", "az-3", "az-4"} {
		_ = ring.Add(n)
	}

	nodes, err := ring.LocateN("partition-42", 3)
	if err != nil {
		t.Fatalf("LocateN failed: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(nodes))
	}
	seen := map[string]bool{}
	for _, n := range nodes {
		if seen[n] {
			t.Fatalf("LocateN returned duplicate physical node %s in %v", n, nodes)
		}
		seen[n] = true
	}

	// Requesting more replicas than physical nodes caps cleanly at len(nodes).
	all, err := ring.LocateN("partition-42", 10)
	if err != nil {
		t.Fatalf("LocateN(10) failed: %v", err)
	}
	if len(all) != 4 {
		t.Fatalf("expected 4 distinct nodes when n > node count, got %d", len(all))
	}
}

func TestConsistentHash_BoundedLoad_HotKeySpillover(t *testing.T) {
	const loadFactor = 1.25
	ring, err := consistenthash.New[string](
		consistenthash.WithReplicas[string](64),
		consistenthash.WithLoadFactor[string](loadFactor),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	for _, n := range []string{"node-1", "node-2", "node-3", "node-4"} {
		_ = ring.Add(n)
	}

	const hotRequests = 40
	leases := make([]*consistenthash.Lease[string], 0, hotRequests)
	perNode := map[string]int{}

	// All 40 requests target the exact same hot key concurrently held.
	for i := 0; i < hotRequests; i++ {
		lease, err := ring.Acquire("celebrity-profile:hot-key")
		if err != nil {
			t.Fatalf("Acquire #%d failed: %v", i, err)
		}
		leases = append(leases, lease)
		perNode[lease.Node()]++
	}

	if len(perNode) != 4 {
		t.Fatalf("expected hot-key spillover across all 4 nodes, got %v", perNode)
	}

	// Max theoretical bound at total=40, N=4, c=1.25 is ceil(40*1.25/4) = 13.
	maxAllowed := int(math.Ceil(float64(hotRequests)*loadFactor/4.0)) + 1
	for node, count := range perNode {
		if count > maxAllowed {
			t.Fatalf("node %s exceeded bounded load: got %d > %d", node, count, maxAllowed)
		}
	}

	st := ring.Stats()
	if st.TotalLoad != hotRequests {
		t.Fatalf("expected TotalLoad=%d, got %d", hotRequests, st.TotalLoad)
	}
	if st.BoundedSpillovers == 0 {
		t.Fatalf("expected BoundedSpillovers > 0 under hot-key saturation")
	}

	// Idempotent Release() twice must still cleanly zero out load.
	for _, l := range leases {
		l.Release()
		l.Release()
	}

	after := ring.Stats()
	if after.TotalLoad != 0 {
		t.Fatalf("expected TotalLoad=0 after releasing all leases, got %d", after.TotalLoad)
	}
	for node, load := range after.NodeLoads {
		if load != 0 {
			t.Fatalf("expected NodeLoad[%s]=0, got %d", node, load)
		}
	}
}

func TestConsistentHash_RemoveWithActiveLeaseAndManyNodes(t *testing.T) {
	ring, err := consistenthash.New[int](
		consistenthash.WithReplicas[int](8),
		consistenthash.WithLoadFactor[int](1.25),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	// Exercise > 64 nodes path (heapVisited slice).
	for i := 0; i < 80; i++ {
		if err := ring.Add(i); err != nil {
			t.Fatalf("Add(%d) failed: %v", i, err)
		}
	}

	located, err := ring.LocateN("big-cluster-key", 10)
	if err != nil || len(located) != 10 {
		t.Fatalf("LocateN on 80-node ring failed: len=%d err=%v", len(located), err)
	}

	lease, err := ring.Acquire("active-key")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	leasedNode := lease.Node()

	// Remove the leased node while the lease is still in flight.
	if err := ring.Remove(leasedNode); err != nil {
		t.Fatalf("Remove(%d) failed: %v", leasedNode, err)
	}

	lease.Release()
	if st := ring.Stats(); st.TotalLoad != 0 {
		t.Fatalf("expected TotalLoad=0 after releasing lease for removed node, got %d", st.TotalLoad)
	}
}

func TestConsistentHash_ConcurrentRaceSafety(t *testing.T) {
	ring, err := consistenthash.New[string](
		consistenthash.WithReplicas[string](64),
		consistenthash.WithLoadFactor[string](1.25),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	for i := 0; i < 6; i++ {
		_ = ring.Add(fmt.Sprintf("node-%d", i))
	}

	var wg sync.WaitGroup
	// Concurrent readers / bounded-load acquirers
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				key := fmt.Sprintf("k-%d-%d", id, i%17)
				if _, err := ring.Locate(key); err != nil && !errors.Is(err, consistenthash.ErrEmptyRing) {
					t.Errorf("unexpected Locate error: %v", err)
				}
				if _, err := ring.LocateN(key, 3); err != nil && !errors.Is(err, consistenthash.ErrEmptyRing) {
					t.Errorf("unexpected LocateN error: %v", err)
				}
				lease, err := ring.Acquire(key)
				if err == nil {
					lease.Release()
				}
			}
		}(g)
	}

	// Concurrent topology mutators
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dynNode := fmt.Sprintf("dyn-%d", id)
			for i := 0; i < 40; i++ {
				_ = ring.Add(dynNode)
				_ = ring.Remove(dynNode)
			}
		}(g)
	}

	wg.Wait()
	if st := ring.Stats(); st.TotalLoad != 0 {
		t.Fatalf("expected TotalLoad=0 after concurrent workload, got %d", st.TotalLoad)
	}
}
