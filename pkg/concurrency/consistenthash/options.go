package consistenthash

import (
	"errors"
	"fmt"
	"strconv"
)

var (
	// ErrInvalidConfig is returned when Ring configuration options are invalid.
	ErrInvalidConfig = errors.New("consistenthash: invalid configuration")

	// ErrEmptyRing is returned when locating or acquiring from a ring with no nodes.
	ErrEmptyRing = errors.New("consistenthash: ring has no nodes")

	// ErrNodeExists is returned when adding a node that is already present on the ring.
	ErrNodeExists = errors.New("consistenthash: node already exists")

	// ErrNodeNotFound is returned when removing or inspecting a node absent from the ring.
	ErrNodeNotFound = errors.New("consistenthash: node not found")

	// ErrAllNodesOverloaded is returned when concurrent saturation prevents bounded-load admission.
	ErrAllNodesOverloaded = errors.New("consistenthash: all nodes exceed bounded load cap")
)

// HashFunc maps an arbitrary string into a 64-bit ring position.
type HashFunc func(data string) uint64

// NodeKeyFunc converts a node identifier into a deterministic string key for virtual-node hashing.
type NodeKeyFunc[N comparable] func(node N) string

// Stats captures a point-in-time telemetry snapshot of the consistent hash ring.
type Stats[N comparable] struct {
	Nodes             int
	VirtualNodes      int
	TotalWeight       int
	TotalLoad         int64
	Lookups           uint64
	BoundedSpillovers uint64
	OverloadedRejects uint64
	NodeLoads         map[N]int64
}

// Option configures a Ring instance.
type Option[N comparable] func(*config[N])

type config[N comparable] struct {
	replicas    int
	loadFactor  float64
	hashFunc    HashFunc
	nodeKeyFunc NodeKeyFunc[N]
}

func defaultConfig[N comparable]() config[N] {
	return config[N]{
		replicas:   128,
		loadFactor: 1.25,
		hashFunc:   defaultHash64,
	}
}

func (c *config[N]) validate() error {
	if c.replicas <= 0 {
		return fmt.Errorf("%w: replicas must be > 0 (got %d)", ErrInvalidConfig, c.replicas)
	}
	if c.loadFactor != 0 && c.loadFactor < 1.0 {
		return fmt.Errorf("%w: loadFactor must be 0 (unbounded) or >= 1.0 (got %.2f)", ErrInvalidConfig, c.loadFactor)
	}
	if c.hashFunc == nil {
		return fmt.Errorf("%w: hashFunc must not be nil", ErrInvalidConfig)
	}
	return nil
}

// WithReplicas sets the base number of virtual nodes per weight unit on the hash ring.
func WithReplicas[N comparable](replicas int) Option[N] {
	return func(c *config[N]) {
		c.replicas = replicas
	}
}

// WithLoadFactor sets the bounded-load multiplier (e.g. 1.25 allows at most 25% above average load).
// Setting loadFactor to 0 disables bounded-load spillover.
func WithLoadFactor[N comparable](factor float64) Option[N] {
	return func(c *config[N]) {
		c.loadFactor = factor
	}
}

// WithHashFunc overrides the 64-bit hash function used for keys and virtual nodes.
func WithHashFunc[N comparable](fn HashFunc) Option[N] {
	return func(c *config[N]) {
		c.hashFunc = fn
	}
}

// WithNodeKeyFunc sets a custom serializer from node type N to a deterministic hash-ring key.
func WithNodeKeyFunc[N comparable](fn NodeKeyFunc[N]) Option[N] {
	return func(c *config[N]) {
		c.nodeKeyFunc = fn
	}
}

// defaultHash64 computes FNV-1a 64-bit followed by a SplitMix64 avalanche mixer with zero heap allocations.
func defaultHash64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	// SplitMix64 finalizer improves bit dispersion across consecutive virtual-node suffixes.
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func defaultNodeKey[N comparable](node N) string {
	switch v := any(node).(type) {
	case string:
		return v
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case fmt.Stringer:
		return v.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}
