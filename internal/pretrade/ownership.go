package pretrade

import "hash/fnv"

// Ownership assigns accounts to gateway replicas with rendezvous (highest
// random weight) hashing: adding or removing a replica moves only the
// accounts that hashed to it, and every replica computes the same answer
// without coordination.
type Ownership struct {
	self  string
	peers []string
	seeds []uint64
}

// NewOwnership builds the ring. With no peers, self owns everything.
func NewOwnership(self string, peers []string) *Ownership {
	o := &Ownership{self: self, peers: peers}
	for _, p := range peers {
		h := fnv.New64a()
		_, _ = h.Write([]byte(p))
		o.seeds = append(o.seeds, h.Sum64())
	}
	return o
}

// Owner returns the replica that owns account.
func (o *Ownership) Owner(account string) string {
	if len(o.peers) <= 1 {
		return o.self
	}
	best, bestScore := 0, uint64(0)
	for i, seed := range o.seeds {
		s := score(seed, account)
		if i == 0 || s > bestScore {
			best, bestScore = i, s
		}
	}
	return o.peers[best]
}

// Owns reports whether this replica owns account.
func (o *Ownership) Owns(account string) bool { return o.Owner(account) == o.self }

// score is FNV-1a over the account seeded with the peer hash, finished with
// a 64-bit mixer so scores are well distributed.
func score(seed uint64, account string) uint64 {
	h := seed ^ 14695981039346656037
	for i := 0; i < len(account); i++ {
		h ^= uint64(account[i])
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}
