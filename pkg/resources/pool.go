// Package resources accounts for CPU and memory reservations. The caller
// serializes access and decides which waiting action to try next.
package resources

// Amount describes a host capacity or the total demand of an action.
type Amount struct {
	CPU    int64
	Memory int64 // bytes
}

// Default is the estimate for an action without a resource declaration.
func Default() Amount { return Amount{CPU: 1, Memory: 1 << 30} }

func (a Amount) cost(limit Amount) Amount {
	return Amount{min(a.CPU, limit.CPU), min(a.Memory, limit.Memory)}
}

// Pool is a host's active reservations. A new limit takes effect once
// all reservations under the previous limit have drained.
type Pool struct{ limit, used Amount }

// TryAcquire reserves both dimensions together. A request larger than
// the host runs alone so it cannot wait for impossible capacity.
func (p *Pool) TryAcquire(limit, need Amount) bool {
	if min(limit.CPU, limit.Memory, need.CPU, need.Memory) <= 0 || p.used.CPU != 0 && p.limit != limit {
		return false
	}
	c := need.cost(limit)
	if c.CPU > limit.CPU-p.used.CPU || c.Memory > limit.Memory-p.used.Memory {
		return false
	}
	p.limit = limit
	p.used.CPU += c.CPU
	p.used.Memory += c.Memory
	return true
}

// Release returns a previous reservation to the host.
func (p *Pool) Release(limit, need Amount) {
	c := need.cost(limit)
	if limit != p.limit || c.CPU > p.used.CPU || c.Memory > p.used.Memory || min(c.CPU, c.Memory) <= 0 {
		panic("invalid worker reservation release")
	}
	p.used.CPU -= c.CPU
	p.used.Memory -= c.Memory
}
