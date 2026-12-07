package auth

import "sync"

// Policy is a small role-to-permission policy store. Mutations are safe while requests are being served.
type Policy struct {
	mu     sync.RWMutex
	grants map[string]map[string]struct{}
}

func NewPolicy() *Policy { return &Policy{grants: make(map[string]map[string]struct{})} }
func (p *Policy) Grant(role, permission string) {
	if role == "" || permission == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.grants[role] == nil {
		p.grants[role] = make(map[string]struct{})
	}
	p.grants[role][permission] = struct{}{}
}
func (p *Policy) Revoke(role, permission string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.grants[role], permission)
}
func (p *Policy) Allows(roles []string, permission string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, role := range roles {
		if _, ok := p.grants[role][permission]; ok {
			return true
		}
	}
	return false
}
