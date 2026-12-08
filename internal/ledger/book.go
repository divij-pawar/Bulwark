package ledger

import "github.com/bulwark-rms/bulwark/internal/domain"

// Book is a set of accounts. It is not safe for concurrent use: callers own
// a Book from a single goroutine or guard it themselves.
type Book struct {
	reg      *domain.Registry
	accounts map[string]*Account
}

// NewBook creates an empty book.
func NewBook(reg *domain.Registry) *Book {
	return &Book{reg: reg, accounts: make(map[string]*Account)}
}

// Registry returns the instrument registry.
func (b *Book) Registry() *domain.Registry { return b.reg }

// Get returns the account, creating it if needed.
func (b *Book) Get(id string) *Account {
	a := b.accounts[id]
	if a == nil {
		a = NewAccount(id, b.reg.Len())
		b.accounts[id] = a
	}
	return a
}

// Lookup returns the account or nil.
func (b *Book) Lookup(id string) *Account { return b.accounts[id] }

// Put installs a recovered account.
func (b *Book) Put(a *Account) { b.accounts[a.ID] = a }

// Delete drops an account, e.g. when its partition is revoked.
func (b *Book) Delete(id string) { delete(b.accounts, id) }

// Len returns the number of accounts.
func (b *Book) Len() int { return len(b.accounts) }

// Each calls fn for every account.
func (b *Book) Each(fn func(*Account)) {
	for _, a := range b.accounts {
		fn(a)
	}
}
