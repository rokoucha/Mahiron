package tuner

import (
	"errors"
	"sync"
)

var ErrUserNotFound = errors.New("tuner user not found")

// UserRegistry holds the current priority of client users while their
// requests stream. The priority carried in a request's context is only the
// initial value: tuner reservations, attached users and remote upstreams
// resolve it here, so a priority changed through the API is not reverted by
// a stale context copy.
type UserRegistry struct {
	mu       sync.Mutex
	users    map[string]*registeredUser
	watchers map[int]func()
	nextID   int
}

type registeredUser struct {
	priority int
	refs     int
}

func NewUserRegistry() *UserRegistry {
	return &UserRegistry{users: map[string]*registeredUser{}, watchers: map[int]func(){}}
}

// Register tracks user until the returned release is called. Register it
// before the user ID is handed to the client, so the priority can be changed
// as soon as the client knows the ID.
func (r *UserRegistry) Register(user User) (release func()) {
	if r == nil || user.ID == "" {
		return func() {}
	}
	r.mu.Lock()
	if entry := r.users[user.ID]; entry != nil {
		entry.refs++
	} else {
		r.users[user.ID] = &registeredUser{priority: user.Priority, refs: 1}
	}
	r.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			entry := r.users[user.ID]
			if entry == nil {
				return
			}
			entry.refs--
			if entry.refs == 0 {
				delete(r.users, user.ID)
			}
		})
	}
}

// Resolve returns user with its registered priority, or unchanged when it is
// not registered (internal users, or after its request ended).
func (r *UserRegistry) Resolve(user User) User {
	if r == nil || user.ID == "" {
		return user
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry := r.users[user.ID]; entry != nil {
		user.Priority = entry.priority
	}
	return user
}

func (r *UserRegistry) setPriority(id string, priority int) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.users[id]
	if entry == nil {
		return false
	}
	entry.priority = priority
	return true
}

// Watch calls notify after any registered priority changes, until cancel is
// called. notify runs without locks held and must not block.
func (r *UserRegistry) Watch(notify func()) (cancel func()) {
	if r == nil {
		return func() {}
	}
	r.mu.Lock()
	id := r.nextID
	r.nextID++
	r.watchers[id] = notify
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.watchers, id)
		r.mu.Unlock()
	}
}

func (r *UserRegistry) notifyWatchers() {
	r.mu.Lock()
	watchers := make([]func(), 0, len(r.watchers))
	for _, notify := range r.watchers {
		watchers = append(watchers, notify)
	}
	r.mu.Unlock()
	for _, notify := range watchers {
		notify()
	}
}
