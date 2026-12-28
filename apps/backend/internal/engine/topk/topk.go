// Package topk keeps the k smallest items of a stream.
package topk

import "slices"

// Heap keeps the k smallest items. The largest kept item is at the root.
type Heap[T any] struct {
	k     int
	less  func(a, b T) bool
	items []T
}

// New returns a heap that keeps k items, ordered by less.
func New[T any](k int, less func(a, b T) bool) *Heap[T] {
	return &Heap[T]{k: k, less: less, items: make([]T, 0, min(k, 1024))}
}

// Full reports whether k items are held.
func (h *Heap[T]) Full() bool { return len(h.items) >= h.k }

// Worst returns the largest kept item. It must not be called on an empty heap.
func (h *Heap[T]) Worst() T { return h.items[0] }

// Push offers an item.
func (h *Heap[T]) Push(v T) {
	if h.k <= 0 {
		return
	}
	if len(h.items) < h.k {
		h.items = append(h.items, v)
		i := len(h.items) - 1
		for i > 0 {
			p := (i - 1) / 2
			if !h.less(h.items[p], h.items[i]) {
				return
			}
			h.items[p], h.items[i] = h.items[i], h.items[p]
			i = p
		}
		return
	}
	if !h.less(v, h.items[0]) {
		return
	}
	h.items[0] = v
	i := 0
	for {
		c := 2*i + 1
		if c >= len(h.items) {
			return
		}
		if c+1 < len(h.items) && h.less(h.items[c], h.items[c+1]) {
			c++
		}
		if !h.less(h.items[i], h.items[c]) {
			return
		}
		h.items[i], h.items[c] = h.items[c], h.items[i]
		i = c
	}
}

// Sorted empties the heap and returns its items, smallest first.
func (h *Heap[T]) Sorted() []T {
	out := h.items
	h.items = nil
	slices.SortFunc(out, func(a, b T) int {
		switch {
		case h.less(a, b):
			return -1
		case h.less(b, a):
			return 1
		}
		return 0
	})
	return out
}
