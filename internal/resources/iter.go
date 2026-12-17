package resources

import "iter"

// collectAll drains a modular SDK list iterator (the *Iter methods, which
// page automatically) into a slice, stopping at the first error.
func collectAll[T any](seq iter.Seq2[*T, error]) ([]*T, error) {
	var all []*T
	for item, err := range seq {
		if err != nil {
			return nil, err
		}
		all = append(all, item)
	}
	return all, nil
}

// firstOf returns the first item of a list iterator, or nil when the sequence
// is empty.
func firstOf[T any](seq iter.Seq2[*T, error]) (*T, error) {
	for item, err := range seq {
		return item, err
	}
	return nil, nil
}
