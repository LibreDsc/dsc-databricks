package resources

// optional returns a pointer to v, or nil when v is the zero value. The
// modular Databricks SDK omits nil pointer fields from request bodies, so
// optional reproduces the omit-empty semantics the request builders rely on;
// use new(v) instead when a zero value must be sent explicitly.
func optional[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

// deref returns the value p points to, or the zero value when p is nil.
func deref[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}
