package facets

import (
	"context"
	"fmt"
	"time"
)

// #155: the built-in facets' caps can be set from the UI and API. The
// value is stored in the catalog (builtin_facet_caps); a cap set in
// config wins over it, and it applies once the config value is removed.

// FieldError is a facet write error that names the input at fault
// ("cardinality_cap" or "display_label"). It wraps ErrInvalid or
// ErrConflict, so errors.Is keeps working.
type FieldError struct {
	Field   string
	Err     error
	Message string
}

func (e *FieldError) Error() string { return e.Message }
func (e *FieldError) Unwrap() error { return e.Err }

// builtinCapRange is the message for a built-in cap outside 0-1000.
var builtinCapRange = fmt.Sprintf("cardinality_cap must be from 1 to %d, or 0 to remove the UI cap", MaxBuiltinCap)

// PatchBuiltin applies a PATCH to a built-in facet. A display_label
// equal to the fixed label is ignored; a different one is a
// FieldError wrapping ErrConflict. A cap goes to UpdateBuiltinCap; with
// no cap the facet is returned unchanged.
func (r *Registry) PatchBuiltin(ctx context.Context, name string, in PatchInput) (before, after Definition, err error) {
	d, ok := r.Get(name)
	if !ok {
		return Definition{}, Definition{}, ErrNotFound
	}
	if d.Kind != KindBuiltin {
		return Definition{}, Definition{}, ErrConflict
	}
	if in.DisplayLabel != nil && *in.DisplayLabel != d.DisplayLabel {
		return Definition{}, Definition{}, &FieldError{
			Field:   "display_label",
			Err:     ErrConflict,
			Message: fmt.Sprintf("the label of built-in facet %q can't be changed", name),
		}
	}
	if in.CardinalityCap == nil {
		return d, d, nil
	}
	return r.UpdateBuiltinCap(ctx, name, *in.CardinalityCap)
}

// UpdateBuiltinCap sets the UI cap of a built-in facet; 0 removes it.
// Setting the stored value again, or removing a cap that isn't stored,
// writes nothing and returns before equal to after. The cap must be
// from 0 to MaxBuiltinCap.
func (r *Registry) UpdateBuiltinCap(ctx context.Context, name string, cap int) (before, after Definition, err error) {
	if r.catalog == nil {
		return Definition{}, Definition{}, fmt.Errorf("registry has no catalog")
	}
	spec, isBuiltin := builtinSpecFor(name)
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	r.mu.RLock()
	existing, ok := r.defs[name]
	stored := r.uiCaps[name]
	r.mu.RUnlock()
	if !ok {
		return Definition{}, Definition{}, ErrNotFound
	}
	if !isBuiltin || existing.Kind != KindBuiltin {
		return Definition{}, Definition{}, ErrConflict
	}
	if cap < 0 || cap > MaxBuiltinCap {
		return Definition{}, Definition{}, &FieldError{Field: "cardinality_cap", Err: ErrInvalid, Message: builtinCapRange}
	}
	if cap == stored {
		return existing, existing, nil
	}
	if cap == 0 {
		if _, err := r.catalog.DeleteBuiltinFacetCap(ctx, name); err != nil {
			return Definition{}, Definition{}, err
		}
	} else if err := r.catalog.SetBuiltinFacetCap(ctx, name, cap, time.Now()); err != nil {
		return Definition{}, Definition{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if cap == 0 {
		delete(r.uiCaps, name)
	} else {
		r.uiCaps[name] = cap
	}
	after = r.builtinDefLocked(spec)
	r.defs[name] = after
	return existing, after, nil
}
