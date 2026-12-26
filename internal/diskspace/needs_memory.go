package diskspace

// ErrNeedsMemory is what the segment manager returns for an open segment
// whose files need more memory to open than the server can give them
// (#443). It is ErrSegmentUnavailable as well, so queries skip the
// segment and report it, and it says nothing about the disk.
var ErrNeedsMemory error = NeedsMemoryError{}

// NeedsMemoryError is ErrNeedsMemory with what a person can do about it.
type NeedsMemoryError struct{ Advice string }

func (e NeedsMemoryError) Error() string {
	msg := "segment needs more memory to open than Logpond has"
	if e.Advice != "" {
		msg += "; " + e.Advice
	}
	return msg
}

func (NeedsMemoryError) Is(target error) bool {
	return target == ErrSegmentUnavailable || target == ErrNeedsMemory
}
