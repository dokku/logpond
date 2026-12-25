package segments

import (
	"time"
)

// sealBudget slows down SealNow calls that seal nothing (#415). When the
// seals fail quickly, or nothing is open, a call writes its audit
// entries without waiting for a seal, so a loop of them would fill the
// audit log. Each caller has a share of its own, so one that loops does
// not keep another out. At most sealBudgetCallers callers have one; any
// more use a common share, so calls from many addresses are bounded in
// total too. A caller whose share is whole again gives its place up.
// Guarded by Manager.mu.
type sealBudget struct {
	callers map[string]*sealShare
	others  sealShare
	now     func() time.Time
}

// sealShare is one caller's part of the budget. Each call takes one from
// it and gets it back when every segment it waited for was sealed, or
// was empty and removed; leftovers it only reports as failed do not
// count. It starts at sealBudgetMax and regains one every
// sealBudgetEvery, so only calls that keep sealing nothing use it up,
// and one is let in again after at most that long.
type sealShare struct {
	used int
	last time.Time // up to when what was regained has been counted
}

const (
	// sealBudgetMax is maxSealCalls, so calls that wait for the same
	// seals meet that limit before this one.
	sealBudgetMax     = maxSealCalls
	sealBudgetEvery   = 30 * time.Second
	sealBudgetCallers = 16
)

// SealBudgetError is SealNow's answer once too many of the caller's
// recent calls sealed nothing. The refused call asks for no seal.
type SealBudgetError struct {
	// RetryAfter is how long until a call is let in again.
	RetryAfter time.Duration
}

func (e *SealBudgetError) Error() string {
	return "too many recent calls failed or found nothing to seal"
}

// take takes one from caller's share and returns the share, or a
// *SealBudgetError.
func (b *sealBudget) take(caller string) (*sealShare, error) {
	now := b.now()
	s, ok := b.callers[caller]
	if !ok {
		for c, o := range b.callers {
			if o.regain(now); o.used == 0 {
				delete(b.callers, c)
			}
		}
		if s = &b.others; len(b.callers) < sealBudgetCallers {
			s = &sealShare{}
			b.callers[caller] = s
		}
	}
	s.regain(now)
	if s.used >= sealBudgetMax {
		return nil, &SealBudgetError{RetryAfter: sealBudgetEvery - now.Sub(s.last)}
	}
	if s.used == 0 {
		s.last = now
	}
	s.used++
	return s, nil
}

func (s *sealShare) regain(now time.Time) {
	if n := int(now.Sub(s.last) / sealBudgetEvery); s.used > 0 && n > 0 {
		s.used = max(0, s.used-n)
		s.last = s.last.Add(time.Duration(n) * sealBudgetEvery)
	}
}

// giveBack returns what a call that sealed its segments took.
func (s *sealShare) giveBack() { s.used = max(0, s.used-1) }
