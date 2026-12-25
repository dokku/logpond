# #409 Restore the memory limit of a segment that takes writes again

**The two reported cases.** `currentTarget` returned a window's late segment without putting back a limit it had lost while ahead of the clock, and `reopenAndRestore` capped every segment whose seal failed, the one that takes all ingest included.

**One rule.** The segment that takes the current window's writes runs under the full open limit, and every other open segment under the cap. `isTargetLocked` says which one it is. `takeShrinkableLocked` shrinks the others, `currentTarget` restores the one it picked whenever it is marked `shrunk`, whatever shrank it, and `reopenAndRestore` caps only a segment that is not the target. `aheadShrunk`, which recorded one reason for a shrink and let the restore miss the others, is gone.

**Other paths found.**
- A window that had closed and was shrunk, with the clock then going back into it before it sealed, also stayed at 64MB. The rule covers it.
- Events written during a seal on demand go to a late segment. When that seal fails, the window's own segment takes the writes again, so there would be two segments with the full limit, more than the memory budget has room for. The late one is now shrunk by the next flush. It gets its limit back if it becomes the target again.
- A restore that fails marks the segment `shrunk` again, so the next flush retries it. Before, it was logged once and never retried.

**Races.** `restoreShrunk` holds `holdMu` from its check until the limit is set, and `sealOne` now takes `holdMu` to move a segment to the sealing set. Before, a flush's restore could set 128MB after the seal had set its own limit. The shrink pass's re-check after a release is unchanged. A hold beside a seal keeps its cap, and `releaseHold` restores it. A segment put back after a failed seal is held if a hold is in effect.
