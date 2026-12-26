# #435 Segments with far-off event times

The catalog stores a time as text and SQL compares the text. That sorts by time only for years 0 to 9999, which are also the ones the driver reads back and a manifest's JSON takes. A seal copies its events' earliest and latest time to the row, and ingest takes any time DuckDB stores, up to the year 294246.

## The catalog's times

- Every write of a segment's time bounds and window goes through `catalogTime`, which keeps them within `MinSegmentTime` and `MaxSegmentTime`. The range a search, a rehydrate or the banner asks for goes through it too: a time with an offset can end in year 10000 in UTC, and as text that sorted before every segment.
- `RepairSegmentTimes` does the same for the rows from before. It runs at every start, before the windows are filled, rather than as a migration. It is a change of values and not of the schema, it touches only rows that need it, and it covers rows an older Logpond writes after a downgrade. A migration would also have needed a number: 16 is taken by #422, and a catalog that has 17 can't take 16 any more. On a full disk the start goes on with a warning, and those segments stay hidden until the next one.
- The bounds only choose which segments are read. The events keep their own times, in the Parquet, and searches filter on those.
- Not covered: a search whose range lies wholly past the year 9999 in UTC, which only an offset can name, does not read sealed segments. One that reaches past it from before can, with more events there than its limit, leave out the ones of a second such segment. The link of an event past that year that was made while its hour was open, or by the live tail, does not find it once the hour is sealed; the link from a search of the sealed hour does.

## The unset time

`0001-01-01T00:00:00Z` is Go's zero time, and `Manifest.Validate` took it for a missing bound. Whether a bound is there is now decided in `ReadManifestFile`, from the JSON. The manifests written before are correct, so segments archived before the fix can be rehydrated and imported as they are.

A recovery that registers a Parquet, or finishes a seal that was cut off (`markSealedFromDisk`), takes the events' bounds whenever the file has rows. Before, it took the start of the window for that date. With late events in the segment, that start could lie after its end, and a search over the late events' time missed them.

`RepairSegmentTimes` puts right the rows written that way. Only that date could put the window's start after the end, so a row whose start is its window's start gets `0001-01-01T00:00:00Z` back, which is its true bound. A plain swap would give the range from the last late event to the window's start, and still miss the earlier ones. Any other row that starts after it ends has the two swapped. A cut-off segment that also held an event of its own hour has an end after its start, so its row looks like any other and is not repaired; its events from before the window stay out of searches over their own time.

## The rehydrate banner

It offered the span of the archived segments' bounds, so one far-off event made the button rehydrate every archived segment up to that event's time. It now offers only the part within the searched range. That already happened with an event years in the past, or one a year ahead.

The page of an archived event and the `409 event_archived` took their range from the segment's bounds, with the same result. They now give the second the event is in, which its id holds. A rehydrate takes the segments whose bounds overlap the range, and the bounds take in every event, so that always includes the event's own segment, a late one too. For an event past the years the catalog holds, the end of the row's bounds stands for it. The range is a second and not an instant because a rehydrate needs an end after its start. For the same reason the banner of a segment with a single event, whose start and end are the same, now ends a microsecond later: its button was refused before.

## Saved queries

`freeze_times` writes the ends of the range in UTC. When that leaves the years 0 to 9999, the end now keeps the offset it was sent with. A query stored before that is listed as it was, and can be deleted and saved again.

## The event's own time

It is kept as sent, as before. Changing it means changing ingest, which #422 also does.
