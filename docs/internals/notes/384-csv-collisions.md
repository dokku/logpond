# #384 Keep both values when CSV attribute columns collide

PRD §13.27 said CSV has one `attributes.<path>` column per flattened attribute key, sorted by name. A key that holds dots and the same path nested flatten to one name, so an event holding both (`{"a.b":1,"a":{"b":2}}`) lost a value, in the export and in `logpond read --format csv`. The PRD line now describes the split below; this note records the choices behind it. [#224's note](224-dotted-keys.md) handed this gap off.

- **A name is split only when one event holds it twice.** When `{"a.b":1}` and `{"a":{"b":2}}` are only ever in different events, they still share the one `attributes.a.b` column, as before: no value is lost, and services that log the same field flat and nested (OTel-style keys next to nested JSON) keep one column. Splitting whenever both forms are anywhere in the export would have changed the header of exports that work today. The cost is that the header depends on the rows: one event holding both splits the name for the whole export, and then every row's value goes in the column of its own path.
- **A split name's columns are all in #224's quoted form.** Each path of the name gets `fieldpath.QueryPathOf(keys)`, the canonical form the search bar reads, so the column name can be pasted after `@`. That quotes every segment the form quotes, not only the ones with dots: `{"has space.b":1,"has space":{"b":2}}` gives `attributes."has space.b"` and `attributes."has space".b`. Names that are not split stay as they were, plain joins that quote nothing, so a key with dots that collides with nothing is still `attributes.label.com.dokku.app-name`. The quoting rules live only in `internal/fieldpath`.
- **No two columns share a name.** A split column's quoted name can spell another attribute's plain name when that attribute's keys hold a `"`: with `{"a.b":1,"a":{"b":2},"\"a":{"b\"":3}}` the third attribute's plain name is `"a.b"`. Such a name is split too, which writes it quoted (`attributes."\"a"."b\""`), and this repeats until no quoted name spells a plain one. Quoted forms never repeat among themselves, since each reads back as its own keys.
- **Columns are ordered by plain name, then by quoted form.** A split name's columns sit together where its one column was, so a split never moves another column, and the header for the same rows is the same on every run. The header is therefore sorted by each column's dotted name, not by its own text: `attributes."a.b"` sits between `attributes.a.a` and `attributes.a.c`.
- **One helper for both writers.** `internal/api/export.go` and `internal/reader/output.go` each had a copy of the flattening. Both now use `internal/flatattrs`: a `Collector` for the first pass, which holds names and key lists but no values, and `Columns` to fill each row. The cell rendering (formula guard, JSON for arrays) stays with each writer.

## Cost against main

Measured with a benchmark of main's flattening next to `internal/flatattrs` over 200 events of five attributes each (two under a `label` object), on an M1 Pro with go1.26.3, while other work ran on the machine, so the times are rough; the allocation counts are exact. Figures are per 200 events.

| Pass | Events | main | this change |
| --- | --- | --- | --- |
| First (columns) | no key with dots | 0.59-0.61ms, 9,401 allocs, 544KB | 0.60-0.62ms, 9,414 allocs, 488KB |
| First (columns) | two keys with dots | 0.61-0.63ms, 9,401 allocs, 551KB | 0.64-0.69ms, 9,418 allocs, 494KB |
| Second (rows) | no key with dots | 0.57-0.59ms, 9,400 allocs, 544KB | 0.58-0.61ms, 9,400 allocs, 487KB |
| Second (rows) | two keys with dots | 0.61-0.63ms, 9,400 allocs, 551KB | 0.59-0.61ms, 9,400 allocs, 493KB |

The first version of the collector wrote the quoted form of every leaf under a key with dots, in every event, to look it up: 11,018 allocations and 0.69-0.72ms for the first pass over the events with dotted keys, about 12% slower than main. Docker and Kubernetes labels put such keys on every row, so the collector now keeps each such path's keys and compares them, and writes the quoted forms once, for the columns. That brought the allocations back to main's and the time to within the noise of the run (the quietest samples were 3-5% over main, and a later run on one CPU had the best sample of each at 0.76ms for main and 0.73ms for this change).
