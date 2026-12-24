# Date-times compare chronologically to the microsecond

Amends ADR 0020. Extended by ADR 0037: text and numbers that Postgres can't hold are refused as well. Extended by ADR 0038: the time an event was recorded is truncated to the microsecond too.

ADR 0020 left a value written as a JSON Schema `date-time`, such as otter's `Instant`, as text: a `text COLLATE "C"` column that `Range`, `Ascending` and `Descending` compare by its ISO-8601 text. Both stores agreed, but not chronologically, since `Instant` writes zero, three, six or nine fraction digits, so `10:00:00.5Z` sorted before `10:00:00Z`. Ordering by a start time is common, so date-times get their own scalar.

A derived column whose schema renders as `{"type": "string", "format": "date-time"}`, or a union of such strings with `null`, holds a date-time. Its column is a `timestamptz` in Postgres, and it compares chronologically in both stores, for equality as well as for ranges and orderings.

The stores keep time at different precisions: Postgres keeps microseconds and rounds finer input, through a floating-point fraction, while Java keeps nanoseconds. So the store, not the backend, writes every date-time a backend sees, column values, arguments and a cursor's value alike, as one canonical text: the instant in UTC, truncated to the microsecond, with exactly six fraction digits, `uuuu-MM-ddTHH:mm:ss.SSSSSSZ`. Postgres reads it as a `timestamptz` exactly, never rounding, and because it has one width, the in-memory store compares it chronologically as text, code point by code point, as it compares any text. We chose truncating over refusing a value finer than a microsecond, which `Instant.now()` produces on a JVM whose clock has nanoseconds, and over rounding, which Postgres does on input but in a way an in-memory store would have to reproduce digit for digit. We chose a canonical text over the in-memory store parsing date-times, which would still leave Postgres rounding what Java truncates.

The canonical text keeps four year digits, and Postgres has no year 0, so a date-time is held from `0001-01-01T00:00:00Z` through `9999-12-31T23:59:59.999999Z`. Outside that, both stores refuse alike: a fold that writes such a column fails as `Defect.Unfoldable`, and a lookup given such an argument as `Defect.Incomparable`.

## Consequences

- Date-times compare to the microsecond. Two values apart only below it tie, and come in the order of their keys. A range bound matches as if truncated: `Bounds.above(10:00:00Z)` doesn't match `10:00:00.0000005Z`. The state keeps the full value, so a row reads back with its nanoseconds.
- Date-times with different offsets, as an `OffsetDateTime` writes them, compare as the instants they name, and are equal if those are.
- `Cursor` holds a date-time as an `Instant`, printed as `i` and its ISO-8601 text. A cursor whose date-time lies outside the years 1 through 9999 is a `Defect.ForeignCursor`.
- A Postgres version table derived before this change holds a date-time column as `text`. Nothing uses Grimm yet, so no version bump or migration is provided.
- Other `format`s, such as `date`, `time` or `uuid`, stay text. A `date` already sorts chronologically as text within four year digits.
