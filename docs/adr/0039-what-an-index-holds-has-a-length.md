# What an index holds has a length

Extends ADR 0037 to what Postgres refuses for its size. Amends ADR 0020: an index holds a text by its first characters, and a number that a lookup compares has at most 1000 significant digits. Extended by ADR 0051 to a lookup with several orderings, whose index holds as many of them as fit an entry. Extended by ADR 0052: a text that rows are found by the beginning of counts with its first 128 characters alone.

An entry of a B-tree in Postgres has up to 2704 bytes, for all of its columns together. A GIN takes 2712 per value, and a GiST page has to hold two entries. A longer one fails the statement. Postgres compresses values first, so whether one fits depends on what it says and not only on its length: 2692 random letters fit a primary key, and so do 234525 times the same one. The in-memory store took all of them.

These indexes have the limit: the tags of an event, the key of a data subject, the key of a row, and the indexes of a lookup over text, numbers and `jsonb`. Membership doesn't have it, since a GIN over `jsonb` hashes long elements.

What is an identifier gets a limit, which every store checks by length alone. What is content doesn't, since an index needn't hold all of it:

| What | What a store does |
|---|---|
| a tag's value, and so a row's key and a data subject | refuses more than 512 bytes of UTF-8, as `Defect.Unstorable` in an event and `Defect.Untaggable` in a read |
| a number that a lookup reads into a column | refuses more than 1000 significant digits, as `Defect.Unfoldable` in a row and `Defect.Incomparable` in an argument |
| a text that a lookup compares | takes any length: the index holds its first 128 characters, and the whole text decides |
| JSON that a lookup compares | takes any length: the index holds its hash, and the whole value decides |

Every one of these takes at most 512 bytes of an entry, so five of them fit a B-tree and three a GiST. The five leave room for a key of several tag types, whose values share one entry, although a projection is kept by at most one today. A lookup that joins more leaves the last ones out of its index, which then narrows the rows down less.

We chose this over:

- **Refusing a long text in a row.** Text is what people type. One long title would fail its append, or stop an asynchronous read model's runner for good, at an event that is stored already.
- **Leaving it to Postgres, and having the in-memory store guess.** It would have to compress as Postgres does.
- **A hash for text too.** It serves equality, but no range and no ordering.
- **Ordering by the first 128 characters alone.** The index would serve all of the order, but texts that begin alike, such as paths, would come in the order of their keys.

## Consequences

- An ordering over text sorts the rows that agree in the first 128 characters, which Postgres reads all of for a page. Among 200,000 rows with five different texts, a first page took 41 ms instead of 0.1 ms. Where few rows agree, it took as long as before.
- An application's own SQL over a view uses the index of a text only if it compares `left(title, 128)` as well.
- `jsonb_hash_extended` isn't documented, but Postgres partitions tables by it, so it can't change what it answers. The hash of the JSON's text wouldn't do: `1` and `1.0` are equal, but written differently.
- An application whose identifiers are longer, such as URLs, tags its events with a hash of them.
- A read model version that is stored already keeps the indexes it was built with until its next version.
- The names an application declares aren't checked. A tag type's name shares an entry with its values, but would need about 2000 bytes to matter.
