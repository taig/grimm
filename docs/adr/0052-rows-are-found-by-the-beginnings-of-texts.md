# Rows are found by the beginnings of texts

Extends ADR 0011: `StartsWith` joins the closed set of lookup kinds. Extends ADR 0037 to a row, or an argument, of more texts than Postgres holds. Extends ADR 0039: this kind compares a text by its first 128 characters alone. Extends ADR 0020: a GIN serves it as well as membership. Extends ADR 0022: a path it reads can't be read by a part of another kind. Extends ADR 0050: it can be left out like most filters, and an argument without a text leaves it out as well.

A search field should find something while somebody is still typing. `Contains` finds a word only once it is whole, and `Range` finds the beginning of one text, but not of any text in a collection.

`StartsWith(session.words, string)` reads a collection of texts and takes a list of them. A row matches if each text of the argument begins one of its own, so "intro sca" finds "Scala: an introduction". It is a filter like any other and works beside other filters and an ordering.

**Grimm compares texts and knows no language.** Which words a row holds, in which case, accents and spellings, and how the typed text is taken apart, follows rules of a language. The application knows them. It writes the words into the state and prepares the argument the same way.

**The store decides what counts, not the backend.** It turns a row's texts and an argument alike into their beginnings, and a backend compares nothing else:

| What the store does | Why |
|---|---|
| keeps the first 128 characters of each text | it is what an index over text holds (ADR 0039), and a longer beginning is rarely typed |
| drops empty texts | an empty text begins every other, and a `tsvector` can't hold one |
| keeps each beginning once | a `tsvector` does as well |
| refuses more than 1048575 bytes of them together, with one more for each | a `tsvector` holds that much, and so does the `tsquery` that asks for all of them, which ends each with a byte |

An argument without any text left narrows nothing, so every row matches, also one without a collection. That is a search field nobody typed into yet. The store hands it to the backend as a filter that is left out (ADR 0050), so a backend always has a text to compare. Any other argument doesn't match a row without a collection.

A row with too many texts is `Defect.Unfoldable`, and such an argument is `Defect.Incomparable`, on every store. So is a text that no store holds (ADR 0037), wherever in the text the character is, although only the first 128 are compared.

**On Postgres** the column is a `tsvector` under a GIN index, made by `array_to_tsvector` from the texts as they are, without a parser, a dictionary or a configuration. The argument is a `tsquery` that asks for each text as a prefix:

- **Each text is quoted,** with its quotes and backslashes doubled, so nothing in it is read as an operator.
- **They are joined as a balanced tree** rather than as a chain. Postgres goes a level deeper into its stack for each level of operators, and a chain of 30000 texts fails with `stack depth limit exceeded`.
- **A filter without a text is no part of the statement,** like any that is left out. An empty `tsquery` would match no row at all.

The schema has to be one that writes text, which the compiler checks, as it does for a tag type.

We chose this over:

- **Postgres's full text search as it is meant to be used,** with `to_tsvector` and a configuration. It takes texts apart and reduces words to their stems, by dictionaries that the in-memory store would have to have as well, and that a new version of Postgres may change.
- **Trigrams,** with `pg_trgm`. They find a text anywhere within another, but an index over them can't narrow the rows down by one or two letters, which is what is typed first.
- **A `text[]` of every beginning of every word,** under a GIN. It needs no `tsquery`, but holds up to 128 entries per word.
- **Refusing a text of more than 128 characters.** Words come from what people write, and one long one would fail its append, or stop an asynchronous read model's runner for good.
- **Refusing an argument without a text,** as a caller can leave the filter out if it is declared `.optional`. Every caller would have to work out whether anything that was typed counts, and an empty text alone doesn't.

## Consequences

- One path can't be read by `StartsWith` and by a part of another kind, such as `Contains`, as one column can't hold both. It is refused as `Defect.Conflicting`, as for `Near` and `Overlaps`. The application keeps the words to search by apart in the state.
- A text isn't found by what comes after its first 128 characters, and two that only differ there are the same. The state still holds the whole of them.
- The rows don't come in the order of how well they match. The lookup's ordering decides, or else their keys.
- Postgres decides per argument whether to narrow the rows down through the GIN or to read them in the lookup's order. Among 24000 rows on Postgres 18, the first 21 for one letter that 15500 rows match took 0.3 ms in the lookup's order, and those for two beginnings that 834 rows match 2.4 ms through the GIN.
- Beside an `Equal` filter over a scalar, the GIN needs `btree_gin`, as for `Contains`.
