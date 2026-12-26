# A store refuses an event type whose tags changed

Enforces what ADR 0012 says: an event type's tags never change, and other tags mean a new event type. Amends ADR 0032: a transaction records what event types are tagged by, and a backend reads it. Extends ADR 0044: an import records it as well. Amended by ADR 0056: a start judges the tags before it takes the store over, and again if it waited for an import, so one that is refused has registered nothing. Amended by ADR 0057: a start judges the tags before and after it builds, and what was appended since in the takeover, which records them.

An event keeps the tags it was appended with. If a release declares another tag for an event type, every older event goes without it, and whatever looks for that tag misses them without a word: a constraint takes a value that is already taken, a decision doesn't see half of its history, a read model leaves out rows. Nothing fails, so nobody notices.

A store now records the **tagging** of every event type it is started with: its tag types, each with the paths of the fields its tags are derived from. The next start is refused as `Defect.Retagged` if an event type declares another tagging and the store holds an event of it. The defect names each such event type with the tag types it gained and lost, and those it derives from other fields.

The order of the tags isn't part of the tagging, nor is the event type's version. An event type without an event may change its tags freely, since there is nothing they could be missing from.

**The events decide whether a tag moved.** A new version of an event type may keep the same value in another field: version 1 has `event.shelf`, and version 2 has `event.location.shelf`, which its upcaster fills. The path changed, but every older event carries the right tag. Only the upcaster knows that, so for a tag that is derived from another field, the store reads its events of that type, and refuses the first one whose data gives it another tag now. A renamed field starts in the same way.

**Old events don't get the tag.** Rewriting them looks simple, as a tag is derived from data the store has. But others have relied on them as they are:

- Decisions were made on them. Under a constraint over the new tag, two old events may claim one value, which no command was ever checked for. The rewritten history would break the constraint it was rewritten for.
- Read models have folded them, and automations have passed them. An event that a new tag now routes to another row, or that now triggers an automation, lies below their checkpoints, so they never see it.
- An event that is stored never changes. Everything that reads the event store without a lock, up to a head, builds on that.

So it takes a rewrite of the whole history into a new store, offline, as ADR 0007 planned it. ADR 0012 cut that until an application needs it. Until then, an application declares a new event type that carries the tag, and appends events of it for what older ones recorded, if a constraint or a decision needs them. These are decided and checked like any other.

We chose this over:

- **Deriving the missing tags when events are read.** Events are found by the tags stored with them, through an index. A read by the new tag would have to read every older event of the type.
- **Storing a hash,** as a read model's fingerprint is. It tells that something changed, but not what, and the message alone should say what to do.
- **Comparing the tags of every stored event with those its data would get now.** It would find a change of any kind, but has to read the history at every start. A path that changed is rare, and is only read for once.
- **Refusing every path that changed.** A field that a tag is derived from could then never be renamed or nested, in no version, although nothing would be missing.
- **Reporting it as a signal.** It would go unnoticed where signals aren't watched, and what is appended in the meantime can't be taken back. A read model that changed without a new version is refused as well.

## Consequences

- **A start that finds a changed path takes as long as reading the events of that type,** unless one of them refuses it. The new path is recorded then, so the next start doesn't read them again.
- **What a tag type writes isn't compared,** nor whether it is bare. If its schema prints a value differently than before, older events aren't found by the new text either. A schema holds functions, which can't be compared between two releases (ADR 0041).
- **Whether a field holds one value, an optional one or several isn't compared.** That only changes with the data, in a new version of the event type, whose upcaster decides what older events hold there. If it fills in a value that they didn't have, they go without its tag.
- **A store that was started before this existed is taken at its word.** It has no tagging recorded, so its next start records what that release declares, and a later release that declares an event type again is the first to record that one. A change made in that very release isn't noticed.
- **An import records the taggings of its event model,** in the commit that appends the history, so the store opened on it is held to them, although none was started before. One that is opened while the import runs first looks before there is anything to find. So a start looks again before it records its own taggings, once it has waited for the import. If it is refused only then, it has registered its read models and runners already, so the store counts as opened.
- **A tagging is recorded last,** once the store is about to serve, so a start that fails holds nobody to its tags. It stays when a later release doesn't declare the event type anymore, since the events stay as well.
- **A rollback can be refused too.** If a release changes the tags of an event type without events and then appends one, the release before it declares the wrong tags.
- **Every start asks for each event type whether there is an event of it,** in the statement that reads the taggings, so that nodes that start together agree. On Postgres that is one probe of an index per event type. With a plain `EXISTS`, Postgres read the whole table for each event type without events, which took 9 seconds with two million events of two types and 18 other event types. The query as it is took less than 5 ms.
