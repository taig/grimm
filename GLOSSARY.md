# Grimm

An event sourcing library built on Dynamic Consistency Boundaries: applications declare their domain as data, and storage is an interpreter supplied at the edge.

## Language

### Events and the store

**Event**:
An immutable fact that happened in the domain, made of an event id, an event type, data, tags and metadata.
_Avoid_: Message, change, record

**Event Type**:
The permanent name that classifies an event and selects the shape of its data. It stays the same across every version of that data, and so do its tags: other tags mean another event type. Throughout an event model, a name stands for one event type, which is declared once.
_Avoid_: Kind, event name, discriminator

**Version**:
A numbered shape of an event type's data. Events are written in the current version, and older versions are read by upcasting them to it.
_Avoid_: Revision, schema version

**Upcaster**:
A pure, total function that turns data of one version of an event type into the next version. Besides the data, it may read the event's id, the time it was recorded and its metadata.
_Avoid_: Migration function, converter, migration

**Tag**:
A tag type, with a value unless the tag type is bare, attached to an event to name a domain entity or concept the event concerns, such as `Organization:42` or `Administrator`. It is a namespace plus an identifier of at most 512 bytes, stored in clear, and never a personal value. The tags stored with an event never change.
_Avoid_: Stream, stream id, label, aggregate id

**Tag Type**:
The name that classifies a tag and fixes what its values are, or that it has no values, such as `Organization`. Throughout an event model, a name stands for one tag type. An event type declares which tag types it carries.
_Avoid_: Tag kind, tag key

**Tagging**:
What an event type declares about its tags: its tag types, each with the fields its tags are derived from. A store records it for every event type, and refuses to start with one that would give the events it holds of that type other tags, because they keep those they were appended with.
_Avoid_: Tag schema, tag mapping

**Bare Tag**:
A tag with no value, which an event carries because of its type or because of a fact in its data.
_Avoid_: Marker, flag, label

**Metadata**:
Facts recorded with every event of a bounded context, beside its data, such as who caused it.
_Avoid_: Headers, context

**Event Store**:
The single, append-only, totally ordered sequence of all events of one bounded context.
_Avoid_: Stream, log, journal

**Sequence Position**:
The unique place of an event in the event store's total order. Positions are ordered but not contiguous. The start position comes before every event, and no event has it.
_Avoid_: Offset, version, revision, global position

**Import**:
Taking the history an application had before Grimm into an event store that holds no event and was never opened. Each event brings the time it happened and its metadata, and is ordered by its place in the history alone. That time lies between the one the history goes back to, which the import is given, and the moment it is imported. No command decides it, no constraint is checked and nothing reacts to it. However many batches it has, an import is one commit.
_Avoid_: Seed (a test's history), migration, backfill, load, replay

### Personal data

**Data Subject**:
A person whose personal data the domain records, named by the values of a tag type declared as a subject. The data subject is the unit of erasure.
_Avoid_: Data owner, PII owner, user

**Personal Value**:
Data in an event that belongs to one data subject and names that subject. It is revealed until that subject's erasure, and shredded after.
_Avoid_: PII, sensitive field, encrypted field

**Erasure**:
Making all personal values of a data subject unreadable for good.
_Avoid_: Forgetting, deletion, purge, redaction, masking

**Erasure Event**:
An event whose type is declared to erase the data subjects among its tags.
_Avoid_: Forgotten event, deletion event, tombstone

**Erasure Runner**:
The runner that erases the data subjects that erasure events name, one event at a time and in order: it destroys each subject's key, then rebuilds every read model row that held one of their personal values. Until it passes an erasure event, the subjects it names still read revealed. It is identified by what it erases, each erasure event type with the tag types of the subjects it erases, so declaring anything else makes a new erasure runner that starts from the start. A takeover moves it back to where it stood when the build began, so that it erases from the rows built meanwhile, too.
_Avoid_: Shredder, eraser, erasure job

**Revealed**:
What a personal value reads back as while its data subject's key exists: the value, naming its subject.
_Avoid_: Unmasked, unlocked

**Shredded**:
What a personal value reads back as after its data subject's erasure. It still names the subject.
_Avoid_: Masked, redacted, deleted, null

**Reveal Pass**:
The step every read of events goes through before anything folds or decides on them: it turns each personal value of a batch back into revealed or shredded, with the keys as they are when the batch is read.
_Avoid_: Decryption step, key cache

**Key Store**:
Where the key of each data subject is kept, and where a tombstone remains once that key is destroyed.
_Avoid_: Crypto engine, vault, key vault

### Consistency

**Query**:
A selection of events: all of them, or query items combined with OR.
_Avoid_: Filter, stream selector

**Query Item**:
One clause of a query: an event matches it when its type is one of the item's event types and it carries all of the item's tags.
_Avoid_: Criterion

**Append Condition**:
A query and a sequence position that make an append fail when any matching event exists after that position. Reading from the beginning is reading after the start position. The last attempt of a command appends without one, because nothing can be appended while it holds the store-wide lock.
_Avoid_: Expected version, precondition, lock

**Conflict**:
The failure of an append because its append condition matched events appended after the decision model was read. It says nothing about whether the command is allowed, so the command reads and decides again and its caller never sees the conflict. The last attempt holds the store-wide lock while it reads, decides and appends, so it can't conflict.
_Avoid_: Concurrency exception, optimistic lock failure, rejection

**Constraint**:
A declared invariant over the claims of a value that every command emitting those claims must keep: at most one holder per value, or at least one. A claim of a taken value, or a release that leaves a value without a holder, fails the command with the constraint's rejection. A constraint over a bare tag type has one global value.
_Avoid_: Unique index, rule, validation, policy

**Claim**:
An event's statement that a holder takes a value under a constraint, or, as a release, gives it up. A release may name only the holder, giving up every value it holds. A value with no declared release stays taken for good.
_Avoid_: Reservation, lock, lease

**Holder**:
The entity, named by a tag, that currently claims a value under a constraint. A value's holders are read in two rounds, because a release by holder carries only the holder's tag: first the claims and releases of the value, then the releases by the holders those name. The values a holder holds are found through the holder's tag on the claims.
_Avoid_: Owner, assignee

**Consistency Boundary**:
The set of events a decision depends on, defined per decision by its query rather than fixed in advance.
_Avoid_: Aggregate, stream

### Deciding and reading

**Command**:
A request to change the domain, which is either rejected or accepted with new events, possibly none, and a reply.
_Avoid_: Action, request, mutation

**Rejection**:
A named reason, from a command's closed set, for which the command refuses to change the domain.
_Avoid_: Error, failure, exception, validation error

**Rejection Group**:
The rejections that one check leads to, which every command that makes the check lists as one. It may hold further groups. A rejection that several groups of a command hold counts once.
_Avoid_: Error type, rejection set, rejection enum

**Reply**:
The value an accepted command answers its caller with, such as the id of the user it created or found.
_Avoid_: Return value, response, command result

**Projection**:
A fold that computes state from events, given as an initial state, a handler per event type it consumes, and the tag types it is kept by, or none. A **keyed projection** keeps one state per value of a valued tag type and is read for a key; a **global projection** keeps one state for the whole event store and is read as it is.
_Avoid_: Event interpreter, reducer, event handler, evolver

**Decision Model**:
A named, reusable selection of projections, of the holders of constraints' values and of other decision models, for given parameter values, whose transient state a command is decided against, or an automation or a job reacts with. It reads them in one or more read steps. Each projection in it is built only from the events its own query item selects, and from all of them.
_Avoid_: Aggregate, write model, state

**Read Step**:
The part of a decision model's reads that is keyed by the same thing: the first step's by the model's parameters, and each further one's by what the steps before it found. A step picks fields of that, through something optional and through each of several, and computes nothing. What it reads is optional, or kept by key, as what it is keyed by is. Every step reads the same state of the event store. A command's append condition holds what each of them read, while an automation or a job reads all of them unguarded.
_Avoid_: Round, stage, join, step (on its own, an automation's or a job's)

**Read Model**:
Durable state kept up to date by a projection, one row per combination of values of the tag types the projection is kept by, or a single row for a global projection, so the application can answer lookups and fetches by key. A row holds its key, the state, and the position of the last event folded into it, and an event is only folded into a row whose position is below its own. Every change to what its fingerprint covers makes a new version, which is built from the event store beside the current one and replaces it at the takeover. A version is current from then on, and is kept up as long as the application version that holds the store declares it.
_Avoid_: View, query model, materialized view

**Delivery**:
How a read model is kept up to date: **inline**, in the same commit as the append that writes its events, or **asynchronously**, afterwards, by catching up from its checkpoint. As the append writes the rows of an inline read model, a caller can read one of them as its command left it, whatever happened to it since. For an asynchronous one, the caller waits until the read model has caught up past the command, and reads the row as it is then.
_Avoid_: Lifecycle, mode, consistency level

**Checkpoint**:
The sequence position up to which a read model version, whatever its delivery, or the erasure runner has processed the event store, and up to which an automation has taken its events. What an automation took and isn't done with is kept beside its checkpoint, as an entry each. A job has none that means anything, as what it has to do is a list of rows. Each of the others has one, kept with why its runner last failed, and a changed declaration that makes a new version or erasure runner starts a new one. It moves only from where its writer expects it, so of two writers advancing it from the same checkpoint, one advances it and the other writes nothing. A runner's pause is kept with it as well.
_Avoid_: Offset, cursor (where a page ended), bookmark, subscription position

**Runner**:
Something that a store keeps going on its own: an asynchronous read model, the erasure runner and an automation, each of which processes the event store from its own checkpoint, and a job, which works off rows. All runners of a store run on the one node that holds its runner lock. A runner that finds nothing to do rests until an append wakes it, or something is due that it waits for. A failing runner records why and since when, backs off and tries again for good, never skipping the event it fails at. An automation or a job fails only if the store does, and sets aside an event or a row that fails. One whose port asks to be left alone pauses. The runners of a replaced application version stop.
_Avoid_: Worker, processor, subscription, consumer group

**Runner Lock**:
The lock that lets the node holding it run every runner. Each tenure has its own, so a takeover never waits for the one of the version before. It is held by the node's connection to the store: nothing renews it, and it is free once its holder stops the runners, closes its store or loses that connection. A node that stands by asks for it every few seconds.
_Avoid_: Leader election, mutex, lease, runner lease

**Store-Wide Lock**:
The lock that every append holds while it writes its events and folds them into the inline read models, so positions are commit order. The last attempt of a command takes it before it reads, so nothing it decides on changes before it appends. An import holds it from its first batch to its last. A rebuild holds it only to fold the events appended while it built. A takeover holds it from its first step to its last, and so does a migration, so each waits for the appends that run, and later ones wait for it. A build doesn't hold it. A catch-up needn't hold it: the fold-once rule keeps it from folding an event twice.
_Avoid_: Append lock, global lock, table lock

**Rebuild**:
Computing a read model version, or some of its rows, again from the event store.
_Avoid_: Replay, reprojection, reset

**Fingerprint**:
A hash by which a store notices that a declaration changed. A read model's covers what its rows depend on: its name, the tag types it is kept by, the event types it handles, its state schema, its initial state, and its lookups with their names and the columns they derive. A store refuses to start on a current version whose fingerprint differs from its declaration's, because that change needs a new version. An application version's covers all that its nodes have to agree on, and the start of one with another fingerprint takes the store over.
_Avoid_: Checksum, signature, schema hash

**Application Version**:
What the nodes that share a store have to agree on: the event types with their versions, schemas and taggings, the metadata, the read models with their fingerprints and deliveries, the names of the automations and of the jobs, what is erased, and the version of Grimm's own tables. A store tells two of them apart by a fingerprint, so nobody names a release. Two releases that only differ in commands, constraints or what automations and jobs do are one application version. What a projection's handlers compute can't be compared, so a change of it needs a new version of the read model, which makes another application version.
_Avoid_: Release (it may leave the application version as it is), code version, deployment, build

**Tenure**:
The time an application version holds a store, from its takeover to the next one's, numbered in order. Every write belongs to the tenure its store was opened in, and is refused once that ended. An application version that comes back, as after a rollback, begins a tenure of its own. A migration begins one as well, in which the new application version builds and that no node opens a store in, until its takeover begins the next.
_Avoid_: Term, epoch, generation, fencing token, lease

**Occupied Tenure**:
A tenure that a node still has a store open in, from when it opened the store until its runners stopped, its last command ended and the store is closed, or until its process or its connection is gone. If it connects again, as a node does that has runners, it occupies the tenure again. Once no node occupies it, the tenure is vacated. It only says whether anyone would be refused by a takeover: what the store lets a node write depends on the number of its tenure alone.
_Avoid_: Active tenure, live tenure, session, lease

**Build**:
What a new application version does before its takeover, beside the version that holds the store, which goes on as if nothing happened: it folds the events up to the head into every read model version that isn't current, and creates its indexes. One node at a time has the right to build, whatever its application version, and keeps it until its takeover. If it loses its connection, it asks for the right again, and goes on with what it built if that is still there. A build that no takeover follows is dropped, by the node that gave it up or by the next one that builds. After a migration, nobody else holds the store, and nobody serves until the build is done.
_Avoid_: Backfill, migration, warm-up, deploy (that is the whole of it, with the takeover)

**Prepared Store**:
A store that a node can open but hasn't yet, and that serves nobody so far. The node has built, or leaves that to the one of its application version that has the right to, so the application can report healthy and have the nodes of the version before stopped. If Grimm's own tables are outdated, nothing is built before it is opened. It takes over only from the tenure it was prepared beside. One that is released without having been opened leaves the store as it was.
_Avoid_: Standby, warm store, pending store, ready store

**Handover**:
The time between a node opening its prepared store and its takeover, or its migration if there is one. It waits for the tenure before to be vacated, and folds what is still appended in it into what it built. It ends after a limit, whoever still occupies that tenure then.
_Avoid_: Drain, grace period, failover, switch

**Outdated Tables**:
Grimm's own tables in a store, as an older release of Grimm left them, so the release that opens it has to migrate them first. The application version that holds the store may still use them. They are the tables that hold the events, the registry, the keys and what else a store keeps, never those of the read models.
_Avoid_: Old schema (a schema describes data), legacy tables, pending migration

**Migration**:
The one transaction that brings outdated tables to the form that a newer release of Grimm needs, and ends the tenure of the application version before. A node runs it once it opened its prepared store and the handover is over. If any of it fails, none of it happened. Once it commits, the version before is replaced, and no older release of Grimm opens the store again. Neither events nor read models are ever migrated: an upcaster reads an old event, and a new version of a read model is built.
_Avoid_: Upgrade, schema change, upcast, build

**Takeover**:
The one transaction in which an application version other than the one that holds the store begins the tenure that it serves in, after its build and the handover. It waits for the writes that run already, folds what was appended since the build, makes the declared read model versions current, drops those they replace and registers the runners. If any of it fails, or waits for too long, none of it happened. Once it commits, the version before is replaced: it writes nothing anymore, and its runners stop for good.
_Avoid_: Failover, promotion, migration, switch, cutover, handover (that comes before it)

**Automation**:
A declared reaction to the events that trigger it, as they occur, which calls a port, issues a command, or both. It is a runner that starts at the head when first registered: each of its steps takes the next event that triggers it, or one it set aside that is due again, reads its decision model, every read step of it, at the head without guarding it, and issues the command, skips the event, or drops the rejection the command ended in, if it lists it. Each step leads to a reaction. An event whose command ends in anything it doesn't drop, or whose port fails to answer, is set aside, and the automation goes on. It never gives up such an event, unless it declares for how long it tries one. The command's fresh identifiers are derived from the event's id, so an event handled again mints the same ones. It can be switched off, which keeps its checkpoint, what it set aside and its pause.
_Avoid_: Process step, processor, policy, saga, process manager

**Job**:
Declared work on the rows that a lookup of what is due finds in an inline read model, the most urgent first. Like an automation, it reads its decision model for a row without guarding it, may call a port, and issues a command, but it always issues one, as only an event can take the row off the list. It gives the lookup's filters their arguments, and the time is the runner's. It also declares how many attempts a row has, and the last command, which follows once all of them failed, without a call, and gives the row up. Either command has to change its row: an attempt that leaves it as it was failed. It has no checkpoint and no queue: what is open is what the lookup finds, also when the job is new, and each time, it takes the most urgent row that is due. A store only keeps what it knows of the rows that run or failed. It can be switched off like an automation. Each command's fresh identifiers are derived from the job, which of the two commands it is, the row's key and the position of the last event in the row, so an attempt made again mints the same ones, and a row that changed mints others. An automation is for what follows from an event at once, and a job for what has a priority or a due date, or what somebody wants to see waiting.
_Avoid_: Task, worker, queue, scheduled event, cron

**Reaction**:
What one step of an automation led to for one event, or one attempt of a job for one row: nothing triggered the automation or the job found no such row that is due, it skipped the event or the row, it called its port, its port didn't answer, or it issued its command, which was accepted, or ended in a rejection that it drops or doesn't. Every reaction after the port was called holds the request it made. Both the scenario runners and the store take this step the same way. Which reactions an automation or a job can reach follows from its declaration, at the level of names, and the step leads to no other. A job never only calls its port, and giving a row up neither calls one nor skips the row. A declared function that throws is a defect, not a reaction.
_Avoid_: Step result, outcome (what a scenario expects), result

**Concurrency Window**:
How many of the events that trigger an automation it handles at once, those it tries again included, which take turns with new ones, or how many rows a job works on at once, from the most urgent one on, and never on one row twice. A slow event or row holds up nothing but its own place in the window, and after a crash only what was in the window is handled again, each of it as one that failed. A window of one handles one event at a time, in their order as long as none fails.
_Avoid_: Parallelism, batch, prefetch

**Set Aside**:
What an automation does with an event that fails, and a job with a row: it tries it again after a pause that grows with each failure, for good or until it gives up, and goes on with the others meanwhile, so a later event or a less urgent row may be handled before it. Either fails if the port doesn't answer, other than by asking to be left alone, if the command ends in a rejection that isn't dropped, if a declared function throws, or if it met a crash, and never because the store failed. A row fails as well if it is as it was after the attempt, such as one that the job skipped. Its entry keeps what is set aside across restarts and deploys, until it succeeds or is given up, or its automation or job isn't declared anymore. An event is done with as well once it is skipped or its command's rejection is dropped. A row that an event changed isn't set aside anymore: it is another piece of work, and may be taken at once.
_Avoid_: Dead letter, parked, skipped (an event that needs nothing done), retry queue

**Give Up**:
What an automation does with an event that still fails once the time is over for which it declares that it tries one: the event is no longer set aside and never tried again, and only a signal says so. The time counts from the event's first attempt, not from when it was appended, and stands still while the automation pauses. Only a failure gives an event up, so each has one attempt at least. An automation that declares no time never gives up. A job gives a row up once it failed as often as the job declares: it issues its last command, without calling the port, and the row is given up once that was accepted. If it fails, it is tried again after the longest pause, for good, so unlike an event, a row is never given up without an event that says so.
_Avoid_: Expire, time out, discard, drop (a rejection), dead letter

**Pause**:
The time in which a runner starts nothing, neither an event nor a row, whether new or set aside, because its port asked to be left alone. It lasts until the time the port named, or otherwise a minute, and twice as long each time the port asks again after one, up to half an hour. An answer starts that over. Calls that are refused at once count as one. It is kept with the checkpoint, so it outlasts a restart or a deploy, and every node sees it, along with since when the port has asked for it without an answer in between. The time that an event or a row which is set aside waits before it is tried again is a pause as well, of that one alone.
_Avoid_: Rate limit (the provider's, which may be why), throttle, circuit breaker, backoff (of a runner that failed)

**Attempt**:
One time that an automation handles an event, or a job a row, to its end, which either succeeds or fails, and decides anew what to do by what is so by then. A crash ends it as a failure. One that a deploy, a runner that stops or a failing store cut off says nothing about the event or the row, so it isn't counted, and neither is one whose port asked to be left alone. A command has attempts as well, each of which reads and decides anew after a conflict.
_Avoid_: Delivery, execution, run

**Entry**:
What a store keeps of an event or a row that a runner took and isn't done with: how often it failed, since when, and when it may be tried again, and whether an attempt at it runs, and on which node. An event has one from the moment its automation's checkpoint moves past it until it is handled or given up. A row has one from the moment its job starts it until the job's command is accepted, and what waits for its first attempt has none. It says at which position the row was taken, so it says nothing of a row that an event changed since. It holds identifiers, times and the class of the last error, and never data.
_Avoid_: Task, message, queue item, reservation

**Crash**:
The end of a node that leaves an attempt without an end: its process died or was killed, or it lost the store for good while it handled an event or worked on a row. Whichever node comes next finds that the attempt began and never ended, and counts it as a failed one, as that event or row may be what brought the process down. A node that stops in good order takes back what it cut off, so a deploy is no crash. Work that an application version still does as another one takes the store over by force counts as crashed.
_Avoid_: Cut off (in good order, which counts nothing), stop, shutdown, replaced (an application version)

**Port**:
A declared external system that an automation or a job calls, given by the shape of its requests and its responses. The application supplies what answers it. Instead of answering, a port can ask to be left alone, until a time or for a while, and whatever calls it pauses.
_Avoid_: Algebra, adapter, integration, external service

**Lookup**:
A named read of a read model, declared as a `val` of the read model's object and named after it, so renaming the `val` changes the read model's fingerprint. It declares its parts, filters that must all hold and any number of orderings, and whether it answers with one row, every row, pages of rows, or counts. Each part reads a path into the state, which the store keeps beside every row as a derived column. A filter can be declared optional: a caller may leave it out, and the lookup then answers as if it were declared without it. A filter that orders as well, such as nearness, can't be. Rows come in the order of the first ordering's value, rows without one last. Each further ordering decides between the rows that tie in those before it, and their keys decide last, in the direction of the last ordering, or ascending without one. Two rows found by a lookup that answers with one row are a defect. A lookup that answers with counts takes filters only. For each element of a set in the state, it says how many of the matching rows hold it and, if asked, the highest value among those, compared as an ordering does. An element that none of them holds is missing. The rows any lookup matches can also be counted as a whole without reading their states, whatever it answers with, and there two rows are simply two. They can be counted for several arguments at once, all as of one moment. A store also answers with the keys of these rows alone, in the lookup's order. A lookup of what is due is one of its own type, whose rows wait to be worked on: it takes a time after its filters' arguments and answers with pages of the rows that are due by then, the most urgent first. For such a lookup, a store also answers with the backlog.
_Avoid_: Query (that selects events), finder, search

**Lookup Kind**:
A filter, an ordering, or both, such as equality, range, membership, beginnings or nearness, from the closed set Grimm ships with the same behavior in every store. A range or an ordering compares scalars only: text code point by code point, numbers of at most 1000 significant digits by value, booleans, and date-times chronologically to the microsecond. Beginnings find the rows whose collection holds, for each text of the argument, one that it begins. They compare the first 128 characters of each text code point by code point and know no language, so which words a row holds is up to the application, and an argument without a text narrows nothing, as if the filter were left out. A lookup can also leave rows out: containing none finds the rows whose collection holds no element of the argument, those without a collection among them, and no index serves it, so it is tested on the rows that another part finds. Nearness is a filter and an ordering at once, and takes no other ordering beside it: it finds the points within a circle, nearest first, along a sphere of the Earth's mean radius, measured alike in every store to the last bit. Overlap finds the spans of time that overlap bounds. Due is a filter and an ordering at once as well, always the last one, over an instant that every row has: it finds the rows whose instant isn't later than the given time, and between the rows that tie in every other ordering, the one that has been due the longest comes first.
_Avoid_: Operator, index type, query type

**Backlog**:
How much a lookup of what is due leaves to do at a given time, among the rows its filters match: how many are due and since when the first of them is, and how many are due later and when the next one is. It is as of one moment, and read from the rows, as there is no queue beside them.
_Avoid_: Queue, pending count, lag

**Cursor**:
Where a page of a paged lookup ended: the value of each ordering, or that there is none, and the key of the page's last row, which the next page starts past. For nearness, the value is the row's point, whose distance the next page starts past. Opaque to the application, which hands it out as text and reads it back.
_Avoid_: Page token, offset, checkpoint

### Operation

**Signal**:
A typed report of something that happened while the store started, served or ran, such as a runner stopping or pausing, or an automation dropping an event, setting it aside or giving it up. It belongs to operation, not to the event model.
_Avoid_: Log event, notification, hook, alert

**Status**:
What a store's runners are doing, as every node reads it from the store: the head, the node that holds the runner lock, and of each runner whether it runs, backs off and since when, pauses and since and until when, or is switched off. Of one that processes events, it shows the checkpoint and how long the oldest event has waited that it hasn't tried yet. Of a job, it shows the backlog as the job would take it: without the rows that it works on, and without those that wait for their next attempt. Of an automation and a job, it shows which events or rows are being attempted, which ones were on a node that is gone, and which are set aside. Of those, it lists the few that failed most and counts the others. Of each that failed, it says since when. Every time it gives is one on the wall, so what a runner paused or was switched off for is part of the time that passed. The rows that a job gives up are apart from those that it tries again. It names a row by its key, and holds no state and no event data.
_Avoid_: Health, metrics, lag report

### The whole

**Event Model**:
The complete declaration of one bounded context (its events, tags, commands, decision models, read models, automations, jobs and constraints, and every edge between them) as one value that every store and runner interprets. Unlike an Event Modeling blueprint, it has no screens and no timeline.
_Avoid_: Domain declaration, schema, blueprint

**Scenario**:
One example of the domain's behavior, written as data and tied to exactly one command, automation, job, read model or event type: given these events (or stored data), when this happens, then this is the outcome. One of a job names a row by its key, and a time, and expects what an attempt at it leads to, or giving it up. It holds a command's input and reply as JSON, so only a command that is given the schemas of both has scenarios.
_Avoid_: Test case, specification, fixture

**Port Table**:
What answers the port that an automation or a job calls in a scenario: each request it may make, with the response to answer it with, matched as JSON. A request it doesn't answer is an unanswered reaction, as a port that raises is, whether that fails the event or the row, or asks to be left alone.
_Avoid_: Stub, mock, fake
