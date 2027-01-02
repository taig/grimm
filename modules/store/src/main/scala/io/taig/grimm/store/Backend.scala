package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.taig.grimm.CodePoints
import io.taig.grimm.Comparison
import io.taig.grimm.Delivery
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel

import java.time.Duration
import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** The port a store's backend implements, storage only (ADR 0032): events as JSON, in one total order, the rows of the
  * read models it is built with, every read model version stored with its fingerprint, the registry of every
  * checkpoint, each read model version's among them (ADR 0031), the entries of what runners started and haven't done
  * yet (ADR 0065), the [[Tagging]] of every event type (ADR 0048), the tenure of the application version that holds the
  * store, and transactions over them. Everything it writes, it writes in a transaction, so the store can refuse a write
  * by the tenure it reads there (ADR 0056). Beside them is what its nodes hold for each other to see, the runner lock
  * among it, which is gone with the node and never written (ADR 0058, ADR 0066). It folds nothing and reveals nothing:
  * the store does both, over its transactions. It never receives text or a number that no store holds, in an event, a
  * row, a key, a query or a lookup's argument (ADR 0037), nor a tag's value, a key or a number to compare that is
  * longer than [[Limits]] says (ADR 0039): the store refuses those, so that every backend answers alike. A text or JSON
  * to compare has any length. Nor does it receive a time finer than a microsecond (ADR 0038), or an event recorded
  * before the year 1 or after the year 9999 (ADR 0044). The events and rows it receives are in their [[NormalForm]],
  * and it gives them back in it (ADR 0040). So is each value a lookup compares, but for date-times, spans and points,
  * which have forms of their own.
  *
  * What it is asked for may take its time to end once it is canceled, as a statement that was sent can't be taken back.
  * It does nothing more then but end what it does already, and the store doesn't wait for that for long ([[Patience]]).
  *
  * Only an [[appending]] transaction can insert events, and it holds the store-wide lock, so positions are commit
  * order: once [[head]] returns `p`, no event at or below `p` ever appears.
  */
trait Backend[F[_]]:
  /** The position of the last event appended, or [[Position.start]] while there is none. */
  def head: F[Position]

  /** Runs `body` against a transaction and commits everything it did, or nothing if it fails: all of it is seen by
    * others at once, or none of it. It needn't hold the store-wide lock, as a catch-up needn't, and it can't insert
    * events, but two transactions that [[Backend.Transaction.move]] one checkpoint take turns.
    */
  def transaction[A](body: Backend.Transaction[F] => F[A]): F[A]

  /** Runs `body` against a transaction, as [[transaction]] does, while it holds the store-wide lock, so its transaction
    * alone can insert events, and positions are commit order. A lock that isn't free in time is a
    * [[Defect.LockTimeout]] raised in `F`.
    */
  def appending[A](body: Backend.Appending[F] => F[A]): F[A]

  /** Waits until no [[appending]] transaction runs, however long that takes, as an import may take long. It holds none
    * up, and can be cancelled.
    */
  def idle: F[Unit]

  /** Runs `body` against a transaction, as [[transaction]] does, that can begin a tenure (ADR 0056) and migrate the
    * tables that this backend keeps of its own (ADR 0059). It waits until no [[appending]] transaction runs, and no
    * other one that read its [[Backend.Transaction.tenure]], and those that start meanwhile wait for it. So it waits
    * for nothing for long: a transaction may never end, such as that of a process that froze. If one doesn't in time,
    * or if anything else isn't free that `body` needs, it fails as a [[Defect.LockTimeout]].
    */
  def takingOver[A](body: Backend.TakingOver[F] => F[A]): F[A]

  /** This node, of the application version `version`, as it shows itself to the other nodes of the store, for as long
    * as the resource is in use, or until it dies, however it does. Whatever it holds is given up then. They know it by
    * `id`, which no other node has.
    */
  def node(id: UUID, version: Fingerprint): Resource[F, Backend.Node[F]]

  /** Whether any node [[Backend.Node.occupy]]s the tenure numbered `tenure`. It holds no node up, not even for a
    * moment.
    */
  def occupied(tenure: TenureNumber): F[Boolean]

  /** Waits until no node occupies the tenure numbered `tenure`, which can be cancelled. A node that does so meanwhile
    * doesn't wait for this.
    */
  def vacated(tenure: TenureNumber): F[Unit]

  /** The version of the tables this backend keeps of its own, which two nodes that share a store have to agree on. */
  def format: Int

  /** Whether the tables this backend keeps of its own are those of an older release, which [[TakingOver.migrate]]
    * brings to this one's [[format]]. It finds none in a new store and creates its own there, so that one never is.
    *
    * While they are, the version that holds the store may still use them, and this release can't tell what is in them.
    * So nothing else may be asked for until they are migrated, but for the [[tenure]] and whether it is [[occupied]] or
    * [[vacated]], a [[node]], and what [[takingOver]] offers, which has to migrate them first (ADR 0059).
    */
  def outdated: F[Boolean]

  /** The tenure that holds the store, or none if no application version took it over yet, as a [[transaction]] reads
    * it, and as well if the tables are [[outdated]].
    */
  def tenure: F[Option[Backend.Tenure]]

  /** The events `query` selects whose positions are after `after` and at most `upTo`, in position order, as they are
    * stored: their personal values encrypted. Read up to a head, it returns the same events every time.
    */
  def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent]

  /** The rows of the read model `id` at `keys`, each one printed value per kept-by tag type: those an event was folded
    * into, each once, however often its key is given, in no particular order. All of them are as of one moment, however
    * many keys there are: what one commit changed is in all of them, or in none.
    */
  def rows(id: ReadModel.Id, keys: List[List[String]]): F[List[Backend.Row]]

  /** The rows that the lookup of `search` matches with its arguments, in the lookup's order: at most `limit` of them,
    * and only those past `after` in that order.
    *
    * Every row matches a filter that is left out, one whose column holds no value included. Otherwise, a row matches a
    * filter by its derived column for the filter's path, and a row whose column holds no value matches no argument, but
    * for one of a [[io.taig.grimm.Lookup.Kind.ContainsNone]]:
    *
    *   - [[io.taig.grimm.Lookup.Kind.Equal]]: the column holds a value equal to the argument as JSON
    *   - [[io.taig.grimm.Lookup.Kind.Range]]: the column's scalar lies within the argument's bounds, `{"lower":
    *     {"value": …, "inclusive": …} | null, "upper": … | null}`, compared by [[Comparison.values]]
    *   - [[io.taig.grimm.Lookup.Kind.Contains]]: the column holds an array with an element equal to the argument
    *   - [[io.taig.grimm.Lookup.Kind.ContainsNone]]: the column holds an array without any element equal to one of the
    *     argument, an array of at least one, or it holds no value
    *   - [[io.taig.grimm.Lookup.Kind.StartsWith]]: each text of the argument, an array of at least one, begins one of
    *     the texts in the column's array, code point by code point. Both arrays hold what [[Limits.beginnings]] leaves
    *     of texts: each once, none empty and none longer than an index holds
    *   - [[io.taig.grimm.Lookup.Kind.Near]]: the column's point, `[x, y, z]`, lies within the argument, `{"center": [x,
    *     y, z], "within": …, "margin": …}`: its [[Sphere.chord]] from the center is at most `within`. Every point
    *     within differs from the center by at most `margin` in each coordinate, which an index may use to narrow the
    *     rows down before it computes a chord
    *   - [[io.taig.grimm.Lookup.Kind.Overlaps]]: the column's span, `{"start": …, "end": …}`, which starts before it
    *     ends, overlaps the argument's bounds, `{"lower": {"value": …, "inclusive": …} | null, "upper": … | null}`: it
    *     starts before the upper bound, or at it if that is inclusive, and ends after the lower bound. Bounds that hold
    *     no instant are always written with two equal, exclusive values, and overlap nothing
    *   - [[io.taig.grimm.Lookup.Kind.Due]]: the column's date-time isn't later than the argument, by
    *     [[Comparison.values]]
    *
    * Rows come in the order of the first ordering's column by [[Comparison.values]], ascending or descending, rows
    * without a value last. Those that tie in it, as rows without a value do, come in the order of the next ordering,
    * and those that tie in every ordering by their keys by [[Backend.keys]], in the direction of the last ordering. A
    * nearness part, which is a filter and the one ordering at once, orders by the [[Sphere.chord]] between each row's
    * point and its argument's center, nearest first, then by the keys ascending. A part for what is due, which is a
    * filter as well, is the last ordering, and an ascending one. Without an ordering, rows come in the ascending order
    * of their keys.
    *
    * A row comes past `after` if it comes after a row whose value in every ordering is `after`'s and whose key is
    * `after`'s: for a nearness ordering, `after`'s value is a point, `[x, y, z]`, whose chord from the center the row's
    * is compared with.
    */
  def lookup(search: Backend.Search, after: Option[Backend.After], limit: Option[Int]): F[List[Backend.Row]]

  /** The keys of the rows that [[lookup]] answers the same `search` with, past no cursor and without a limit, in the
    * same order, each one printed value per kept-by tag type.
    */
  def keys(search: Backend.Search): F[List[List[String]]]

  /** How many rows of the read model `id` its lookup named `lookup` matches with each of `arguments`, in their order:
    * as many as [[lookup]] answers with, given the same arguments, past no cursor and without a limit. All of them are
    * as of one moment, however many there are.
    */
  def count(id: ReadModel.Id, lookup: String, arguments: List[List[Option[Json]]]): F[List[Long]]

  /** How many of the rows that [[lookup]] finds by `search`, which are those [[count]] counts, hold each element of the
    * arrays in the column that the lookup counts by, in no particular order. An element that none of them holds isn't
    * there, and a row whose column holds no value holds none. Elements are the same if they are equal as JSON, as for
    * [[io.taig.grimm.Lookup.Kind.Contains]], and a row counts once for an element that its array repeats.
    */
  def countPer(search: Backend.Search): F[List[Backend.Counted]]

  /** The rows that the lookup of `search`, which is one of what is due, matches with every one of its arguments but the
    * time in them: how many are due by that time, which are those [[count]] counts, how many later, and when the first
    * of either is due. All of it is as of one moment.
    */
  def backlog(search: Backend.Search): F[Backlog]

  /** Every read model version stored, declared or not, in no particular order. */
  def versions: F[List[Backend.Version]]

  /** Every registration in the registry, by the runner it registers: its checkpoint, why its runner failed, if it got
    * nothing done since, and its pause, if it has one.
    */
  def registry: F[Map[RunnerId, Backend.Registration]]

  /** What the runner `runner` may start `at` a time of the rows that [[lookup]] finds by `search`, past no cursor: at
    * most `limit` of them, in the same order, each with the entry that the runner has of it, if it has one. It leaves
    * out a row whose entry isn't due by then, unless that is of the row at another position, and so says nothing of the
    * row as it is. All of it is as of one moment.
    */
  def startable(search: Backend.Search, runner: RunnerId, at: Instant, limit: Int): F[List[Backend.Startable]]

  /** The entries of `runner`, at most `limit` of them, those due earliest first, and of events that are due at once the
    * one at the earliest position. Rows that are due at once come in any order. Which of them are due already is up to
    * the store, as nothing behind this port reads a clock (ADR 0030).
    */
  def entries(runner: RunnerId, limit: Option[Int]): F[List[Backend.Entry]]

  /** The entries of `runner`, as its status shows them: every one but those that failed and wait, of which it is at
    * most `limit`, which is one at least, as [[Backend.Attempts]] says. All of it is as of one moment.
    */
  def attempts(runner: RunnerId, limit: Int): F[Backend.Attempts]

  /** What the job `runner` has to do `at` a time of the rows that the lookup of `search`, which is one of what is due,
    * matches with every one of its arguments but the time in them, which is `at` as well.
    *
    * An entry counts as long as its row is one of those and at the position that the entry says, and is as good as not
    * there otherwise. Those of rows that are [[Backend.Entry.exhausted]] after `attempts` are told apart from the
    * others. Either are told as [[Backend.attempts]] tells the entries of a runner, with at most `limit` each of those
    * that failed and wait. The backlog is what [[backlog]] says, but for each row that has an entry with a start, or
    * one that isn't due by `at`. So it has as many rows due as [[startable]] finds, but for those with a start.
    *
    * All of it is as of one moment.
    */
  def workload(
      search: Backend.Search,
      runner: RunnerId,
      attempts: Int,
      at: Instant,
      limit: Int
  ): F[Backend.Workload]

  /** Every event type whose tagging was [[Backend.Transaction.record]]ed, declared or not, in no particular order, and
    * whether the store holds an event of it. All of it is as of one moment, so where it finds an event, it finds the
    * tagging that was recorded before that event was appended, too.
    */
  def eventTypes: F[List[Backend.EventType]]

  /** The [[Backend.Node.id]] of the node that holds the [[Backend.Node.runnerLock]] of the tenure that holds the store,
    * or none if no node does. One that is gone holds it no longer.
    */
  def runnerLockHolder: F[Option[UUID]]

object Backend:
  /** The failure of an append because its append condition matched events appended after the decision model was read:
    * [[Appending.insert]] found an event its condition selects, so it inserted nothing.
    */
  case object Conflict

  type Conflict = Conflict.type

  /** Which node has the right to build, as another one, or the same, finds it. */
  enum Builder:
    /** The node that asks. */
    case Self

    /** Another node of its application version. */
    case Sibling

    /** A node of another application version. */
    case Other

  /** What a node of the store holds beside its transactions, over as many of them as it takes, for the other nodes to
    * see (ADR 0058), and how it hears of what any of them [[appended]]. It is there to save work and to tell when to go
    * on. A node that is cut off from the store loses all of it, and may notice late, so nothing that keeps the store's
    * data right depends on it. Once it asks for something again, it is connected again. It occupies its tenure then as
    * before, and has to ask for anything else.
    */
  trait Node[F[_]]:
    /** What the other nodes know this one by. */
    def id: UUID

    /** Asks for the right to build read model versions beside the application version that holds the store, which one
      * node has at a time (ADR 0057), and answers who has it now. That is this node if no other one had it, whether it
      * took it just now or had it before.
      */
    def takeBuild: F[Builder]

    /** Asks for the right to build, as [[takeBuild]] does, again and again until who has it is `accepted`. It can be
      * cancelled, and holds up no other node that asks.
      */
    def awaitBuild(accepted: Builder => Boolean): F[Builder]

    /** Gives the right to build up, if this node has it. */
    def endBuild: F[Unit]

    /** Occupies the tenure numbered `tenure`, beside every other node that does, for as long as this node lasts: it has
      * a store open that was opened in it, and may still be writing.
      */
    def occupy(tenure: TenureNumber): F[Unit]

    /** Asks for the runner lock of the tenure numbered `tenure`, and holds it while the resource is in use, if nobody
      * else does: one node at a time runs the runners of a tenure (ADR 0066). None if anybody holds it, be it another
      * resource of this node. It waits for nobody, and nothing has to be done to keep the lock.
      *
      * Another node is given it as soon as this one gives it up or is gone. The locks of two tenures have nothing to do
      * with each other, so a new application version never waits for the lock of the one before.
      */
    def runnerLock(tenure: TenureNumber): Resource[F, Option[RunnerLock[F]]]

    /** Says each time that something may have been appended, by this node, another one or an import (ADR 0067). It is a
      * hint and doesn't say what: several appends may be said as one, and something may be said although nothing was
      * appended. But whatever is appended is said once it is committed, so whoever reads the head then finds it.
      *
      * It says so at first as well, once it would miss nothing that is appended from there on, as it may have missed
      * what was before. It ends once this node is cut off from the store. Used again, it connects again, or fails if it
      * can't.
      */
    def appended: Stream[F, Unit]

  /** The runner lock of a tenure, as the node has it that holds it.
    *
    * @param lost
    *   ends once the node lost the lock, which another one may hold by then, although it didn't give it up: it is cut
    *   off from the store, or gone. To hold it again, it has to ask for it again
    */
  final case class RunnerLock[F[_]](lost: F[Unit])

  /** What a transaction offers: storage, and nothing that decides (ADR 0032). Everything it reads includes what it
    * wrote before, and nothing it does is seen by others until it commits.
    */
  trait Transaction[F[_]]:
    /** The tenure that holds the store, or none if no application version took it over yet. It stays as it is until
      * this transaction ends, as [[Backend.takingOver]] waits for it.
      */
    def tenure: F[Option[Tenure]]

    /** The position of the last event, or [[Position.start]] while there is none. */
    def head: F[Position]

    /** The events `query` selects whose positions are after `after` and at most `upTo`, in position order, at most
      * `limit` of them, as they are stored: their personal values encrypted.
      */
    def events(query: Query, after: Position, upTo: Position, limit: Option[Int]): F[List[StoredEvent]]

    /** The rows that `selections` select, of each read model's version at the keys beside it, those that exist, as
      * [[Backend.rows]] answers them. They come by their read model's id, which has no entry if none of its rows exist.
      * Each read model is given once, and one may have no keys.
      */
    def rows(selections: NonEmptyList[(ReadModel, List[List[String]])]): F[Map[io.taig.grimm.ReadModel.Id, List[Row]]]

    /** Upserts `rows` of `readModel`'s version, each only over a stored row whose position is below its own (the
      * fold-once rule), unless they `overwrite` what is stored.
      */
    def write(readModel: ReadModel, rows: List[Folded], overwrite: Boolean): F[Unit]

    /** Upserts the rows that several read models `folded`, those of each one's version beside it, keeping the fold-once
      * rule as [[write]] does, and moves the checkpoint of every one of these versions to `to`, unless it is past it
      * already. Each read model is given once, and one that folded into no row only has its checkpoint moved.
      */
    def advance(folded: NonEmptyList[(ReadModel, List[Folded])], to: Position): F[Unit]

    /** Moves the checkpoint of `readModel`'s version from `from` to `to` and clears its failure: true if it moved.
      * False, writing nothing, if the checkpoint isn't `from` or the version isn't registered. Two transactions that
      * move one version's checkpoint take turns: the second waits for the first to commit, and then finds it moved.
      */
    def move(readModel: ReadModel, from: Position, to: Position): F[Boolean]

    /** Records the tagging of each event type in `taggings`, by its name, in place of the one recorded before. Every
      * other event type keeps its own.
      */
    def record(taggings: Map[String, Tagging]): F[Unit]

    /** Stores `readModel`'s version with its fingerprint, without rows and not current, and inserts its registration in
      * the [[registry]] at the start, in one step, unless the version is stored already. If the application's own
      * objects depend on what it would replace once it is made current, that is refused as a [[Defect.InUse]] now
      * already, before anything is built.
      */
    def register(readModel: Backend.ReadModel): F[Unit]

    /** Writes `next` as the registration of the runner `id`, or deletes it if `next` is none, only if it is `from`, or,
      * if `from` is none, only if `id` has no registration: true if it wrote. Otherwise another writer changed the
      * registration, registered the runner or deleted it, and this writes nothing. It compares all of a registration,
      * so of two swaps from the same one, the second writes nothing and can't undo the first.
      *
      * A read model version's checkpoint moves only together with its rows: a swap on its id that would insert or
      * delete its registration, or move its checkpoint, is refused as [[Backend.unswappable]] says.
      */
    def swap(id: RunnerId, from: Option[Backend.Registration], next: Option[Backend.Registration]): F[Boolean]

    /** Writes `entry` of `runner`, only if that has no entry of its key: true if it wrote. Otherwise another node wrote
      * one, and this writes nothing.
      */
    def writeEntry(runner: RunnerId, entry: Entry): F[Boolean]

    /** Writes `next`, an entry of the same key, in place of `runner`'s entry `from`, or deletes that one if `next` is
      * none, only if the stored entry is `from`: true if it wrote. Otherwise another node changed the entry or is done
      * with it, and this writes nothing. It compares all of an entry, as [[swap]] does all of a registration.
      */
    def swapEntry(runner: RunnerId, from: Entry, next: Option[Entry]): F[Boolean]

    /** Deletes the entry of `runner` of what was `taken`, whatever else it says: true if there was one. Otherwise
      * another node is done with it already, or the entry is of the row as it is by now, at another position.
      */
    def deleteEntry(runner: RunnerId, taken: Entry.Taken): F[Boolean]

    /** Deletes every entry of `runner`. */
    def deleteEntries(runner: RunnerId): F[Unit]

    /** Creates the indexes that the lookups of `readModel`'s version need, unless they exist. Its version is
      * [[register]]ed, and answers its lookups without them as well.
      */
    def index(readModel: Backend.ReadModel): F[Unit]

    /** Drops the read model version `id` with its rows and its registration, if it is stored and isn't current. */
    def discard(id: io.taig.grimm.ReadModel.Id): F[Unit]

  /** A transaction that holds the store-wide lock, which alone can insert events. */
  trait Appending[F[_]] extends Transaction[F]:
    /** Every registration in the registry, as [[Backend.registry]] answers them, which stays as it is until this
      * transaction ends: what others insert, change or delete meanwhile waits for it.
      */
    def registry: F[Map[RunnerId, Registration]]

    /** Inserts `events` in order, after every event stored, and returns them at their positions, unless `condition`
      * selects an event: then it inserts nothing and returns [[Backend.Conflict]]. Without a condition, it always
      * inserts. Both see the events this transaction inserted before. An id that is stored already, or that occurs
      * twice in `events`, is a [[Defect.DuplicateId]] raised in `F`, and nothing is inserted.
      */
    def insert(
        events: NonEmptyList[NewEvent],
        condition: Option[AppendCondition]
    ): F[Either[Conflict, NonEmptyList[StoredEvent]]]

  /** A transaction that no other one runs beside, as [[Backend.takingOver]] says, so what it reads is what the tenure
    * it begins starts from.
    */
  trait TakingOver[F[_]] extends Transaction[F]:
    /** Brings the tables that this backend keeps of its own to its [[Backend.format]], if they are
      * [[Backend.outdated]]. Everything else that this transaction offers needs that done, but for the [[tenure]].
      */
    def migrate: F[Unit]

    /** Every read model version stored, as [[Backend.versions]] answers them. */
    def versions: F[List[Version]]

    /** Every event type whose tagging was recorded, as [[Backend.eventTypes]] answers them. */
    def eventTypes: F[List[EventType]]

    /** Every registration in the registry, as [[Backend.registry]] answers them. */
    def registry: F[Map[RunnerId, Registration]]

    /** Makes `readModel`'s version the current one of its name, so the read model's view shows it, and drops every
      * other stored version of that name with its registration. Its version is [[Transaction.register]]ed. What the
      * application's own objects depend on is never replaced or dropped, but refused as a [[Defect.InUse]].
      */
    def replace(readModel: Backend.ReadModel): F[Unit]

    /** Marks the current versions of `readModels` as [[Version.maintained]], and every other version stored as not. */
    def maintain(readModels: List[Backend.ReadModel]): F[Unit]

    /** Begins the tenure of the application version `version` and returns it. Its number is one above that of the
      * tenure it ends, or 1 if there was none.
      */
    def begin(version: Fingerprint): F[Tenure]

  /** How a store builds what it is acquired over: its `keys`, which its personal values are encrypted under, and its
    * backend, opened with the read models it keeps, derived once from the event model by the store. A store acquires
    * its key store first and reveals what it folds itself, so every key read goes through the key store, never through
    * the backend's connections (ADR 0005).
    */
  final class Factory[F[_]](
      val keys: Resource[F, KeyStore[F]],
      val open: List[ReadModel] => Resource[F, Backend[F]]
  ):
    /** This factory, its backends changed by `change`. */
    def map(change: Backend[F] => Backend[F]): Factory[F] = Factory(keys, open.andThen(_.map(change)))

    /** The backend alone, keeping no read models. */
    val backend: Resource[F, Backend[F]] = open(Nil)

  /** Why stepping a row with an event failed, as `reason` says, and what was thrown, if anything was. */
  final case class Unstepped(reason: String, cause: Option[Throwable] = None)

  /** A row's state after an event was folded into it: the `state` that every read of the row answers, the `json` it is
    * stored as, and its derived `columns`.
    */
  final private[grimm] case class Stepped[S](state: S, json: Json, columns: Map[List[String], Json])

  /** How a read model steps its rows, whose states are `S`s, which only the store that derives it from the declaration
    * knows.
    */
  private[grimm] trait Stepping[S]:
    /** The state of a row stored as `json`. */
    def read(json: Json): Either[Unstepped, S]

    /** Folds `event` into the row at `key`, whose state is `state`, or the initial one if there is no row yet. */
    def step(state: Option[S], event: StoredEvent, key: List[String]): Either[Unstepped, Stepped[S]]

  /** A read model version as a backend stores it. Its checkpoint is its registration in the registry.
    *
    * @param current
    *   whether it is the one of its name that the read model's view shows, which at most one version is. One that isn't
    *   is being built, or its build was given up
    * @param maintained
    *   whether the application version that holds the store declares it, so its events are folded into it and the
    *   erasure runner reaches its rows. A current version that isn't stays as it was when it was last declared
    */
  final case class Version(
      id: io.taig.grimm.ReadModel.Id,
      fingerprint: Fingerprint,
      current: Boolean,
      maintained: Boolean
  )

  /** An event type as a backend stores it: the `tagging` recorded for it last, and whether the store `holds` an event
    * of it.
    */
  final case class EventType(name: String, tagging: Tagging, holds: Boolean)

  /** The time an application version holds a store, from its takeover to the next one's. Tenures are numbered in the
    * order they began, and `version` is the [[Fingerprint]] of the application version. An application version that
    * comes back, as after a rollback, gets a tenure of its own (ADR 0056). So does one that migrated the tables, under
    * another fingerprint, until it has built its read models (ADR 0059).
    */
  final case class Tenure(number: TenureNumber, version: Fingerprint)

  /** A runner as the registry stores it, or a read model version, inline ones included: the `checkpoint` up to which it
    * processed the event store, why its runner failed, if it got nothing done since, its `pause`, if its port asked to
    * be left alone and hasn't answered since, and how long it `pausedFor` in all, `pause` included up to its end.
    */
  final case class Registration(
      checkpoint: Position,
      failure: Option[Failure],
      pause: Option[Pause] = None,
      pausedFor: Duration = Duration.ZERO
  ):
    /** The moment that it is for the runner `at` a time. Of a pause that lasts by then, only what is over counts. */
    def moment(at: Instant): Moment =
      val left = pause.filter(_.lasts(at)).fold(Duration.ZERO)(pause => Duration.between(at, pause.until))
      Moment(at, pausedFor.minus(left))

  /** When something of a runner happened: the time on the wall it was `at`, by the clock of the node that ran the
    * runner, and how long the runner had `paused` in all by then (ADR 0075).
    */
  final case class Moment(at: Instant, paused: Duration):
    /** How long the runner didn't pause from this moment until `later`, or nothing if that came first, as with the
      * clocks of two nodes it may.
      */
    def activeUntil(later: Moment): FiniteDuration = Time.between(at, later.at.minus(later.paused.minus(paused)))

  /** That a runner's port asked to be left alone `until` a time, before which the runner starts nothing (ADR 0069). It
    * stays once that time is over, until the port answers.
    *
    * @param since
    *   when the port asked for it first, without an answer since then, or when it last answered a call from before this
    *   pause, which doesn't end it (ADR 0075)
    * @param refusals
    *   how often in a row the port asked for it, this time included. Calls that ran at once count as one
    */
  final case class Pause(since: Instant, until: Instant, refusals: Int):
    /** Whether it isn't over yet `at` a time. */
    def lasts(at: Instant): scala.Boolean = until.isAfter(at)

    /** Whether `other` is this very pause, whatever the port answered since. */
    def is(other: Pause): scala.Boolean = until == other.until && refusals == other.refusals

  /** Something a runner took and isn't done with (ADR 0065): it is being handled, whatever handled it was cut off or
    * crashed, or it failed and waits. It holds identifiers and times only, never data.
    *
    * @param taken
    *   what it is. An entry says nothing of a row that is at another position by now (ADR 0071)
    * @param due
    *   when it may be tried again. Something that never failed is due since it was taken
    * @param failure
    *   how it failed so far, if it did
    * @param start
    *   the attempt that began last, if nobody noted yet how it ended. It runs, or its node died with it (ADR 0070)
    */
  final case class Entry(
      taken: Entry.Taken,
      due: Instant,
      failure: Option[Entry.Failure],
      start: Option[Entry.Start]
  ):
    /** What the runner has one entry of at most. */
    val key: Entry.Key = Entry.Key.of(taken)

    /** Whether it failed and nothing tries it, be it due or not. */
    val waits: Boolean = failure.isDefined && start.isEmpty

    /** Whether it failed as often as a job that makes so many `attempts` tries a row, and so is to be given up. */
    def exhausted(attempts: Int): Boolean = failure.exists(_.times >= attempts)

  object Entry:
    /** What a runner took. */
    enum Taken:
      /** The position of the event, or of the last one in the row. */
      def position: Position

      /** The event at `position`. */
      case Event(position: Position)

      /** The row at `key`, one printed value per tag type that its read model is kept by, as the event at `position`
        * left it, the last one folded into it.
        */
      case Row(key: List[String], position: Position)

    /** What a runner has one entry of at most: an event, or a row, whatever position that is at. */
    enum Key:
      /** The event at `position`. */
      case Event(position: Position)

      /** The row at `key`. */
      case Row(key: List[String])

    object Key:
      /** The key of an entry of what was `taken`. */
      def of(taken: Taken): Key = taken match
        case Taken.Event(position) => Event(position)
        case Taken.Row(key, _)     => Row(key)

      /** A runner takes either events or rows, so which of them come first decides nothing. */
      given Ordering[Key] = Ordering.by[Key, (Option[Position], Option[List[String]])] {
        case Event(position) => (Some(position), None)
        case Row(key)        => (None, Some(key))
      }(using Ordering.Tuple2(using Ordering.Option, Ordering.Option(using Backend.keys)))

    /** That it failed `times` times, once at least, `since` the first attempt that failed began, and the class of the
      * `exception` it failed with last, never its message, which may hold personal data.
      */
    final case class Failure(since: Moment, times: Int, exception: String)

    /** That the node `node` began to try it `at` a moment. */
    final case class Start(node: UUID, at: Moment)

  /** What a runner took and isn't done with, however much of it failed.
    *
    * @param entries
    *   every entry of something that a node tries, or tried as it crashed, or that never failed, in no particular
    *   order. Those are no more than fit a concurrency window. Of the entries that failed and [[Entry.waits wait]],
    *   only as many as were asked for: those that failed most often, and of those that failed as often, those due first
    * @param others
    *   how many more entries there are that failed and wait
    */
  final case class Attempts(entries: List[Entry], others: Long):
    /** The position of the earliest event that was taken, but that it is as if nobody had ever tried it, if there is
      * one: its port asked to be left alone, or it was cut off in good order.
      */
    val untried: Option[Position] =
      entries.filter(entry => entry.failure.isEmpty && entry.start.isEmpty).map(_.taken.position).minOption

  object Attempts:
    /** Those that failed most often first, and of those that failed as often, those due first. */
    val mostFailed: Ordering[Entry] = Ordering.by(entry => (entry.failure.fold(0)(-_.times), entry.due))

    /** What a runner's `entries` say, if `waiting` of all it has failed and wait, be they among those or not. */
    private[store] def of(entries: List[Entry], waiting: Long): Attempts =
      Attempts(entries, others = waiting - entries.count(_.waits))

  /** What a job has to do: the `backlog` of rows that it may take, its `attempts` at rows that are still as it took
    * them, and `givingUp`, which says the same of those that used all of their attempts up.
    */
  final case class Workload(backlog: Backlog, attempts: Attempts, givingUp: Attempts)

  /** Why a swap on the runner `id` from `from` to `next` is refused, if it is: on a read model version's id, one that
    * would insert or delete its registration, or move its checkpoint, which moves only together with its rows.
    */
  def unswappable(id: RunnerId, from: Option[Registration], next: Option[Registration]): Option[Defect.Unswappable] =
    id match
      case RunnerId.ReadModel(readModel) if !from.exists(from => next.exists(_.checkpoint == from.checkpoint)) =>
        Some(Defect.Unswappable(readModel))
      case _ => None

  /** The one of `readModels` whose id is `id`, with its lookup named `lookup`. A store asks its backend only for one
    * that it opened it with, so there being none is a mistake of Grimm's own.
    */
  def declared(
      readModels: List[ReadModel],
      id: io.taig.grimm.ReadModel.Id,
      lookup: String
  ): Either[IllegalStateException, (ReadModel, Lookup)] =
    readModels
      .find(_.id == id)
      .flatMap(readModel => readModel.lookup(lookup).tupleLeft(readModel))
      .toRight(IllegalStateException(s"The read model ${id.show} has no lookup $lookup"))

  /** The one of `readModels` whose id is `id`, with its lookup named `lookup` and what that one counts by, as
    * [[declared]].
    */
  def counting(
      readModels: List[ReadModel],
      id: io.taig.grimm.ReadModel.Id,
      lookup: String
  ): Either[IllegalStateException, (ReadModel, Lookup, Counting)] =
    declared(readModels, id, lookup).flatMap: (readModel, declared) =>
      declared.counting
        .toRight(IllegalStateException(s"The lookup $lookup of the read model ${id.show} doesn't count by an element"))
        .map((readModel, declared, _))

  /** The one of `readModels` whose id is `id`, with its lookup named `lookup` and the index of the argument that says
    * by when rows are due, as [[declared]].
    */
  def timed(
      readModels: List[ReadModel],
      id: io.taig.grimm.ReadModel.Id,
      lookup: String
  ): Either[IllegalStateException, (ReadModel, Lookup, Int)] =
    declared(readModels, id, lookup).flatMap: (readModel, declared) =>
      Some(declared.filters.indexWhere(_.kind == io.taig.grimm.Lookup.Kind.Due))
        .filter(_ >= 0)
        .toRight(IllegalStateException(s"The lookup $lookup of the read model ${id.show} isn't one of what is due"))
        .map((readModel, declared, _))

  /** Why a runner failed, as the registry records it: the `position` of the event it failed at, or its checkpoint if no
    * event is to blame, and the class of the `exception`, never its message, which may hold personal data (ADR 0075).
    *
    * @param since
    *   when it failed first, by the clock of the node that ran it then, without getting anything done from there on
    * @param resumed
    *   whether it took a step again since then, so that it doesn't back off anymore. Its failure stays until it gets
    *   something done, as a [[Pause]] does until the port answers. Only an automation or a job can take a step that
    *   says nothing of that
    */
  final case class Failure(since: Instant, position: Position, exception: String, resumed: scala.Boolean = false)

  /** What is asked of a backend through the lookup named `lookup` of the read model `readModel`, given the `arguments`
    * of its filters in the order they are declared, `None` for a filter that is left out.
    */
  final case class Search(readModel: io.taig.grimm.ReadModel.Id, lookup: String, arguments: List[Option[Json]])

  object Search:
    /** What is asked of a backend for `lookup` with `arguments`, one per filter as JSON, unless there is one that no
      * two stores compare alike.
      */
    private[store] def of(
        lookup: io.taig.grimm.Lookup[?, ?, ?, ?, ?],
        arguments: List[Json]
    ): Either[Defect.Incomparable, Search] =
      Comparison
        .comparable(lookup)(arguments)
        .bimap(
          Defect.Incomparable(lookup.readModel.id, lookup.name, _),
          Search(lookup.readModel.id, lookup.name, _)
        )

  /** A row of a read model: its `key`, one printed value per kept-by tag type, its state as JSON, and the position of
    * the last event folded into it.
    */
  final case class Row(key: List[String], state: Json, position: Position)

  /** A `row` that a runner may start, and the `entry` it has of it, if it has one: of an attempt that ended or not, or
    * of the row at another position.
    */
  final case class Startable(row: Row, entry: Option[Entry])

  /** A row as a fold wrote it, with its derived `columns` by path: each value the row's state holds there, written as
    * JSON. A column without a value is missing.
    */
  final case class Folded(row: Row, columns: Map[List[String], Json])

  /** A lookup as a backend answers it: its `name`, its filters, in the order their arguments come, its orderings, in
    * the order they apply, and what it counts its rows by, if it answers with counts. A nearness part is among both the
    * filters and the orderings, and then the only ordering. So is a part for what is due, and then the last filter and
    * the last ordering. A lookup that counts has no ordering but a nearness.
    */
  final case class Lookup(name: String, filters: List[Part], orderings: List[Part], counting: Option[Counting]):
    /** The filters and then the orderings, but for one that is a filter as well. */
    val parts: List[Part] = filters ++ orderings.filterNot(filters.contains)

    /** The index of the argument that `ordering` measures distances from, if it is a nearness part. */
    def measuredFrom(ordering: Part): Option[Int] =
      Option.when(ordering.kind == io.taig.grimm.Lookup.Kind.Near)(filters.indexOf(ordering))

  /** A part of the lookup kind `kind` over the derived column at `column`, the path into the state it is named after.
    */
  final case class Part(kind: io.taig.grimm.Lookup.Kind, column: List[String])

  /** What a lookup counts its rows by: the elements of the arrays in the derived column at `per`, and, if it asks for
    * the highest value among the rows that hold an element, the derived column at `highest`, which holds scalars.
    */
  final case class Counting(per: List[String], highest: Option[List[String]])

  /** How many rows hold `element`, and the `highest` value among them by [[Comparison.values]] in the column that the
    * lookup asks for it in, none if no row has one there.
    *
    * Numbers that are equal may be written with more or fewer zeros at the end of their decimals. An `element` is given
    * in the one of its forms that comes first as text, code point by code point, so every backend gives the same one. A
    * `highest` number may be given in any of its forms.
    */
  final case class Counted(element: Json, count: Long, highest: Option[Json])

  /** A derived column: the path into the state it is named after, and what its values are. */
  final case class Column(path: List[String], holds: Comparison.Holds)

  /** Where a page ended: at a row whose key is `key`, and whose value in each of the lookup's orderings is in
    * `orderings`, one per ordering, none where it has none.
    */
  final case class After(orderings: List[Option[Json]], key: List[String])

  /** The order of rows by their keys: value by value, each code point by code point, as Postgres compares text in the
    * `C` collation.
    */
  val keys: Ordering[List[String]] = Ordering.Implicits.seqOrdering(using CodePoints)

  /** A read model as a backend keeps it: the rows of its `id`, keyed by one text value per tag type in `keys` (none for
    * a global projection's single row), maintained by its `delivery`, and the [[Fingerprint]] of its declaration. Its
    * `lookups` filter on, order by and count by its derived `columns`, each named by its path into the state.
    *
    * The store derives it from the declaration, so folding it never needs a typed value: it asks which rows an event
    * routes to, and steps a row's state with an event through its `stepping`, which also writes the row's columns.
    */
  final class ReadModel private[grimm] (
      val id: io.taig.grimm.ReadModel.Id,
      val fingerprint: Fingerprint,
      val delivery: Delivery,
      val keys: List[String],
      val handles: Set[String],
      val columns: List[Column],
      val lookups: List[Lookup],
      route: StoredEvent => List[List[String]],
      stepping: Stepping[?]
  ):
    /** The keys of the rows `event` folds into: none unless the read model handles its event type. */
    def routes(event: StoredEvent): List[List[String]] = if handled(event) then route(event) else Nil

    /** Whether this read model handles `event`'s type. */
    def handled(event: StoredEvent): Boolean = handles.contains(event.eventType)

    /** Folds `events`, in order, into the rows they route to `within`, starting from `rows`, and returns every row that
      * changed, with its columns. A row missing from `rows` starts at the projection's initial state.
      *
      * The fold-once rule holds: an event is only folded into a row whose position is below the event's. A failing
      * handler, a row that doesn't decode, or one that wouldn't decode again once it is written, fails the whole fold,
      * naming the read model's version and the event's position.
      */
    def fold(
        rows: List[Row],
        events: Iterable[StoredEvent],
        within: List[String] => Boolean = _ => true
    ): Either[Defect.Unfoldable, List[Folded]] = folding(stepping, rows, events, within)

    /** Folds as [[fold]] says, stepping each row with the state that the event before left it in, read back already, so
      * only a row's first event decodes what was stored.
      */
    private def folding[S](
        stepping: Stepping[S],
        rows: List[Row],
        events: Iterable[StoredEvent],
        within: List[String] => Boolean
    ): Either[Defect.Unfoldable, List[Folded]] =
      val stored = rows.map(row => row.key -> row).toMap
      val start = (Map.empty[List[String], (Folded, S)], List.empty[List[String]])
      events.toList
        .foldLeftM(start): (folded, event) =>
          routes(event)
            .filter(within)
            .foldLeftM(folded):
              case ((current, changed), key) =>
                val row = current.get(key).map(_._1.row).orElse(stored.get(key))
                if row.exists(_.position >= event.position) then Right((current, changed))
                else
                  current
                    .get(key)
                    .map((_, state) => Right(state))
                    .orElse(row.map(row => stepping.read(row.state)))
                    .sequence
                    .flatMap(stepping.step(_, event, key))
                    .leftMap(failed => Defect.Unfoldable(id, event.position, failed.reason)(failed.cause))
                    .map: stepped =>
                      val folded = Folded(Row(key, stepped.json, event.position), stepped.columns)
                      (current.updated(key, (folded, stepped.state)), key :: changed)
        .map((current, changed) => changed.distinct.reverse.flatMap(current.get).map(_._1))

    /** The lookup named `name`, if this read model declares one. */
    def lookup(name: String): Option[Lookup] = lookups.find(_.name == name)

    /** Whether the store folds this read model inside the append. */
    val inline: Boolean = delivery == Delivery.Inline
