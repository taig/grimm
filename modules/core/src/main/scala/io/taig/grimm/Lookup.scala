package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.:*
import io.taig.otter.component.JsonComponent.collection
import io.taig.otter.component.JsonComponent.field
import io.taig.otter.component.JsonComponent.nullable
import io.taig.otter.component.JsonComponent.to

import java.time.Instant
import scala.annotation.targetName
import scala.compiletime.ops.int.S as Succ

/** A named read of the read model named `N`, declared with it: filters over its state `S` that must all hold, taking
  * the arguments `A`, and any number of orderings, answered by `Q` of rows: [[Option]] for a `single` lookup, [[List]]
  * for a `list`, and [[Paged]] for a `paged` one. A row is its key `K` and its state. A `counted` lookup answers with
  * no rows but with how many there are for each element they hold, a [[Map]], and has no ordering.
  *
  * Rows come in the order of the first ordering's value, rows without one last, those that tie in it in the order of
  * the next one's, and those that tie in all of them in the order of their keys, in the last ordering's direction.
  * [[Near]] takes no other ordering: its rows come in the order of their distance from its argument's center. Without
  * an ordering, rows come in the order of their keys. A lookup of what is [[Lookup.Due due]] is one of its own type.
  *
  * A store exposes it as a function, `store.lookup(Directory.bySlug)(slug)`, whose arguments are one value per filter,
  * in the order they are declared: the value itself for one filter, a tuple of them for several, and `()` for none. A
  * filter that can be left out takes an option of its value. An ordering takes no argument, unless it is a filter as
  * well, as [[Near]] is. A paged lookup takes the [[Page]] it answers with besides.
  */
sealed class Lookup[N <: String, K, S, A, Q[_]] private[grimm] (
    val name: String,
    val readModel: ReadModel[N, S, K, ?, ?],
    val filters: List[Lookup.Filter[S, ?]],
    val orderings: List[Lookup.Ordering[S]],
    val answer: Lookup.Answer[S, Q]
):
  /** Every part, the filters and then the orderings, but for one that is a filter as well, as [[Near]] is. */
  val parts: List[Lookup.Part[S]] = filters ++ orderings.filterNot(ordering => filters.exists(_ eq ordering))

  /** What this lookup counts its rows by, if it answers with counts. */
  private[grimm] val counting: Option[Lookup.Counting[? >: S, ?, ?]] = answer.countsBy

  /** Everything that derives a column for this lookup: its parts, and then what it counts its rows by, if it does. */
  private[grimm] val derived: List[Lookup.Derived[S]] =
    parts ++ counting.toList.flatMap(counting => counting.per :: counting.highestAt.toList)

  /** The arguments, one per filter in the order the filters are declared, each written by `write` through its filter's
    * argument schema.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def arguments[J](arguments: A)(write: [X] => (Json[X], X) => J): List[J] =
    // `A` is `Unit` without a filter, the one filter's argument, or the tuple of every filter's argument
    val spread = filters match
      case Nil     => Nil
      case List(_) => List(arguments)
      case _       => arguments.asInstanceOf[Product].productIterator.toList
    filters.zip(spread).map((filter, argument) => Lookup.written(filter, argument, write))

object Lookup:
  // Each argument has the type of the filter it is spread to
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def written[X, J](filter: Filter[?, X], argument: Any, write: [Y] => (Json[Y], Y) => J): J =
    write(filter.argument, argument.asInstanceOf[X])

  /** A lookup of what is due: the rows whose instant isn't later than a given time, the most urgent first, which is the
    * order of its other orderings, then of that instant, the earliest first, then of the keys. It is paged, takes that
    * time after the arguments of its filters, and is declared by `due`:
    * {{{
    * val byUrgency = lookup(open => Descending(open.priority, int)).due(open => open.due)
    *
    * store.lookup(OpenTranslations.byUrgency)(now, Page(size = 20))
    * }}}
    * Every row has an instant, so it falls due at some time. A store also counts the rows that are due and those that
    * are due later. Everything that takes a paged lookup takes this one as well, and its type tells it apart. It names
    * the delivery `D` of its read model as well, since a [[Job]] takes its rows through one of an inline read model
    * only.
    *
    * @param narrowing
    *   its other filters
    * @param before
    *   the orderings that decide before its instant does
    * @param due
    *   the filter and ordering by its instant, the last of either
    */
  final class Due[N <: String, K, S, A, D <: Delivery] private[grimm] (
      name: String,
      readModel: ReadModel[N, S, K, D, ?],
      narrowing: List[Filter[S, ?]],
      before: List[Ordering[S]],
      val due: DueBy[S]
  ) extends Lookup[N, K, S, A, Paged](name, readModel, narrowing :+ due, before :+ due, Answer.Pages):
    /** The arguments of this lookup: `others`, those of its other filters, and after them the time `at`. */
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private[grimm] def timed(others: Untimed[A], at: Instant): A =
      // `A` is the time alone, or a tuple that ends with it, and `Untimed` what is left of that as one argument
      val arguments = narrowing match
        case Nil     => at
        case List(_) => (others, at)
        case _       => others.asInstanceOf[Tuple] :* at
      arguments.asInstanceOf[A]

  /** A row a lookup answers with: its key and its state. */
  type Row[K, S] = (key: K, state: S)

  /** The arguments of a lookup of the parts `P`: `Unit` without a filter, the one filter's argument, or a tuple of
    * every filter's, in the order of the parts.
    */
  type Arguments[P] = Collapsed[Taken[Several.Tupled[P]]]

  /** The arguments of a lookup of the parts `P` and, after them, of what is due by a time. */
  type Timed[S, P] = Arguments[Tuple.Append[Several.Tupled[P], DueBy[S]]]

  /** The arguments `A` of a lookup of what is due, but for the time: `Unit` if that is the only one. */
  type Untimed[A] = A match
    case Instant => Unit
    case h *: t  => Collapsed[Tuple.Init[h *: t]]

  /** The argument of each filter among the parts `T`. */
  type Taken[T <: Tuple] <: Tuple = T match
    case EmptyTuple        => EmptyTuple
    case Filter[?, a] *: t => a *: Taken[t]
    case Ordering[?] *: t  => Taken[t]

  /** `T` as one argument: `Unit` if it is empty, its one element, or `T` itself. */
  type Collapsed[T <: Tuple] = T match
    case EmptyTuple      => Unit
    case a *: EmptyTuple => a
    case _               => T

  /** Whether there is an ordering among the parts `T` that isn't a filter as well, as [[Near]] is. */
  type Ordered[T <: Tuple] <: Boolean = T match
    case EmptyTuple        => false
    case Filter[?, ?] *: t => Ordered[t]
    case Ordering[?] *: t  => true

  /** How many orderings there are among the parts `T`. */
  type Orderings[T <: Tuple] <: Int = T match
    case EmptyTuple        => 0
    case Ordering[?] *: t  => Succ[Orderings[t]]
    case Filter[?, ?] *: t => Orderings[t]

  /** Whether [[Near]] is among the parts `T`, which takes no other ordering. */
  type Nearness[T <: Tuple] <: Boolean = T match
    case EmptyTuple   => false
    case Near[?] *: t => true
    case ? *: t       => Nearness[t]

  /** What a `counted` lookup answers with: what `C` says of each element of the type `E` that a matching row holds. It
    * holds no rows, whatever they are.
    */
  type Counted[E, C] = [X] =>> Map[E, C]

  /** What a scenario expects a lookup answered by `Q` to find: the states of every page, in order, for a paged one. */
  type Expected[Q[_], X] = Q[X] match
    case Paged[x] => List[x]
    case _        => Q[X]

  /** What a lookup over the state `S` reads at a `path` into it: a derived column, named after the path, which the
    * store writes with every row. It holds the value `column` finds there, or none.
    */
  sealed trait Derived[-S]:
    def path: List[String]
    private[grimm] def column: Column[S, ?]

  /** A part of a lookup over the state `S`, made of one lookup kind. A row without a value in its column sorts last,
    * and no argument matches it, but for a [[StartsWith]] argument without a text, and any argument of a
    * [[ContainsNone]].
    */
  sealed trait Part[S] extends Derived[S]:
    def kind: Kind

  /** A part that rows must match, taking an argument of type `A`, written through `argument`. */
  sealed trait Filter[S, A] extends Part[S]:
    def argument: Json[A]

  /** A filter that does nothing but narrow the rows down, so a lookup can do without it. [[Near]] isn't one, as its
    * argument also says what to order by.
    */
  sealed trait Narrowing[S, A] extends Filter[S, A]:
    /** This filter, which a caller may leave out: `Contains(state.topics, string).optional`. */
    final def optional: Optional[S, A] = Optional(this)

  /** `filter`, which a caller may leave out: it takes `Some` of the filter's argument, or `None`, with which it narrows
    * nothing. The lookup then answers as if it were declared without the filter, with rows that have no value at its
    * path as well. What the store keeps for the lookup is the same either way.
    */
  final class Optional[S, A] private[grimm] (val filter: Narrowing[S, A]) extends Filter[S, Option[A]]:
    override val kind: Kind = filter.kind
    override val path: List[String] = filter.path
    override private[grimm] val column: Column[S, ?] = filter.column

    /** `{"value": …}`, the filter's argument, or `null` if it is left out, which an argument that is itself written as
      * `null` stays apart from.
      */
    override val argument: Json[Option[A]] = field("value", filter.argument).toRecord.nullable

  /** A part that orders rows by the value at its path: taking no argument, unless it is a filter as well, as [[Near]]
    * is, which orders by the distance from its argument.
    */
  sealed trait Ordering[S] extends Part[S]

  /** What a part, or what a lookup counts by, writes beside every row: the value `read` finds in the state, written
    * through `schema`, if any. A column that reads parts of the value at its path, as [[Overlaps]] does, names their
    * paths within it as `inner`.
    */
  final class Column[-S, C] private[grimm] (
      val schema: Json[C],
      private[grimm] val read: S => Option[C],
      val inner: List[List[String]] = Nil
  )

  object Column:
    /** The column of the value at `path`, written through `schema`. */
    private[grimm] def at[S, A](path: Path[S, A], schema: Json[A]): Column[S, A] =
      Column(schema, state => Some(path.read(state)))

    /** The column of the value at `path`, written through `schema`, which none is wherever the path is absent. */
    private[grimm] def through[S, A](path: Path[S, Option[A]], schema: Json[A]): Column[S, A] =
      Column(schema, path.read)

    /** The column of the collection at `path`, each element written through `schema`. */
    private[grimm] def each[S, C, A](path: Path[S, C], schema: Json[A])(using
        elements: C <:< Iterable[A]
    ): Column[S, List[A]] = Column(collection.list(schema), state => Some(elements(path.read(state)).toList))

    /** The column of the collection at `path`, each element written through `schema`, which none is wherever the path
      * is absent.
      */
    private[grimm] def eachThrough[S, C, A](path: Path[S, Option[C]], schema: Json[A])(using
        elements: C <:< Iterable[A]
    ): Column[S, List[A]] = Column(collection.list(schema), path.read(_).map(elements(_).toList))

  /** A lookup kind, from the closed set Grimm ships with the same behaviour in every store. */
  enum Kind:
    /** A row matches if its value at the path equals the argument. */
    case Equal

    /** A row matches if its value at the path lies within the argument's [[Bounds]]. */
    case Range

    /** A row matches if its collection at the path holds an element equal to the argument. */
    case Contains

    /** A row matches if its collection at the path holds no element equal to one of the argument, or if it has no
      * collection there.
      */
    case ContainsNone

    /** A row matches if each text of the argument begins one of the texts of its collection at the path. */
    case StartsWith

    /** Rows that tie in the orderings before come in the ascending order of their values at the path. */
    case Ascending

    /** Rows that tie in the orderings before come in the descending order of their values at the path. */
    case Descending

    /** A row matches if its point at the path lies within the argument's [[Circle]], and rows come in the order of
      * their distance from its center, nearest first.
      */
    case Near

    /** A row matches if its span of time at the path overlaps the argument's [[Bounds]]. */
    case Overlaps

    /** A row matches if its instant at the path isn't later than the argument, and rows that tie in the orderings
      * before come in the order of that instant, the earliest first.
      */
    case Due

  /** The filter and ordering of a lookup of what is due: a row matches if the instant at `path` in its state isn't
    * later than the argument, and rows that tie in every other ordering come in the order of that instant, the earliest
    * first, and then in the ascending order of their keys. Instants compare chronologically, truncated to the
    * microsecond, as date-times do for [[Range]], so a row that is due at exactly the argument matches.
    */
  final class DueBy[S] private[grimm] (at: Path[S, Instant]) extends Filter[S, Instant], Ordering[S]:
    override val kind: Kind = Kind.Due
    override val path: List[String] = at.names
    override private[grimm] val column: Column[S, Instant] = Column.at(at, instant)
    override val argument: Json[Instant] = instant

  /** A span of time from `start` up to, but excluding, `end`: what an [[Overlaps]] column holds. */
  final private[grimm] case class Span(start: Instant, end: Instant)

  private[grimm] object Span:
    /** `{"start": …, "end": …}`, each a JSON Schema `date-time`. */
    val schema: Json.Record[Span] = (field("start", instant) :* field("end", instant)).to[Span]

  /** Otter's `Instant`, written as a JSON Schema `date-time`. */
  private[grimm] val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  /** How a lookup over the state `S` answers: with at most one row, with every row that matches, with them one page at
    * a time, or with how many of them hold each element of a set.
    */
  enum Answer[-S, Q[_]]:
    /** At most one row. Two rows that match are a defect: what the declaration says is unique isn't. */
    case Single extends Answer[Any, Option]

    /** Every row that matches, in order. */
    case Every extends Answer[Any, List]

    /** The rows that match, in order, one [[Page]] at a time. */
    case Pages extends Answer[Any, Paged]

    /** How many of the rows that match hold each element that `counting` counts them by. */
    case Counts[S, E, C](counting: Counting[S, E, C]) extends Answer[S, Counted[E, C]]

    /** What the answer counts the rows by, if it counts them. */
    private[grimm] def countsBy: Option[Counting[? >: S, ?, ?]] = this match
      case Counts(counting)       => Some(counting)
      case Single | Every | Pages => None

    /** What a scenario that expects `found` of a lookup that answers this way holds: `states` of the rows, in order, or
      * `counts` of what is said of each element.
      */
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private[grimm] def expecting[X, O](found: Expected[Q, X])(
        states: List[X] => O,
        counts: [E, C] => (Counting[?, E, C], Map[E, C]) => O
    ): O = this match
      case Single                              => states(found.asInstanceOf[Option[X]].toList)
      case Every | Pages                       => states(found.asInstanceOf[List[X]])
      case Counts(counting: Counting[s, e, c]) => counts[e, c](counting, found.asInstanceOf[Map[e, c]])

  /** What a lookup over the state `S` counts its rows by, each element of type `E` of a set, and what it says of an
    * element, a `C`: how many rows hold it, and, if asked, the highest value among them.
    */
  sealed trait Counting[S, E, C]:
    /** The set whose elements the rows are counted by. */
    private[grimm] def per: Per[S, E]

    /** What the highest value among the rows that hold an element is looked for in, if it is asked for. */
    private[grimm] def highestAt: Option[Derived[S]]

    /** What is said of an element that `count` rows hold, whose highest value is `highest`, read by `read`. */
    private[grimm] def said[J](count: Long, highest: Option[J])(
        read: [X] => (Json[X], J) => Either[String, X]
    ): Either[String, C]

    /** The count that `said` says of an element, and the highest value, written by `write`. */
    private[grimm] def written[J](said: C)(write: [X] => (Json[X], X) => J): (Long, Option[J])

// The lookup kinds, a closed set Grimm ships with the same behaviour in every store (ADR 0011). Each part names the
// schema of the value at its path (ADR 0019). A value inside an absent `Option` sorts last and matches no argument, but
// for a `StartsWith` argument without a text, which narrows nothing, and any argument of a `ContainsNone`, as a
// collection that isn't there holds nothing.

/** The equality filter: a row matches if the value at `path` in its state equals the argument, written through
  * `argument`. A JSON Schema `date-time` equals one that names the same instant, truncated to the microsecond.
  */
final class Equal[S, A] private (val path: List[String], private[grimm] val column: Lookup.Column[S, A])
    extends Lookup.Narrowing[S, A]:
  override val kind: Lookup.Kind = Lookup.Kind.Equal
  override val argument: Json[A] = column.schema

object Equal:
  /** Rows whose value at `path` equals the argument, written through `schema`. */
  def apply[S, A](path: Path[S, A], schema: Json[A]): Equal[S, A] =
    new Equal(path.names, Lookup.Column.at(path, schema))

  /** Rows whose value at `path`, which may be absent, is present and equals the argument, written through `schema`. */
  @targetName("optional")
  def apply[S, A](path: Path[S, Option[A]], schema: Json[A]): Equal[S, A] =
    new Equal(path.names, Lookup.Column.through(path, schema))

/** The range filter: a row matches if the value at `path` in its state lies within the argument's [[Bounds]]. Values
  * compare as their schema writes them: text code point by code point, numbers by value, `false` before `true`, and a
  * JSON Schema `date-time` chronologically, truncated to the microsecond. A store refuses a range over a value written
  * as anything else, and a date-time before the year 1 or after 9999.
  */
final class Range[S, A] private (val path: List[String], private[grimm] val column: Lookup.Column[S, A])
    extends Lookup.Narrowing[S, Bounds[A]]:
  override val kind: Lookup.Kind = Lookup.Kind.Range
  override val argument: Json[Bounds[A]] = Bounds.schema(column.schema)

object Range:
  /** Rows whose value at `path`, written through `schema`, lies within the argument's bounds. */
  def apply[S, A](path: Path[S, A], schema: Json[A]): Range[S, A] =
    new Range(path.names, Lookup.Column.at(path, schema))

  /** Rows whose value at `path`, which may be absent, is present and lies within the argument's bounds. */
  @targetName("optional")
  def apply[S, A](path: Path[S, Option[A]], schema: Json[A]): Range[S, A] =
    new Range(path.names, Lookup.Column.through(path, schema))

/** The membership filter: a row matches if the collection at `path` in its state holds an element equal to the
  * argument, both written through the element's schema.
  */
final class Contains[S, A] private (
    val path: List[String],
    override val argument: Json[A],
    private[grimm] val column: Lookup.Column[S, List[A]]
) extends Lookup.Narrowing[S, A]:
  override val kind: Lookup.Kind = Lookup.Kind.Contains

object Contains:
  /** Rows whose collection at `path` holds the argument, an element written through `schema`. */
  def apply[S, C, A](path: Path[S, C], schema: Json[A])(using C <:< Iterable[A]): Contains[S, A] =
    new Contains(path.names, schema, Lookup.Column.each(path, schema))

  /** Rows whose collection at `path`, which may be absent, is present and holds the argument. */
  @targetName("optional")
  def apply[S, C, A](path: Path[S, Option[C]], schema: Json[A])(using C <:< Iterable[A]): Contains[S, A] =
    new Contains(path.names, schema, Lookup.Column.eachThrough(path, schema))

/** The filter that leaves rows out: a row matches if the collection at `path` in its state holds none of the argument's
  * elements, all of them written through the element's schema. It finds the stops near this one that none of its own
  * lines serve: `(Near(stop.place), ContainsNone(stop.lines, string))`.
  *
  * For any one element, a row matches either this or [[Contains]]. So a row whose collection is absent matches,
  * whatever the argument, as it holds nothing. An argument without an element narrows nothing, as if the filter were
  * left out.
  *
  * No index serves it: a store tests it on the rows that the lookup's other filters or its order find. Without any, it
  * reads every row of the read model (ADR 0061).
  */
final class ContainsNone[S, A] private (
    val path: List[String],
    private[grimm] val column: Lookup.Column[S, List[A]]
) extends Lookup.Narrowing[S, List[A]]:
  override val kind: Lookup.Kind = Lookup.Kind.ContainsNone
  override val argument: Json[List[A]] = column.schema

object ContainsNone:
  /** Rows whose collection at `path` holds none of the argument's elements, each written through `schema`. */
  def apply[S, C, A](path: Path[S, C], schema: Json[A])(using C <:< Iterable[A]): ContainsNone[S, A] =
    new ContainsNone(path.names, Lookup.Column.each(path, schema))

  /** Rows whose collection at `path` holds none of the argument's elements, or is absent. */
  @targetName("optional")
  def apply[S, C, A](path: Path[S, Option[C]], schema: Json[A])(using C <:< Iterable[A]): ContainsNone[S, A] =
    new ContainsNone(path.names, Lookup.Column.eachThrough(path, schema))

/** The beginnings filter: a row matches if each text of the argument begins one of the texts of the collection at
  * `path` in its state, whichever one and in whatever order, both written through the element's schema. It is what a
  * search field needs that finds something while somebody is still typing: `intro sca` finds "Scala: an introduction".
  *
  * Texts compare code point by code point, and no language is known. Which words a row holds, in which case and
  * spelling, is up to the application, which writes them into the state and prepares the argument the same way.
  *
  * Only the first 128 characters of a text count, on either side. An empty text counts for nothing, and an argument
  * without any other narrows nothing, as if the filter were left out: every row matches, one whose collection is absent
  * included. A store refuses more texts than one row holds, which is about a megabyte of them (ADR 0052).
  */
final class StartsWith[S, A] private (
    val path: List[String],
    private[grimm] val column: Lookup.Column[S, List[A]]
) extends Lookup.Narrowing[S, List[A]]:
  override val kind: Lookup.Kind = Lookup.Kind.StartsWith
  override val argument: Json[List[A]] = column.schema

object StartsWith:
  /** Rows whose collection at `path` holds, for each text of the argument, one that it begins, written through
    * `schema`.
    */
  def apply[S, C, A](path: Path[S, C], schema: Json.Primitive.Text[A])(using C <:< Iterable[A]): StartsWith[S, A] =
    new StartsWith(path.names, Lookup.Column.each(path, schema))

  /** Rows whose collection at `path`, which may be absent, holds, for each text of the argument, one that it begins. A
    * row without the collection matches only an argument without a text.
    */
  @targetName("optional")
  def apply[S, C, A](path: Path[S, Option[C]], schema: Json.Primitive.Text[A])(using
      C <:< Iterable[A]
  ): StartsWith[S, A] = new StartsWith(path.names, Lookup.Column.eachThrough(path, schema))

/** The ascending ordering: rows that tie in the orderings before it, or all of them if it is the first, come in the
  * ascending order of the value at `path` in their state, those without one last. After the last ordering, rows that
  * tie come in the ascending order of their keys. Values compare as for [[Range]].
  */
final class Ascending[S] private (val path: List[String], private[grimm] val column: Lookup.Column[S, ?])
    extends Lookup.Ordering[S]:
  override val kind: Lookup.Kind = Lookup.Kind.Ascending

object Ascending:
  /** Rows in the ascending order of their value at `path`, written through `schema`. */
  def apply[S, A](path: Path[S, A], schema: Json[A]): Ascending[S] =
    new Ascending(path.names, Lookup.Column.at(path, schema))

  /** Rows in the ascending order of their value at `path`, those whose value is absent last. */
  @targetName("optional")
  def apply[S, A](path: Path[S, Option[A]], schema: Json[A]): Ascending[S] =
    new Ascending(path.names, Lookup.Column.through(path, schema))

/** The descending ordering: rows that tie in the orderings before it, or all of them if it is the first, come in the
  * descending order of the value at `path` in their state, those without one last. After the last ordering, rows that
  * tie come in the descending order of their keys. Values compare as for [[Range]].
  */
final class Descending[S] private (val path: List[String], private[grimm] val column: Lookup.Column[S, ?])
    extends Lookup.Ordering[S]:
  override val kind: Lookup.Kind = Lookup.Kind.Descending

object Descending:
  /** Rows in the descending order of their value at `path`, written through `schema`. */
  def apply[S, A](path: Path[S, A], schema: Json[A]): Descending[S] =
    new Descending(path.names, Lookup.Column.at(path, schema))

  /** Rows in the descending order of their value at `path`, those whose value is absent last. */
  @targetName("optional")
  def apply[S, A](path: Path[S, Option[A]], schema: Json[A]): Descending[S] =
    new Descending(path.names, Lookup.Column.through(path, schema))

/** The nearness filter and ordering: a row matches if the point at `path` in its state lies within the argument's
  * [[Circle]], and rows come in the order of their distance from its center, nearest first, then in the ascending order
  * of their keys. Distances are along the surface of a sphere of the Earth's mean radius, the same in every store to
  * the last bit. A lookup with a nearness part orders by it, so it takes no other ordering.
  */
final class Near[S] private (val path: List[String], private[grimm] val column: Lookup.Column[S, Point])
    extends Lookup.Filter[S, Circle],
      Lookup.Ordering[S]:
  override val kind: Lookup.Kind = Lookup.Kind.Near
  override val argument: Json[Circle] = Circle.schema

object Near:
  /** Rows whose point at `path` lies within the argument, nearest first. */
  def apply[S](path: Path[S, Point]): Near[S] = new Near(path.names, Lookup.Column.at(path, Point.schema))

  /** Rows whose point at `path`, which may be absent, is present and lies within the argument, nearest first. */
  @targetName("optional")
  def apply[S](path: Path[S, Option[Point]]): Near[S] = new Near(path.names, Lookup.Column.through(path, Point.schema))

/** The overlap filter: a row matches if its span of time overlaps the argument's [[Bounds]]. The span is the value at
  * `path` in its state, from the instant at `start` within it up to, but excluding, the instant at `end`. A span whose
  * end isn't after its start is empty and overlaps nothing, and so are bounds that hold no instant. Instants compare
  * chronologically, truncated to the microsecond, as date-times do for [[Range]], and a store refuses one before the
  * year 1 or after 9999.
  */
final class Overlaps[S] private (val path: List[String], private[grimm] val column: Lookup.Column[S, Lookup.Span])
    extends Lookup.Narrowing[S, Bounds[Instant]]:
  override val kind: Lookup.Kind = Lookup.Kind.Overlaps
  override val argument: Json[Bounds[Instant]] =
    Bounds.schema(Lookup.instant)

object Overlaps:
  /** Rows whose value at `path`, spanning from its `start` up to its `end`, overlaps the argument's bounds:
    * `Overlaps(state.slot)(_.start, _.end)`.
    */
  def apply[S, A](
      path: Path[S, A]
  )(start: Path[A, A] => Path[A, Instant], end: Path[A, A] => Path[A, Instant]): Overlaps[S] =
    spanning(path.names, path.read.andThen(Some(_)), start, end)

  /** Rows whose value at `path`, which may be absent, is present and overlaps the argument's bounds. */
  @targetName("optional")
  def apply[S, A](path: Path[S, Option[A]])(
      start: Path[A, A] => Path[A, Instant],
      end: Path[A, A] => Path[A, Instant]
  ): Overlaps[S] = spanning(path.names, path.read, start, end)

  /** The overlap part of the column at `names`, whose value `read` finds, spanning from the instant at `start` within
    * it up to the one at `end`.
    */
  private def spanning[S, A](
      names: List[String],
      read: S => Option[A],
      start: Path[A, A] => Path[A, Instant],
      end: Path[A, A] => Path[A, Instant]
  ): Overlaps[S] =
    val (from, until) = (start(Path.root[A]), end(Path.root[A]))
    new Overlaps(
      names,
      Lookup.Column(
        Lookup.Span.schema,
        read(_).map(value => Lookup.Span(from.read(value), until.read(value))),
        List(from.names, until.names)
      )
    )

/** What a `counted` lookup counts its rows by: each element of the set at `path` in their state, written through
  * `element`. A row counts once for each element of its set, and nowhere if it has none or no set at all, so an element
  * that no matching row holds is missing from the answer. Two elements are the same if they are written as equal JSON,
  * as for [[Contains]]. It counts by a set only: a collection that may repeat an element doesn't compile.
  *
  * On its own, it says how many rows hold an element, a [[Long]]. With [[highest]], it says the highest value among
  * them as well.
  */
final class Per[S, E] private (
    val path: List[String],
    private[grimm] val element: Json[E],
    private[grimm] val column: Lookup.Column[S, List[E]]
) extends Lookup.Counting[S, E, Long],
      Lookup.Derived[S]:
  override private[grimm] val per: Per[S, E] = this

  override private[grimm] val highestAt: Option[Lookup.Derived[S]] = None

  /** Beside how many rows hold an element, the highest value at `path` among them, written through `schema`, or none if
    * none of them has one. Values compare as for [[Descending]]. A date-time is answered as it is compared, truncated
    * to the microsecond and in UTC, and a number without the zeros that end its decimals.
    */
  def highest[V](path: Path[S, V], schema: Json[V]): Per.Highest[S, E, V] =
    new Per.Highest(this, path.names, Lookup.Column.at(path, schema))

  /** Beside how many rows hold an element, the highest value at `path` among those of them that have one there. */
  @targetName("highestOptional")
  def highest[V](path: Path[S, Option[V]], schema: Json[V]): Per.Highest[S, E, V] =
    new Per.Highest(this, path.names, Lookup.Column.through(path, schema))

  override private[grimm] def said[J](count: Long, highest: Option[J])(
      read: [X] => (Json[X], J) => Either[String, X]
  ): Either[String, Long] = Right(count)

  override private[grimm] def written[J](said: Long)(write: [X] => (Json[X], X) => J): (Long, Option[J]) =
    (said, None)

object Per:
  /** Rows by each element, written through `schema`, of the set at `path`. */
  def apply[S, C, E](path: Path[S, C], schema: Json[E])(using C <:< Set[E]): Per[S, E] =
    new Per(path.names, schema, Lookup.Column.each(path, schema))

  /** Rows by each element of the set at `path`, which may be absent, where a row counts nowhere. */
  @targetName("optional")
  def apply[S, C, E](path: Path[S, Option[C]], schema: Json[E])(using C <:< Set[E]): Per[S, E] =
    new Per(path.names, schema, Lookup.Column.eachThrough(path, schema))

  /** [[Per]] with the highest value at `path` among the rows that hold an element, a `V`, beside how many there are. */
  final class Highest[S, E, V] private[Per] (
      private[grimm] val per: Per[S, E],
      val path: List[String],
      private[grimm] val column: Lookup.Column[S, V]
  ) extends Lookup.Counting[S, E, (count: Long, highest: Option[V])],
        Lookup.Derived[S]:
    override private[grimm] val highestAt: Option[Lookup.Derived[S]] = Some(this)

    override private[grimm] def said[J](count: Long, highest: Option[J])(
        read: [X] => (Json[X], J) => Either[String, X]
    ): Either[String, (count: Long, highest: Option[V])] = highest match
      case None          => Right((count = count, highest = None))
      case Some(highest) => read(column.schema, highest).map(value => (count = count, highest = Some(value)))

    override private[grimm] def written[J](said: (count: Long, highest: Option[V]))(
        write: [X] => (Json[X], X) => J
    ): (Long, Option[J]) = (said.count, said.highest.map(write(column.schema, _)))
