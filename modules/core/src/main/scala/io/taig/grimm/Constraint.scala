package io.taig.grimm

import cats.data.NonEmptySet
import cats.syntax.all.*
import io.taig.otter.Convert
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

import scala.annotation.implicitNotFound
import scala.annotation.targetName
import scala.collection.immutable.SortedSet

/** An invariant over the claims of a value: at most one holder per value, or at least one. It has a permanent literal
  * name `N`, a value made of the tag types `X` (one valued tag type, a tuple of several, or one bare tag type for a
  * single global value), a holder whose values are `H`, the names of the event types that can break its bound `C`, as a
  * tuple, and the name `R` of its rejection. Those are the event types that claim an at-most-one value, and those that
  * release an at-least-one value.
  *
  * It is declared on the event types that claim and release its values, never on a command. The event model registers
  * it, and the interpreter guards every command that emits one of the event types `C` after `decide`: for each value
  * those claim or release, it starts from the holders at the head, applies the emitted events in order (within one
  * event, releases before claims) and checks the bound once, on the final holders. A value is matched as its printed
  * tags.
  */
final class Constraint[N <: String, X, H, C <: Tuple, R <: String, M] private[grimm] (
    val name: N,
    val bound: Constraint.Bound,
    private[grimm] val keys: List[TagType[?, ?]],
    private[grimm] val holderType: TagType[?, H],
    private[grimm] val claims: List[Constraint.Edge],
    private[grimm] val releases: List[Constraint.Edge],
    val rejection: Rejection.Of[R, Held[Constraint.Value[X], H]]
):
  /** The holder of a value, as a decision model reads it: `UserIdentity.holder.of(i.identity)` gives an
    * `Option[UserId]`, which is how a command finds what it would otherwise create. A value that history holds twice
    * gives the holder that claimed it first. Only for a value of a single valued tag type.
    */
  def holder(using Constraint.Single[X]): Constraint.Holder[Constraint.Key[X], Constraint.Value[X], H, M] =
    Constraint.Holder(this)

  /** Every claim and release, each naming its event type and the paths it selects through. */
  private[grimm] def edges: List[Constraint.Edge] = claims ++ releases

  /** The claims or releases whose event types can break the bound: the claims of an at-most-one value, the releases of
    * an at-least-one value.
    */
  private[grimm] def breaking: List[Constraint.Edge] = bound match
    case Constraint.Bound.AtMostOne  => claims
    case Constraint.Bound.AtLeastOne => releases

  /** What selects the claims and releases of `value`: one item for those that carry the value's tags, and one per
    * current holder in `holders` for the releases by holder, which carry only the holder's tag.
    */
  private[grimm] def items(value: List[Tag], holders: Iterable[Tag]): List[QueryItem] =
    val valued = Constraint.types(claims ++ releases.filter(_.value.isDefined)).map(QueryItem(_, value.toSet))
    val byHolder = Constraint
      .types(releases.filter(_.value.isEmpty))
      .toList
      .flatMap: types =>
        holders.map(holder => QueryItem(types, Set(holder)))
    valued.toList ++ byHolder

  /** What selects the claims of `holder`, through which the values it holds are found. */
  private[grimm] def claimsOf(holder: Tag): Option[QueryItem] = Constraint.types(claims).map(QueryItem(_, Set(holder)))

  /** The `holders` of `value` after an event of `eventType` with `data`: its releases first, then its claims. A release
    * by holder releases every value, this one included. A claim by a current holder changes nothing.
    */
  private[grimm] def applying(
      value: List[Tag],
      holders: Vector[Constraint.Holding],
      eventType: String,
      data: Any
  ): Vector[Constraint.Holding] =
    val released = releases
      .filter(_.eventType.name == eventType)
      .foldLeft(holders): (holders, edge) =>
        if edge.value.isEmpty || edge.tags(data).contains(value) then holders.filterNot(_.tag == edge.holder.tag(data))
        else holders
    claims
      .filter(_.eventType.name == eventType)
      .foldLeft(released): (holders, edge) =>
        val holder = edge.holder.tag(data)
        if edge.tags(data).contains(value) && !holders.exists(_.tag == holder) then
          holders :+ Constraint.Holding(holder, edge.holder.read(data))
        else holders

  /** The values an event of `eventType` with `data` claims, each with the tag of the holder claiming it. */
  private[grimm] def claimed(eventType: String, data: Any): List[(Constraint.Selection, Tag)] =
    claims
      .filter(_.eventType.name == eventType)
      .flatMap(edge => select(edge, data).map(_ -> edge.holder.tag(data)))

  /** The values an event of `eventType` with `data` releases by naming them. */
  private[grimm] def released(eventType: String, data: Any): List[Constraint.Selection] =
    releases.filter(_.eventType.name == eventType).flatMap(select(_, data))

  /** The holders an event of `eventType` with `data` releases every value of, by naming only them. */
  private[grimm] def releasedByHolder(eventType: String, data: Any): List[Tag] =
    releases.filter(edge => edge.eventType.name == eventType && edge.value.isEmpty).map(_.holder.tag(data))

  /** The rejection for `value`, a [[Constraint.Value]], held by `holder`, an `H`. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def rejected(value: Any, holder: Any): Rejected[R] =
    rejection(Held(value.asInstanceOf[Constraint.Value[X]], holder.asInstanceOf[H]))

  /** The value `edge` selects in `data`, as its tags and as the typed value, unless it selects none. */
  private def select(edge: Constraint.Edge, data: Any): Option[Constraint.Selection] =
    edge.value
      .flatMap(_.traverse(_.select(data)))
      .map(parts => Constraint.Selection(parts.map(_._1), typed(parts.map(_._2))))

  /** A value of the constraint from its components, one per value tag type: the component itself for a single one. */
  private def typed(components: List[Any]): Any = components match
    case component :: Nil => component
    case _                => Tuple.fromArray(components.toArray[Any])

object Constraint:
  /** The name of a constraint. */
  type Name[X] <: String = X match
    case Constraint[n, ?, ?, ?, ?, ?] => n

  /** The values of a constraint whose value is made of the tag types `X`: a single tag type's values, a tuple of the
    * values of each, or `Unit` for the one value of a bare tag type.
    */
  type Value[X] = X match
    case TagType[?, v]  => v
    case BareTagType[?] => Unit
    case t *: ts        => Tuple.Map[t *: ts, Component]

  type Component[T] = T match
    case TagType[?, v] => v

  /** What a claim selects its value through in an event's data `A`: a path for each of the tag types `X`, and none for
    * a bare tag type, whose value is claimed without one.
    */
  type Paths[X, A] = X match
    case TagType[?, v]  => Path[A, v]
    case BareTagType[?] => Nothing
    case t *: ts        => Tuple.Map[t *: ts, [c] =>> Path[A, Component[c]]]

  /** The name of the tag type of a value of a single tag type. */
  type Key[X] <: String = X match
    case TagType[k, ?] => k

  /** Whether one of the event type names `C` is among the names `E`. */
  type Overlaps[C <: Tuple, E] <: Boolean = C match
    case EmptyTuple => false
    case c *: t     =>
      c match
        case E => true
        case _ => Overlaps[t, E]

  /** The rejections of the constraints `K` that guard a command which emits the event types named `E`, as a union. */
  type Refusals[K <: Tuple, E] <: Rejected[String] = K match
    case EmptyTuple                        => Nothing
    case Constraint[?, x, h, c, r, ?] *: t =>
      Overlaps[c, E] match
        case true  => Rejected.Of[r, Held[Value[x], h]] | Refusals[t, E]
        case false => Refusals[t, E]

  /** Proof that a constraint claimed by the event types named `C` guards a command that emits those named `E`. */
  @implicitNotFound(
    "The command emits none of the event types that can break this constraint's bound, ${C}, only ${E}: the claims of an at-most-one value, or the releases of an at-least-one value"
  )
  sealed trait Guards[C <: Tuple, E]

  object Guards:
    given [C <: Tuple, E] => (Overlaps[C, E] =:= true) => Guards[C, E] = new Guards[C, E] {}

  /** How many holders a constraint lets each of its values have. */
  enum Bound:
    /** No more than one: a claim fails if another holder is left holding the value. */
    case AtMostOne

    /** No fewer than one: a release fails if it leaves the value without a holder. */
    case AtLeastOne

  /** That a constraint's claims can break its bound, as the type of the builder declaring it: an at-most-one value. */
  final class Claims private ()

  /** That a constraint's releases can break its bound, as the type of the builder declaring it: an at-least-one value.
    */
  final class Releases private ()

  /** The names `C` of the event types that can break the bound, once a claim by the event type named `E` is declared.
    */
  type Claiming[G, C <: Tuple, E] <: Tuple = G match
    case Claims   => Tuple.Append[C, E]
    case Releases => C

  /** The names `C` of the event types that can break the bound, once a release by the event type named `E` is declared.
    */
  type Releasing[G, C <: Tuple, E] <: Tuple = G match
    case Claims   => C
    case Releases => Tuple.Append[C, E]

  /** A value an event selects: its tags, as it is matched, and the typed value its rejection carries. */
  final private[grimm] case class Selection(tags: List[Tag], typed: Any)

  /** One holder of a value: its tag, as the value is matched, and the typed holder. */
  final private[grimm] case class Holding(tag: Tag, holder: Any)

  /** A claim or release by `eventType`: the parts it selects the value through, one per value tag type, unless it
    * releases by holder, and the path of the holder.
    */
  final private[grimm] class Edge(
      val eventType: EventType[?, ?, ?],
      val value: Option[List[Part]],
      val holder: Selected
  ):
    /** The tags of the value this claim or release selects in `data`, unless it selects none. */
    def tags(data: Any): Option[List[Tag]] = value.flatMap(_.traverse(_.select(data).map(_._1)))

    /** Every tag type this claim or release selects through, with its path, or none for a bare tag type, which may be
      * carried through any selector of it.
      */
    def selected: List[(String, Option[List[String]])] =
      value.toList.flatten.map(part => (part.tagType, part.path)) :+ (holder.tagType.name, Some(holder.path))

  /** One part of a value that a claim or release selects in an event's data, as its tag and its typed component: a
    * valued tag through a path, or a bare tag, which it selects only if the event carries it.
    */
  final private[grimm] class Part(
      val tagType: String,
      val path: Option[List[String]],
      val select: Any => Option[(Tag, Any)]
  )

  private[grimm] object Part:
    /** The value of `tagType` at `path`, which every event of the claim or release selects. */
    def valued(tagType: TagType[?, ?], path: Path[?, ?]): Part =
      val selected = Selected(tagType, path)
      Part(tagType.name, Some(selected.path), data => Some((selected.tag(data), selected.read(data))))

    /** The one value of the bare `tagType`, which an event of `eventType` selects if it carries the tag. */
    // The data is the event type's own, which the claim or release is declared on
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def bare(tagType: BareTagType[?], eventType: EventType[?, ?, ?]): Part =
      val carried = eventType.asInstanceOf[EventType[?, Any, ?]]
      Part(tagType.name, None, data => Option.when(carried.tagsOf(data).contains(tagType.tag))((tagType.tag, ())))

  /** A path into an event's data that selects a value of `tagType`, read with `read`. */
  final private[grimm] class Selected(val tagType: TagType[?, ?], val path: List[String], val read: Any => Any):
    def tag(data: Any): Tag = tagType.untyped(read(data))

  private[grimm] object Selected:
    // Every read is a path typed by the event type the claim or release is declared on, and is only given its data
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def apply(tagType: TagType[?, ?], path: Path[?, ?]): Selected =
      new Selected(tagType, path.names, data => path.asInstanceOf[Path[Any, Any]].read(data))

  private def types(edges: List[Edge]): Option[NonEmptySet[String]] =
    NonEmptySet.fromSet(SortedSet.from(edges.map(_.eventType.name)))

  /** The holder of a value of a single tag type `K` with values `V`, read for one value: the holder that claimed it
    * first among those that still hold it, if any.
    *
    * Not a projection: a release by holder carries only the holder's tag, so which events it reads follows from the
    * claims it has read.
    */
  final class Holder[K <: String, V, H, M] private[grimm] (val constraint: Constraint[?, ?, H, ?, ?, M])
      extends Keyed[Option[H], M]:
    override def by: TagType[?, ?] = constraint.keys.head

    /** The holder of the value of the parameter at `path`, as a decision model reads it. */
    def of[R](path: Path[R, Parameter[K, V]]): Read.OfKey[R, Option[H], M] =
      Read.OfKey(this, path.names, Parameter.Cardinality.One, path.read)

    /** The holder of the value at `path`, as a model declared inline reads it from the command's input. */
    @targetName("ofValue")
    def of[R](path: Path[R, V]): Read.OfKey[R, Option[H], M] =
      Read.OfKey(this, path.names, Parameter.Cardinality.One, path.read)

    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    override private[grimm] def folding(key: Any): Fold[M, Option[H]] =
      // The fold of holders gives the holders as they claimed it, each typed as the constraint's `H`
      Fold.Many(
        List(Fold.OfHolders[M](constraint, List(by.untyped(key)))),
        states => states.headOption.flatMap(_.asInstanceOf[Vector[Holding]].headOption).map(_.holder.asInstanceOf[H])
      )

    override private[grimm] def projections: List[Projection[?, ?, ?, ?, ?, M]] = Nil

    override private[grimm] def constraints: List[Constraint[?, ?, ?, ?, ?, ?]] = List(constraint)

  /** A constraint being declared, before it has its rejection. `G` says whether its claims or its releases can break
    * its bound.
    */
  final class Builder[N <: String, X, H, C <: Tuple, M, G] private[grimm] (
      name: N,
      bound: Bound,
      value: X,
      values: Values[X],
      holder: TagType[?, H],
      claims: List[Edge],
      releases: List[Edge]
  ):
    /** Events of `eventType` claim the value at the paths `value` for the holder at the path `holder`:
      * `.claimedBy(conferenceCreated)(value = _.slug, holder = _.conference)`. Each path selects a tag the event type
      * declares, which [[EventModel#validate]] checks.
      */
    def claimedBy[EN <: String, A, T](eventType: EventType[EN, A, T])(
        value: Path[A, A] => Paths[X, A],
        holder: Path[A, A] => Path[A, H]
    ): Builder[N, X, H, Claiming[G, C, EN], M, G] =
      Builder(name, bound, this.value, values, this.holder, claims :+ edge(eventType, value, holder), releases)

    /** Events of `eventType` claim the one value of a bare tag type for the holder at the path `holder`, if they carry
      * its tag: `.claimedBy(administratorGranted)(holder = _.user)`. The event type declares the bare tag type, which
      * [[EventModel#validate]] checks.
      */
    @targetName("claimedByHolder")
    def claimedBy[EN <: String, A, T](eventType: EventType[EN, A, T])(holder: Path[A, A] => Path[A, H])(using
        bare: Bare[X]
    ): Builder[N, X, H, Claiming[G, C, EN], M, G] =
      val claim = Edge(eventType, Some(List(Part.bare(bare.tagType(value), eventType))), selected(holder))
      Builder(name, bound, value, values, this.holder, claims :+ claim, releases)

    /** Events of `eventType` release the value at the paths `value` from the holder at the path `holder`. */
    def releasedBy[EN <: String, A, T](eventType: EventType[EN, A, T])(
        value: Path[A, A] => Paths[X, A],
        holder: Path[A, A] => Path[A, H]
    ): Builder[N, X, H, Releasing[G, C, EN], M, G] =
      Builder(name, bound, this.value, values, this.holder, claims, releases :+ edge(eventType, value, holder))

    /** Events of `eventType` release every value the holder at the path `holder` holds:
      * `.releasedBy(userErased)(holder = _.user)`. The event only has to carry the holder's tag.
      */
    @targetName("releasedByHolder")
    def releasedBy[EN <: String, A, T](eventType: EventType[EN, A, T])(
        holder: Path[A, A] => Path[A, H]
    ): Builder[N, X, H, Releasing[G, C, EN], M, G] =
      Builder(name, bound, value, values, this.holder, claims, releases :+ Edge(eventType, None, selected(holder)))

    /** The constraint, whose rejection is named `rejection` and carries the value and the holder: the one already
      * holding it, or the last one released from it.
      */
    def rejects[R <: String & Singleton](rejection: R): Constraint[N, X, H, C, R, M] =
      Constraint(
        name,
        bound,
        values.keys(value),
        holder,
        claims,
        releases,
        Rejection.Of(rejection, values.held(value, holder.schema), description = None)
      )

    private def edge[A](
        eventType: EventType[?, A, ?],
        value: Path[A, A] => Paths[X, A],
        holder: Path[A, A] => Path[A, H]
    ): Edge =
      val parts = values.keys(this.value).zip(values.paths(value(Path.root))).map(Part.valued(_, _))
      Edge(eventType, Some(parts), selected(holder))

    private def selected[A](holder: Path[A, A] => Path[A, H]): Selected = Selected(this.holder, holder(Path.root))

  /** Evidence that the value `X` is a bare tag type, whose one value a claim needs no path to. */
  @implicitNotFound("Only the value of a bare tag type is claimed without a path to it, but ${X} isn't one")
  sealed trait Bare[X]:
    /** The bare tag type the value `value` is. */
    def tagType(value: X): BareTagType[?]

  /** Evidence that the value `X` is a single valued tag type, whose holder a decision model can read by a parameter. */
  @implicitNotFound("Only the holder of a value of one valued tag type is read, but ${X} isn't one")
  sealed trait Single[X]

  object Single:
    given [K <: String, V] => Single[TagType[K, V]] = new Single[TagType[K, V]] {}

  object Bare:
    given [K <: String] => Bare[BareTagType[K]]:
      override def tagType(value: BareTagType[K]): BareTagType[?] = value

  /** Evidence that `X` is a valued tag type or a tuple of up to three, or a bare tag type, which a value can be made
    * of, with the schema its rejection's data is written in.
    */
  @implicitNotFound(
    "A constraint's value is a valued tag type, a tuple of up to three of them, or a bare tag type, but ${X} isn't"
  )
  sealed trait Values[X]:
    /** The valued tag types a value is made of, in order: none for a bare tag type. */
    def keys(value: X): List[TagType[?, ?]]

    /** The paths a claim or release selects a value through, one per valued tag type, in order. */
    def paths[A](paths: Paths[X, A]): List[Path[A, ?]]

    /** `{"value": …, "holder": …}`, where the value of several tag types is an object with a key for each, and that of
      * a bare tag type is left out.
      */
    def held[H](value: X, holder: Json.Primitive.Text[H]): Json[Held[Value[X], H]]

  object Values:
    given bare: [K <: String] => Values[BareTagType[K]]:
      override def keys(value: BareTagType[K]): List[TagType[?, ?]] = Nil

      override def paths[A](paths: Paths[BareTagType[K], A]): List[Path[A, ?]] = Nil

      override def held[H](value: BareTagType[K], holder: Json.Primitive.Text[H]): Json[Held[Unit, H]] =
        given Convert[H, Held[Unit, H]]:
          override def to(holder: H): Held[Unit, H] = Held((), holder)
          override def from(held: Held[Unit, H]): H = held.holder
        field("holder", holder).toRecord.to[Held[Unit, H]]

    given one: [K <: String, V] => Values[TagType[K, V]]:
      override def keys(value: TagType[K, V]): List[TagType[?, ?]] = List(value)

      override def paths[A](paths: Paths[TagType[K, V], A]): List[Path[A, ?]] = List(paths)

      override def held[H](value: TagType[K, V], holder: Json.Primitive.Text[H]): Json[Held[V, H]] =
        (field("value", value.schema) :* field("holder", holder)).to[Held[V, H]]

    given two: [K1 <: String, V1, K2 <: String, V2] => Values[(TagType[K1, V1], TagType[K2, V2])]:
      override def keys(value: (TagType[K1, V1], TagType[K2, V2])): List[TagType[?, ?]] = List(value._1, value._2)

      override def paths[A](paths: Paths[(TagType[K1, V1], TagType[K2, V2]), A]): List[Path[A, ?]] =
        val (first, second) = paths
        List(first, second)

      override def held[H](
          value: (TagType[K1, V1], TagType[K2, V2]),
          holder: Json.Primitive.Text[H]
      ): Json[Held[(V1, V2), H]] =
        given Convert[(V1, V2, H), Held[(V1, V2), H]]:
          override def to(written: (V1, V2, H)): Held[(V1, V2), H] =
            Held((written._1, written._2), written._3)
          override def from(held: Held[(V1, V2), H]): (V1, V2, H) = (held.value._1, held.value._2, held.holder)
        val (first, second) = value
        val record = field(first.name, first.schema) :* field(second.name, second.schema)
        (field("value", record) :* field("holder", holder)).to[Held[(V1, V2), H]]

    given three: [K1 <: String, V1, K2 <: String, V2, K3 <: String, V3]
        => Values[(TagType[K1, V1], TagType[K2, V2], TagType[K3, V3])]:
      override def keys(value: (TagType[K1, V1], TagType[K2, V2], TagType[K3, V3])): List[TagType[?, ?]] =
        List(value._1, value._2, value._3)

      override def paths[A](paths: Paths[(TagType[K1, V1], TagType[K2, V2], TagType[K3, V3]), A]): List[Path[A, ?]] =
        val (first, second, third) = paths
        List(first, second, third)

      override def held[H](
          value: (TagType[K1, V1], TagType[K2, V2], TagType[K3, V3]),
          holder: Json.Primitive.Text[H]
      ): Json[Held[(V1, V2, V3), H]] =
        given Convert[(V1, V2, V3, H), Held[(V1, V2, V3), H]]:
          override def to(written: (V1, V2, V3, H)): Held[(V1, V2, V3), H] =
            Held((written._1, written._2, written._3), written._4)
          override def from(held: Held[(V1, V2, V3), H]): (V1, V2, V3, H) =
            (held.value._1, held.value._2, held.value._3, held.holder)
        val (first, second, third) = value
        val record =
          field(first.name, first.schema) :* field(second.name, second.schema) :* field(third.name, third.schema)
        (field("value", record) :* field("holder", holder)).to[Held[(V1, V2, V3), H]]
