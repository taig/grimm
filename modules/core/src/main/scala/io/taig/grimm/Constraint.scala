package io.taig.grimm

import cats.data.NonEmptySet
import io.taig.otter.Convert
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

import scala.annotation.implicitNotFound
import scala.annotation.targetName
import scala.collection.immutable.SortedSet

/** An invariant over the claims of a value: at most one holder per value. It has a permanent literal name `N`, a value
  * made of the tag types `X` (one, or a tuple of several), a holder whose values are `H`, the names of the event types
  * that claim it `C`, as a tuple, and the name `R` of its rejection.
  *
  * It is declared on the event types that claim and release its values, never on a command. The event model registers
  * it, and the interpreter guards every command that emits one of its claims after `decide`: for each value claimed, it
  * starts from the holders at the head, applies the emitted events in order (within one event, releases before claims)
  * and checks the bound once, on the final holders. A value is matched as its printed tags.
  */
final class Constraint[N <: String, X, H, C <: Tuple, R <: String, M] private[grimm] (
    val name: N,
    private[grimm] val values: List[TagType[?, ?]],
    private[grimm] val holderType: TagType[?, H],
    private[grimm] val claims: List[Constraint.Edge],
    private[grimm] val releases: List[Constraint.Edge],
    val rejection: Rejection.Of[R, Held[Constraint.Value[X], H]]
):
  /** The holder of a value, as a decision model reads it: `UserIdentity.holder.of(i.identity)` gives an
    * `Option[UserId]`, which is how a command finds what it would otherwise create. A value that history holds twice
    * gives the holder that claimed it first. Only for a value of a single tag type.
    */
  lazy val holder: Constraint.Holder[Constraint.Key[X], Constraint.Value[X], H, M] = Constraint.Holder(this)

  /** Every claim and release, each naming its event type and the paths it selects through. */
  private[grimm] def edges: List[Constraint.Edge] = claims ++ releases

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
        if edge.value.forall(_.map(_.tag(data)) == value) then holders.filterNot(_.tag == edge.holder.tag(data))
        else holders
    claims
      .filter(_.eventType.name == eventType)
      .foldLeft(released): (holders, edge) =>
        val holder = edge.holder.tag(data)
        if edge.value.exists(_.map(_.tag(data)) == value) && !holders.exists(_.tag == holder) then
          holders :+ Constraint.Holding(holder, edge.holder.read(data))
        else holders

  /** The values an event of `eventType` with `data` claims: each as its tags and as the typed value. */
  private[grimm] def claimed(eventType: String, data: Any): List[(List[Tag], Any)] =
    claims
      .filter(_.eventType.name == eventType)
      .flatMap(_.value)
      .map(selected => (selected.map(_.tag(data)), typed(selected.map(_.read(data)))))

  /** The rejection for `value`, a [[Constraint.Value]], held by `holder`, an `H`. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def rejected(value: Any, holder: Any): Rejected[R] =
    rejection(Held(value.asInstanceOf[Constraint.Value[X]], holder.asInstanceOf[H]))

  /** A value of the constraint from its components, one per value tag type: the component itself for a single one. */
  private def typed(components: List[Any]): Any = components match
    case component :: Nil => component
    case _                => Tuple.fromArray(components.toArray[Any])

object Constraint:
  /** The name of a constraint. */
  type Name[X] <: String = X match
    case Constraint[n, ?, ?, ?, ?, ?] => n

  /** The values of a constraint whose value is made of the tag types `X`: a single tag type's values, or a tuple of the
    * values of each.
    */
  type Value[X] = X match
    case TagType[?, v] => v
    case t *: ts       => Tuple.Map[t *: ts, Component]

  type Component[T] = T match
    case TagType[?, v] => v

  /** What a claim selects its value through in an event's data `A`: a path for each of the tag types `X`. */
  type Paths[X, A] = X match
    case TagType[?, v] => Path[A, v]
    case t *: ts       => Tuple.Map[t *: ts, [c] =>> Path[A, Component[c]]]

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
  @implicitNotFound("The command emits none of the event types that claim under this constraint, ${C}, only ${E}")
  sealed trait Guards[C <: Tuple, E]

  object Guards:
    given [C <: Tuple, E] => (Overlaps[C, E] =:= true) => Guards[C, E] = new Guards[C, E] {}

  /** One holder of a value: its tag, as the value is matched, and the typed holder. */
  final private[grimm] case class Holding(tag: Tag, holder: Any)

  /** A claim or release by `eventType`: the paths it selects the value's tags through, one per value tag type, unless
    * it releases by holder, and the path of the holder.
    */
  final private[grimm] class Edge(
      val eventType: EventType[?, ?, ?],
      val value: Option[List[Selected]],
      val holder: Selected
  ):
    /** Every path this claim or release selects a tag through. */
    def selected: List[Selected] = value.toList.flatten :+ holder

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
    override def by: TagType[?, ?] = constraint.values.head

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

  /** A constraint being declared, before it has its rejection. */
  final class Builder[N <: String, X, H, C <: Tuple, M] private[grimm] (
      name: N,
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
    ): Builder[N, X, H, Tuple.Append[C, EN], M] =
      Builder(name, this.value, values, this.holder, claims :+ edge(eventType, Some(value), holder), releases)

    /** Events of `eventType` release the value at the paths `value` from the holder at the path `holder`. */
    def releasedBy[EN <: String, A, T](eventType: EventType[EN, A, T])(
        value: Path[A, A] => Paths[X, A],
        holder: Path[A, A] => Path[A, H]
    ): Builder[N, X, H, C, M] =
      Builder(name, this.value, values, this.holder, claims, releases :+ edge(eventType, Some(value), holder))

    /** Events of `eventType` release every value the holder at the path `holder` holds:
      * `.releasedBy(userErased)(holder = _.user)`. The event only has to carry the holder's tag.
      */
    @targetName("releasedByHolder")
    def releasedBy[EN <: String, A, T](eventType: EventType[EN, A, T])(
        holder: Path[A, A] => Path[A, H]
    ): Builder[N, X, H, C, M] =
      Builder(name, value, values, this.holder, claims, releases :+ edge(eventType, None, holder))

    /** The constraint, whose rejection is named `rejection` and carries the value and the holder already holding it. */
    def rejects[R <: String & Singleton](rejection: R): Constraint[N, X, H, C, R, M] =
      Constraint(
        name,
        values.tagTypes(value),
        holder,
        claims,
        releases,
        Rejection.Of(rejection, values.held(value, holder.schema), description = None)
      )

    private def edge[A](
        eventType: EventType[?, A, ?],
        value: Option[Path[A, A] => Paths[X, A]],
        holder: Path[A, A] => Path[A, H]
    ): Edge =
      Edge(
        eventType,
        value.map(select => values.tagTypes(this.value).zip(values.paths(select(Path.root))).map(Selected(_, _))),
        Selected(this.holder, holder(Path.root))
      )

  /** Evidence that `X` is a tag type or a tuple of up to three, which a value can be made of, with the schema its
    * rejection's data is written in.
    */
  @implicitNotFound("A constraint's value is a valued tag type or a tuple of up to three of them, but ${X} isn't")
  sealed trait Values[X]:
    /** The tag types a value is made of, in order. */
    def tagTypes(value: X): List[TagType[?, ?]]

    /** The paths a claim or release selects a value through, one per tag type, in order. */
    def paths[A](paths: Paths[X, A]): List[Path[A, ?]]

    /** `{"value": …, "holder": …}`, where the value of several tag types is an object with a key for each. */
    def held[H](value: X, holder: Json.Primitive.Text[H]): Json[Held[Value[X], H]]

  object Values:
    given one: [K <: String, V] => Values[TagType[K, V]]:
      override def tagTypes(value: TagType[K, V]): List[TagType[?, ?]] = List(value)

      override def paths[A](paths: Paths[TagType[K, V], A]): List[Path[A, ?]] = List(paths)

      override def held[H](value: TagType[K, V], holder: Json.Primitive.Text[H]): Json[Held[V, H]] =
        (field("value", value.schema) :* field("holder", holder)).to[Held[V, H]]

    given two: [K1 <: String, V1, K2 <: String, V2] => Values[(TagType[K1, V1], TagType[K2, V2])]:
      override def tagTypes(value: (TagType[K1, V1], TagType[K2, V2])): List[TagType[?, ?]] = List(value._1, value._2)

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
      override def tagTypes(value: (TagType[K1, V1], TagType[K2, V2], TagType[K3, V3])): List[TagType[?, ?]] =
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
