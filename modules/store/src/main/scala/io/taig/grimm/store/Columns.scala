package io.taig.grimm.store

import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.CodePoints
import io.taig.grimm.Comparison
import io.taig.grimm.Cursor
import io.taig.grimm.DateTime
import io.taig.grimm.Lookup
import io.taig.grimm.NormalForm
import io.taig.grimm.Per
import io.taig.grimm.ReadModel
import io.taig.grimm.Sphere
import io.taig.otter.JsonCirce

/** The columns a read model derives from its lookups: one per path into the state that a part uses, or that a lookup
  * counts by, in the order the paths are first used, written through the schema of what uses it first. A store writes
  * them with every row it folds, in the form that [[Comparison]] compares them in, and never asks the database to
  * compute them.
  */
private[store] object Columns:
  /** What derives each column of `readModel`. */
  def apply[S](readModel: ReadModel[?, S, ?, ?, ?]): List[Lookup.Derived[S]] =
    readModel.lookups.flatMap(_.derived).distinctBy(_.path)

  /** What derives each column of `readModel`, with what the column holds. */
  def derived[S](readModel: ReadModel[?, S, ?, ?, ?]): List[(Lookup.Derived[S], Comparison.Holds)] =
    Columns(readModel).map(derived => derived -> Comparison.holds(derived))

  /** The columns of `readModel` as a backend keeps them. */
  def backend(readModel: ReadModel[?, ?, ?, ?, ?]): List[Backend.Column] =
    derived(readModel).map((derived, holds) => Backend.Column(derived.path, holds))

  /** The first path of `readModel` that its lookups derive two different columns from, through different schemas, of
    * different values or from different paths within the value, so that the arguments for one never match the other.
    */
  def conflict(readModel: ReadModel[?, ?, ?, ?, ?]): Option[Defect.Conflicting] =
    readModel.lookups
      .flatMap(_.derived)
      .groupBy(_.path)
      .collectFirst:
        case (path, derived) if derived.map(described).distinct.sizeIs > 1 => Defect.Conflicting(readModel.id, path)

  /** What tells the column that `derived` derives apart from another one at its path. */
  private def described(derived: Lookup.Derived[?]): (Json, Comparison.Holds, List[List[String]]) =
    (Comparison.render(derived.column.schema), Comparison.holds(derived), derived.column.inner)

  /** The first path that a lookup of `readModel` compares values at that their schema doesn't write as one scalar: a
    * range, an ordering or a highest value over text, numbers, booleans or date-times is the same in every store, over
    * anything else it isn't.
    */
  def unorderable(readModel: ReadModel[?, ?, ?, ?, ?]): Option[Defect.Unorderable] =
    readModel.lookups
      .flatMap(lookup => lookup.derived.map(lookup.name -> _))
      .collectFirst:
        case (lookup, derived)
            if compares(derived) && Comparison.scalar(Comparison.render(derived.column.schema)).isEmpty =>
          Defect.Unorderable(readModel.id, lookup, derived.path)

  /** Whether the values in the column that `derived` derives are compared by their scalar order, not only by equality.
    */
  private def compares(derived: Lookup.Derived[?]): Boolean = derived match
    case part: Lookup.Part[?] =>
      part.kind match
        case Lookup.Kind.Range | Lookup.Kind.Ascending | Lookup.Kind.Descending | Lookup.Kind.Due => true
        case Lookup.Kind.Equal | Lookup.Kind.Contains | Lookup.Kind.ContainsNone | Lookup.Kind.StartsWith |
            Lookup.Kind.Near | Lookup.Kind.Overlaps =>
          false
    case _: Per.Highest[?, ?, ?] => true
    case _: Per[?, ?]            => false

  /** Where `cursor` ends as a backend seeks past it, unless it doesn't point into `lookup`'s rows: it holds a value per
    * kept-by tag type, and one per ordering, or that the row has none, of what that ordering's column holds, and a
    * date-time only within what every store holds.
    */
  def after(lookup: Lookup[?, ?, ?, ?, ?], cursor: Cursor): Option[Backend.After] =
    Option
      .when(
        cursor.key.sizeIs == lookup.readModel.projection.keptBy.size &&
          cursor.orderings.sizeIs == lookup.orderings.size
      )(lookup.orderings.map(Comparison.holds).zip(cursor.orderings))
      .flatMap(_.traverse((holds, held) => held.traverse(sought(holds, _))))
      .map(Backend.After(_, cursor.key))

  /** The `value` a cursor holds of an ordering whose column holds `holds`, as a backend compares it, if such a column
    * can hold it.
    */
  private def sought(holds: Comparison.Holds, value: Cursor.Value): Option[Json] = (holds, value) match
    case (Comparison.Holds.Text, Cursor.Value.Text(text))          => Some(Json.fromString(text))
    case (Comparison.Holds.Number, Cursor.Value.Number(number))    => Some(Json.fromBigDecimal(number))
    case (Comparison.Holds.Boolean, Cursor.Value.Boolean(boolean)) => Some(Json.fromBoolean(boolean))
    case (Comparison.Holds.Instant, Cursor.Value.Instant(instant)) =>
      DateTime.print(instant).toOption.map(Json.fromString)
    case (Comparison.Holds.Point, Cursor.Value.Point(point)) if point.latitude.isFinite && point.longitude.isFinite =>
      Some(Sphere.vector(point).json)
    case _ => None

  /** The value a cursor holds of `ordering`, whose column holds `holds`, at a row whose state is `state`: a scalar, or
    * a point, whose distance a nearness ordering orders by.
    */
  def cursor[S](ordering: Lookup.Part[S], holds: Comparison.Holds, state: S): Either[String, Option[Cursor.Value]] =
    holds match
      case Comparison.Holds.Point =>
        Comparison.written(ordering, state).traverse(Comparison.point).map(_.map(Cursor.Value.Point(_)))
      case Comparison.Holds.Instant =>
        Comparison
          .value(ordering, holds, state)
          .map(
            _.flatMap(_.asString).flatMap(DateTime.parse(_).toOption).map(Cursor.Value.Instant(_))
          )
      case _ =>
        Comparison
          .value(ordering, holds, state)
          .map: value =>
            value.flatMap: value =>
              value.asString
                .map(Cursor.Value.Text(_))
                .orElse(value.asNumber.flatMap(_.toBigDecimal).map(Cursor.Value.Number(_)))
                .orElse(value.asBoolean.map(Cursor.Value.Boolean(_)))

  /** What `counting` says of each element that a backend `counted` rows by, unless an element or a highest value
    * doesn't read through its schema.
    *
    * Elements that are told apart as JSON may be equal once they are read, such as texts that compare without their
    * case. A row's set holds only one of those that are, so each row counts for one, and their counts add up. Of such
    * elements, the one that comes first as text is kept, in whatever order the backend gives them.
    *
    * A highest number is read in its shortest form, so that it is the same whichever row it comes from.
    */
  def counts[E, C](
      counting: Lookup.Counting[?, E, C],
      counted: List[Backend.Counted]
  ): Either[String, Map[E, C]] =
    val read = [X] =>
      (schema: io.taig.otter.Json[X], json: Json) => JsonCirce.decoder(schema).decodeJson(json).leftMap(_.getMessage)
    counted
      .traverse(one => read(counting.per.element, one.element).tupleRight(one))
      .flatMap: elements =>
        elements
          .groupBy((element, _) => element)
          .values
          .toList
          .traverse: same =>
            val (element, _) = same.minBy((_, one) => one.element.noSpaces)(using CodePoints)
            val forms = same.map((_, one) => one)
            val highest = forms.flatMap(_.highest).maxOption(using Comparison.values).map(NormalForm.shortest)
            counting.said(forms.foldMap(_.count), highest)(read).tupleLeft(element)
      .map(_.toMap)
