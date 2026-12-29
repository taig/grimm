package io.taig.grimm.prototype

// PROTOTYPE, throwaway: the declarations and lookup calls of Agreement (scenario-store's tests) as of main, generated,
// in the variant nominal

import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Bound
import io.taig.grimm.Bounds
import io.taig.grimm.Circle
import io.taig.grimm.Contains
import io.taig.grimm.ContainsNone
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.Equal

import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Near
import io.taig.grimm.Overlaps
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Point
import io.taig.grimm.Range
import io.taig.grimm.StartsWith
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection

import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.*
import zio.Task
import zio.ZIO
import zio.interop.catz.*

import java.time.Instant

object Agreement:
  final case class Label(
      item: String,
      label: Option[String],
      size: Int,
      tags: List[String],
      flagged: Boolean,
      groups: List[List[String]],
      start: Option[Instant],
      place: Option[Point] = None,
      slot: Option[Slot] = None
  )

  final case class Labels(
      label: Option[String],
      size: Int,
      tags: List[String],
      flagged: Boolean,
      groups: List[List[String]],
      start: Option[Instant],
      place: Option[Point] = None,
      slot: Option[Slot] = None
  )

  /** A span of time, from `from` up to, but excluding, `until`. */
  final case class Slot(from: Instant, until: Instant)

  /** Otter's `Instant`, written as a JSON Schema `date-time`. */
  val instant: Json[Instant] = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  given Metadata[Unit] = metadata(RNil)

  val slot: Json.Record[Slot] =
    // Two fields of the widened `Json[Instant]` crash the compiler when appended, so they take otter's own type
    val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant
    (field("from", instant) :* field("until", instant)).to[Slot]

  val Item = tagType("Item", string)

  val labelled = event("Labelled")(
    (field("item", string) :*
      field("label", string).nullable :*
      field("size", int) :*
      field("tags", collection.list(string)) :*
      field("flagged", boolean) :*
      field("groups", collection.list(collection.list(string))) :*
      field("start", instant).nullable :*
      field("place", Point.schema).nullable :*
      field("slot", slot).nullable).to[Label]
  ).tags(event => Item.of(event.item))

  val labels: Json.Record[Labels] =
    (field("label", string).nullable :*
      field("size", int) :*
      field("tags", collection.list(string)) :*
      field("flagged", boolean) :*
      field("groups", collection.list(collection.list(string))) :*
      field("start", instant).nullable :*
      field("place", Point.schema).nullable :*
      field("slot", slot).nullable).to[Labels]

  /** The labels `label` sets. */
  def labelsOf(label: Label): Labels =
    Labels(label.label, label.size, label.tags, label.flagged, label.groups, label.start, label.place, label.slot)

  val Labelling = projection("Labelling", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Labelled extends NominalReadModel(Labelling, labels, version = 1, Inline):
    val byLabel = lookup("byLabel")(state => Equal(state.label, string)).list
    val bySize = lookup("bySize")(state => Equal(state.size, int)).list
    val byBoth = lookup("byBoth")(state => (Equal(state.label, string), Equal(state.size, int))).list
    val theOne = lookup("theOne")(state => (Equal(state.label, string), Equal(state.size, int))).single
    val sized = lookup("sized")(state => Range(state.size, int)).list
    val labelWithin = lookup("labelWithin")(state => Range(state.label, string)).list
    val tagged = lookup("tagged")(state => Contains(state.tags, string)).list
    val taggedSized = lookup("taggedSized")(state => (Equal(state.size, int), Contains(state.tags, string))).list
    val grouped = lookup("grouped")(state => Contains(state.groups, collection.list(string))).list
    val everyone = lookup("everyone")(_ => EmptyTuple).paged
    val labelAscending = lookup("labelAscending")(state => Ascending(state.label, string)).paged
    val labelDescending = lookup("labelDescending")(state => Descending(state.label, string)).paged
    val sizedAscending = lookup("sizedAscending")(state => (Range(state.size, int), Ascending(state.size, int))).paged
    val flaggedDescending = lookup("flaggedDescending")(state => (Descending(state.flagged, boolean), Contains(state.tags, string))).paged
    val startsAt = lookup("startsAt")(state => Equal(state.start, instant)).list
    val startWithin = lookup("startWithin")(state => Range(state.start, instant)).list
    val startAscending = lookup("startAscending")(state => Ascending(state.start, instant)).paged
    val startDescending = lookup("startDescending")(state => Descending(state.start, instant)).paged
    val sizedByStart = lookup("sizedByStart")(state => (Range(state.size, int), Descending(state.start, instant))).paged

  /** The labels again, under another name, for the nearness and overlap lookups: each lookup lengthens the type of the
    * read model that declares it, and the compiler takes far longer for one long read model than for two short ones.
    */
  val Placing = projection("Placing", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Placed extends NominalReadModel(Placing, labels, version = 1, Inline):
    val nearby = lookup("nearby")(state => Near(state.place)).list
    val nearbySized = lookup("nearbySized")(state => (Equal(state.size, int), Near(state.place))).paged
    val nearbyWithin = lookup("nearbyWithin")(state => (Near(state.place), Range(state.size, int))).paged
    val during = lookup("during")(state => Overlaps(state.slot)(_.from, _.until)).list
    val duringByStart = lookup("duringByStart")(state => (Equal(state.size, int), Overlaps(state.slot)(_.from, _.until), Ascending(state.start, instant))).paged

  /** The labels once more, for lookups with several orderings. */
  val Sorting = projection("Sorting", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Sorted extends NominalReadModel(Sorting, labels, version = 1, Inline):
    val labelByStart = lookup("labelByStart")(state => (Ascending(state.label, string), Descending(state.start, instant))).paged
    val flaggedBySizeByLabel = lookup("flaggedBySizeByLabel")(state => (Descending(state.flagged, boolean), Ascending(state.size, int), Descending(state.label, string))).paged

  /** The labels once more, for lookups by the beginnings of texts. */
  val Finding = projection("Finding", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Found extends NominalReadModel(Finding, labels, version = 1, Inline):
    val beginning = lookup("beginning")(state => StartsWith(state.tags, string)).list
    val beginningSized = lookup("beginningSized")(state => (Equal(state.size, int), StartsWith(state.tags, string), Descending(state.label, string))).paged

  /** The labels once more, for lookups by what a row doesn't hold. */
  val Leaving = projection("Leaving", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Remaining extends NominalReadModel(Leaving, labels, version = 1, Inline):
    val untagged = lookup("untagged")(state => ContainsNone(state.tags, string)).list
    val ungrouped = lookup("ungrouped")(state => ContainsNone(state.groups, collection.list(string))).list
    val untaggedNearby = lookup("untaggedNearby")(state => (Near(state.place), ContainsNone(state.tags, string))).paged
    val untaggedSized = lookup("untaggedSized")(state => (Equal(state.size, int), ContainsNone(state.tags, string), Descending(state.label, string))).paged

  val label = command[Label]("Label")
    .emits(labelled)
    .decide((input, _, _, _) => Right(Accept(List(labelled(input)), ())))

  val model = NominalModel((Labelled, Placed, Sorted, Found, Remaining))

  type Of = ReplicaStore[Task, model.type, NominalLooks]

  type Row = Lookup.Row[String, Labels]

  /** Text that sorts one way by UTF-16 code unit and another by code point: `ﬁ` is U+FB01, above the surrogates that
    * encode `😀`, U+1F600.
    */
  val texts: List[String] = List("a", "B", "b", "é", "ﬁ", "😀", "a😀", "aﬁ", "")

  val sizes: List[Int] = List(0, 1, 2)

  /** What tags may begin with: nothing, no text, one, or several, which one tag may all begin with. */
  val beginnings: List[List[String]] =
    Nil :: List("") :: List("absent") :: texts
      .map(List(_)) ++ List(List("a", "b"), List("a😀", "a"), List("", "B", "B"))

  /** What tags may hold none of: nothing, one, or several, some of them held by no row. */
  val withouts: List[List[String]] =
    Nil :: List("absent") :: texts
      .map(List(_)) ++ List(List("a", "b"), List("a😀", "absent"), List("", "B", "B"), texts)

  /** Date-times whose text, as `Instant` writes it, has none, three, six or nine fraction digits, so it sorts `.5Z`
    * before `Z` and isn't chronological, some only apart below the microsecond, and the first and last that every store
    * holds.
    */
  val instants: List[Instant] = List(
    "0001-01-01T00:00:00Z",
    "2024-01-01T09:59:59.999999999Z",
    "2024-01-01T10:00:00Z",
    "2024-01-01T10:00:00.000000500Z",
    "2024-01-01T10:00:00.000001Z",
    "2024-01-01T10:00:00.000001999Z",
    "2024-01-01T10:00:00.250Z",
    "2024-01-01T10:00:00.500Z",
    "9999-12-31T23:59:59.999999999Z"
  ).map(Instant.parse)

  /** Date-times no two stores compare alike: before the year 1 and after the year 9999. */
  val incomparable: List[Instant] = List("0000-12-31T23:59:59Z", "+10000-01-01T00:00:00Z").map(Instant.parse)

  /** The date-times spans start and end at: some only apart below the microsecond, so a span between them is empty. */
  val ends: List[Instant] = List(
    "2024-01-01T09:59:59.999999999Z",
    "2024-01-01T10:00:00Z",
    "2024-01-01T10:00:00.000000500Z",
    "2024-01-01T10:00:00.000001Z",
    "2024-01-01T10:00:00.500Z"
  ).map(Instant.parse)

  /** Points on a grid around the centers, symmetric about them, at the poles and on both sides of the antimeridian, and
    * two so close to the equator and the prime meridian that the square of the distance rounds to zero.
    */
  val points: List[Point] =
    (List(-90.0, -45.0, 0.0, 0.5, 45.0, 89.5, 90.0), List(-180.0, -90.0, -0.5, 0.0, 0.5, 90.0, 180.0))
      .mapN(Point(_, _)) ++ List(Point(1e-200, 0), Point(0, -1e-200))

  /** Circles around grid points, of no radius, of the distances between grid points, and around the whole Earth. */
  val circles: List[Circle] =
    (
      List(Point(0, 0), Point(-1e-200, 1e-200), Point(45, 90), Point(90, 0), Point(0, 180)),
      List(-1.0, 0.0, 55597.5, 5_000_000.0, 10_007_543.4, 20_015_086.8, 30_000_000.0)
    ).mapN(Circle(_, _))

  def bounds[A](values: List[A]): List[Bounds[A]] =
    val sides = None :: values.flatMap(value => List(Some(Bound.inclusive(value)), Some(Bound.exclusive(value))))
    (sides, sides).mapN(Bounds(_, _))

  /** Every page of `lookup`'s answer, `size` rows at a time, following each page's cursor. */
  private def pages(lookup: Page => Task[Paged[Row]], size: Int): Task[List[Paged[Row]]] =
    def from(page: Page): Task[List[Paged[Row]]] = lookup(page).flatMap: paged =>
      paged.next.fold(ZIO.succeed(List(paged)))(next => from(Page(size, Some(next))).map(paged :: _))
    from(Page(size))

  /** The page sizes every paged lookup is read with. */
  private val sizesOfPages: List[Int] = List(1, 2, 3)

  /** Every paged answer, read with each page size: the pages of one size after another. */
  private def paged(lookup: Page => Task[Paged[Row]]): Task[List[List[Paged[Row]]]] =
    ZIO.foreach(sizesOfPages)(pages(lookup, _))

  /** Every lookup of `Labelled`, `Placed`, `Found` and `Remaining` with every argument the generated rows can hold, and
    * one they never do.
    */
  private def answers(store: Of): Task[List[Either[Throwable, List[Row]]]] =
    val strings = "absent" :: texts
    val lookups: List[Task[List[Row]]] =
      strings.map(store.lookup(Labelled.byLabel)(_)) ++
        sizes.map(store.lookup(Labelled.bySize)(_)) ++
        (strings, sizes).mapN((label, size) => store.lookup(Labelled.byBoth)((label, size))) ++
        (strings, sizes).mapN((label, size) => store.lookup(Labelled.theOne)((label, size)).map(_.toList)) ++
        bounds(-1 :: sizes ++ List(3)).map(store.lookup(Labelled.sized)(_)) ++
        bounds(List("B", "a", "é", "😀")).map(store.lookup(Labelled.labelWithin)(_)) ++
        strings.map(store.lookup(Labelled.tagged)(_)) ++
        (sizes, strings).mapN((size, tag) => store.lookup(Labelled.taggedSized)((size, tag))) ++
        List(Nil, List("a"), List("b"), List("a", "b"), List("b", "a")).map(store.lookup(Labelled.grouped)(_)) ++
        (instants ++ incomparable).map(store.lookup(Labelled.startsAt)(_)) ++
        bounds(instants ++ incomparable).map(store.lookup(Labelled.startWithin)(_)) ++
        circles.map(store.lookup(Placed.nearby)(_)) ++
        bounds(ends ++ incomparable.take(1)).map(store.lookup(Placed.during)(_)) ++
        beginnings.map(store.lookup(Found.beginning)(_)) ++
        withouts.map(store.lookup(Remaining.untagged)(_)) ++
        List(Nil, List(Nil), List(List("a")), List(List("a", "b"), List("b"))).map(store.lookup(Remaining.ungrouped)(_))
    ZIO.foreach(lookups)(_.either)

  /** Every paged lookup of `Labelled`, `Placed`, `Sorted`, `Found` and `Remaining`, each page size's pages one after
    * another.
    */
  private def pagedAnswers(store: Of): Task[List[Either[Throwable, List[List[Paged[Row]]]]]] =
    val lookups: List[Task[List[List[Paged[Row]]]]] =
      List(
        paged(store.lookup(Labelled.everyone)((), _)),
        paged(store.lookup(Labelled.labelAscending)((), _)),
        paged(store.lookup(Labelled.labelDescending)((), _))
      ) ++
        List(Bounds.atLeast(1), Bounds.below(2)).map(bounds =>
          paged(store.lookup(Labelled.sizedAscending)(bounds, _))
        ) ++
        List("a", "").map(tag => paged(store.lookup(Labelled.flaggedDescending)(tag, _))) ++
        List(
          paged(store.lookup(Labelled.startAscending)((), _)),
          paged(store.lookup(Labelled.startDescending)((), _))
        ) ++
        List(Bounds.atLeast(1), Bounds.below(2)).map(bounds => paged(store.lookup(Labelled.sizedByStart)(bounds, _))) ++
        circles.filter(_.meters > 0).take(6).map(circle => paged(store.lookup(Placed.nearbySized)((1, circle), _))) ++
        circles
          .filter(_.meters > 0)
          .drop(6)
          .map(circle => paged(store.lookup(Placed.nearbyWithin)((circle, Bounds.atLeast(1)), _))) ++
        List(Bounds.between(ends(1), ends(4)), Bounds.at(ends(2)), Bounds()).map(bounds =>
          paged(store.lookup(Placed.duringByStart)((1, bounds), _))
        ) ++
        List(
          paged(store.lookup(Sorted.labelByStart)((), _)),
          paged(store.lookup(Sorted.flaggedBySizeByLabel)((), _))
        ) ++
        beginnings.map(texts => paged(store.lookup(Found.beginningSized)((1, texts), _))) ++
        withouts.map(texts => paged(store.lookup(Remaining.untaggedSized)((1, texts), _))) ++
        withouts.map(texts => paged(store.lookup(Remaining.untaggedNearby)((circles.last, texts), _)))
    ZIO.foreach(lookups)(_.either)

  /** The page past `after` of every paged lookup, by its name. */
  private def past(store: Of, after: Cursor): List[(String, Task[Paged[Row]])] =
    val page = Page(size = 2, Some(after))
    val around = Circle(Point(0, 0), meters = 30_000_000)
    List(
      "everyone" -> store.lookup(Labelled.everyone)((), page),
      "labelAscending" -> store.lookup(Labelled.labelAscending)((), page),
      "labelDescending" -> store.lookup(Labelled.labelDescending)((), page),
      "sizedAscending" -> store.lookup(Labelled.sizedAscending)(Bounds(), page),
      "flaggedDescending" -> store.lookup(Labelled.flaggedDescending)("a", page),
      "startAscending" -> store.lookup(Labelled.startAscending)((), page),
      "startDescending" -> store.lookup(Labelled.startDescending)((), page),
      "nearbySized" -> store.lookup(Placed.nearbySized)((1, around), page),
      "duringByStart" -> store.lookup(Placed.duringByStart)((1, Bounds()), page),
      "labelByStart" -> store.lookup(Sorted.labelByStart)((), page)
    )
