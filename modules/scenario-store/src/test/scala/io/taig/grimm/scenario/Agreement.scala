package io.taig.grimm.scenario

import cats.effect.Resource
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
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Near
import io.taig.grimm.Overlaps
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Point
import io.taig.grimm.Range
import io.taig.grimm.ReadModel
import io.taig.grimm.StartsWith
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.store.Backlog
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.*
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Gen
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.check
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.time.temporal.ChronoUnit

/** Grimm's own proof that two stores agree on every lookup kind: on generated rows, every lookup answers with the same
  * rows, in the same order, with the same pages and cursors, or fails with the same defect, on both. A lookup kind is
  * added to the closed set together with its cases here.
  *
  * Keys and values are drawn from text that orders differently by UTF-16 code unit than by code point, from few numbers
  * and booleans, so many rows tie, from date-times whose text has differing fraction digits and digits below the
  * microsecond, so their text order isn't chronological and some tie only to the microsecond, from points on a grid
  * that lie symmetrically around the centers, at the poles and on both sides of the antimeridian, so that distances tie
  * and lie on a radius, from spans that are empty or inverted, and from values inside an absent `Option`, so the cases
  * are where stores tend to disagree.
  */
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

  /** What of a label is due at its start, or at the first time a store holds if it has none. */
  final case class Chore(due: Instant, label: Option[String], size: Int, tags: List[String])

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

  object Labelled extends ReadModel(Labelling, labels, version = 1, Inline):
    val byLabel = lookup(state => Equal(state.label, string)).list
    val bySize = lookup(state => Equal(state.size, int)).list
    val byBoth = lookup(state => (Equal(state.label, string), Equal(state.size, int))).list
    val theOne = lookup(state => (Equal(state.label, string), Equal(state.size, int))).single
    val sized = lookup(state => Range(state.size, int)).list
    val labelWithin = lookup(state => Range(state.label, string)).list
    val tagged = lookup(state => Contains(state.tags, string)).list
    val taggedSized = lookup(state => (Equal(state.size, int), Contains(state.tags, string))).list
    // An element that merely contains the argument doesn't hold it
    val grouped = lookup(state => Contains(state.groups, collection.list(string))).list
    val everyone = lookup(_ => EmptyTuple).paged
    val labelAscending = lookup(state => Ascending(state.label, string)).paged
    val labelDescending = lookup(state => Descending(state.label, string)).paged
    val sizedAscending = lookup(state => (Range(state.size, int), Ascending(state.size, int))).paged
    val flaggedDescending = lookup(state => (Descending(state.flagged, boolean), Contains(state.tags, string))).paged
    val startsAt = lookup(state => Equal(state.start, instant)).list
    val startWithin = lookup(state => Range(state.start, instant)).list
    val startAscending = lookup(state => Ascending(state.start, instant)).paged
    val startDescending = lookup(state => Descending(state.start, instant)).paged
    val sizedByStart = lookup(state => (Range(state.size, int), Descending(state.start, instant))).paged

  /** The labels again, under another name, for the nearness and overlap lookups. */
  val Placing = projection("Placing", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Placed extends ReadModel(Placing, labels, version = 1, Inline):
    val nearby = lookup(state => Near(state.place)).list
    val nearbySized = lookup(state => (Equal(state.size, int), Near(state.place))).paged
    val nearbyWithin = lookup(state => (Near(state.place), Range(state.size, int))).paged
    val during = lookup(state => Overlaps(state.slot)(_.from, _.until)).list
    val duringByStart = lookup(state =>
      (Equal(state.size, int), Overlaps(state.slot)(_.from, _.until), Ascending(state.start, instant))
    ).paged

  /** The labels once more, for lookups with several orderings. */
  val Sorting = projection("Sorting", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Sorted extends ReadModel(Sorting, labels, version = 1, Inline):
    val labelByStart = lookup(state => (Ascending(state.label, string), Descending(state.start, instant))).paged
    val flaggedBySizeByLabel = lookup(state =>
      (Descending(state.flagged, boolean), Ascending(state.size, int), Descending(state.label, string))
    ).paged

  /** The labels once more, for lookups by the beginnings of texts. */
  val Finding = projection("Finding", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Found extends ReadModel(Finding, labels, version = 1, Inline):
    val beginning = lookup(state => StartsWith(state.tags, string)).list
    val beginningSized =
      lookup(state => (Equal(state.size, int), StartsWith(state.tags, string), Descending(state.label, string))).paged

  /** The labels once more, for lookups by what a row doesn't hold. */
  val Leaving = projection("Leaving", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled)((_, event) => labelsOf(event.data))

  object Remaining extends ReadModel(Leaving, labels, version = 1, Inline):
    val untagged = lookup(state => ContainsNone(state.tags, string)).list
    // An element that merely contains one of the argument isn't left out
    val ungrouped = lookup(state => ContainsNone(state.groups, collection.list(string))).list
    val untaggedNearby = lookup(state => (Near(state.place), ContainsNone(state.tags, string))).paged
    val untaggedSized =
      lookup(state => (Equal(state.size, int), ContainsNone(state.tags, string), Descending(state.label, string))).paged

  val chore: Json.Record[Chore] =
    (field("due", new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant) :*
      field("label", string).nullable :*
      field("size", int) :*
      field("tags", collection.list(string))).to[Chore]

  /** What of `label` is due. */
  def choreOf(label: Label): Chore = Chore(label.start.getOrElse(instants.head), label.label, label.size, label.tags)

  val Waiting = projection("Waiting", by = Item)(Chore(Instant.EPOCH, None, 0, Nil))
    .on(labelled)((_, event) => choreOf(event.data))

  object Awaited extends ReadModel(Waiting, chore, version = 1, Inline):
    val byTime = lookup(_ => EmptyTuple).due(state => state.due)
    val byLabel = lookup(state => Descending(state.label, string)).due(state => state.due)
    val sized = lookup(state =>
      (Range(state.size, int), Ascending(state.label, string), Contains(state.tags, string).optional)
    ).due(state => state.due)

  val label = command[Label]("Label")
    .emits(labelled)
    .decide((input, _, _, _) => Right(Accept(List(labelled(input)), ())))

  val model =
    EventModel("Agreement")(
      Events(labelled),
      constraints = EmptyTuple,
      commands = label,
      readModels = (Labelled, Placed, Sorted, Found, Remaining, Awaited)
    )

  type Of = Store[Task, model.type]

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

  val labelling: Gen[Any, Label] =
    for
      item <- Gen.listOfBounded(1, 2)(Gen.elements(texts*)).map(_.mkString)
      label <- Gen.option(Gen.elements(texts*))
      size <- Gen.elements(sizes*)
      tags <- Gen.listOfBounded(0, 3)(Gen.elements(texts*))
      flagged <- Gen.boolean
      groups <- Gen.listOfBounded(0, 2)(Gen.listOfBounded(0, 2)(Gen.elements("a", "b")))
      start <- Gen.option(Gen.elements(instants*))
      place <- Gen.option(Gen.elements(points*))
      slot <- Gen.option((Gen.elements(ends*) <*> Gen.elements(ends*)).map(Slot(_, _)))
    yield Label(item, label, size, tags, flagged, groups, start, place, slot)

  /** Every bounds over `values`: unbounded, or bounded at each value, inclusive or exclusive, on either side. */
  def bounds[A](values: List[A]): List[Bounds[A]] =
    val sides = None :: values.flatMap(value => List(Some(Bound.inclusive(value)), Some(Bound.exclusive(value))))
    (sides, sides).mapN(Bounds(_, _))

  /** Every page of `lookup`'s answer, `size` rows at a time, following each page's cursor. */
  private def pages[R](lookup: Page => Task[Paged[R]], size: Int): Task[List[Paged[R]]] =
    def from(page: Page): Task[List[Paged[R]]] = lookup(page).flatMap: paged =>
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

  /** Every lookup of `Awaited` at every time, those that no store holds as well: each page size's pages one after
    * another, and how much is due and due later.
    */
  private def dues(
      store: Of
  ): Task[List[Either[Throwable, (List[List[Paged[Lookup.Row[String, Chore]]]], Backlog)]]] =
    val lookups = (instants ++ incomparable).flatMap: at =>
      val sized = (List(Bounds(), Bounds.atLeast(1)), None :: List("a", "absent").map(Some(_))).mapN((_, _, at))
      List(
        ZIO.foreach(sizesOfPages)(pages(store.lookup(Awaited.byTime)(at, _), _)) <*> store.backlog(Awaited.byTime)(at),
        ZIO.foreach(sizesOfPages)(pages(store.lookup(Awaited.byLabel)(at, _), _)) <*> store.backlog(Awaited.byLabel)(at)
      ) ++ sized.map: arguments =>
        ZIO.foreach(sizesOfPages)(pages(store.lookup(Awaited.sized)(arguments, _), _)) <*>
          store.backlog(Awaited.sized)(arguments)
    ZIO.foreach(lookups)(_.either)

  /** Cursors no page ever ended at, as an application may be handed them, printed: with no ordering's value, one and
    * two, of every kind, at the edges of what a store holds and past them, and with keys of the wrong size or that no
    * row has.
    */
  private val tampered: List[String] =
    val texts = List("a", "\u0000", "a\u0000b", "\uffff", "2024-01-01T10:00:00Z").map(Cursor.Value.Text(_))
    val numbers = List(
      "1.5",
      "9.99e131071",
      "1e131072",
      "-1e131072",
      "1e-16383",
      "1e-16384",
      "0e131072",
      "0e-16384",
      "1e2147483647",
      "1e-2147483647"
    ).map(number => Cursor.Value.Number(BigDecimal(number)))
    val instants = (incomparable ++ List(Instant.MIN, Instant.MAX, Instant.EPOCH)).map(Cursor.Value.Instant(_))
    val points = List(
      Point(1e-200, 0),
      Point(0, -1e-200),
      Point(Double.MinPositiveValue, Double.MinPositiveValue),
      Point(Double.MaxValue, Double.MinValue),
      Point(Double.NaN, 0)
    ).map(Cursor.Value.Point(_))
    val values = None :: (texts ++ numbers ++ List(Cursor.Value.Boolean(true)) ++ instants ++ points).map(Some(_))
    val orderings = Nil :: values.flatMap: value =>
      List(List(value), List(value, None), List(None, value), List(Some(Cursor.Value.Text("a")), value))
    val keys = List(Nil, List("a"), List("a", "a"), List("\u0000"), List("a\u0000"), List("4711"))
    (orderings, keys).mapN(Cursor(_, _).print)

  /** The page past `after` of every paged lookup, by its name. */
  private def past(store: Of, after: Cursor): List[(String, Task[Paged[?]])] =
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
      "labelByStart" -> store.lookup(Sorted.labelByStart)((), page),
      "due" -> store.lookup(Awaited.byTime)(instants.last, page),
      "dueByLabel" -> store.lookup(Awaited.byLabel)(instants.last, page)
    )

  /** The cases that hold `left` and `right`, a fresh store each, to the same answers. */
  def apply(left: Resource[Task, Of], right: Resource[Task, Of]): Spec[Any, Throwable] =
    def seeded[A](rows: List[Label])(answer: Of => Task[A])(acquire: Resource[Task, Of]): Task[A] =
      acquire.use(store => ZIO.foreachDiscard(rows)(row => store.seed(())(labelled(row))) *> answer(store))

    def agree[A](answer: Of => Task[A])(rows: List[Label]): Task[TestResult] =
      (seeded(rows)(answer)(left) <*> seeded(rows)(answer)(right)).map((left, right) => assertTrue(left == right))

    /** Whether every page size's pages, one after another, hold the same rows, as one store answers them. */
    def concatenated(rows: List[Label]): Task[TestResult] =
      seeded(rows)(pagedAnswers)(left).map: answers =>
        val whole = answers.map(_.map(_.map(_.flatMap(_.rows)).distinct))
        assertTrue(whole.forall(_.exists(_.sizeIs == 1)))

    /** Whether both stores answer date-time orderings chronologically to the microsecond, rows without one last. */
    def chronological(rows: List[Label]): Task[TestResult] =
      def starts(rows: List[Row]): List[Option[Instant]] = rows.map(_.state.start.map(_.truncatedTo(ChronoUnit.MICROS)))
      def ordered(starts: List[Option[Instant]], before: (Instant, Instant) => Boolean): Boolean =
        val (present, absent) = starts.span(_.isDefined)
        absent.forall(_.isEmpty) &&
        present.flatten.zip(present.flatten.drop(1)).forall((earlier, later) => !before(later, earlier))
      def answer(store: Of) =
        store.lookup(Labelled.startAscending)((), Page(rows.size + 1)) <*>
          store.lookup(Labelled.startDescending)((), Page(rows.size + 1))
      ZIO
        .foreach(List(left, right))(seeded(rows)(answer))
        .map: answers =>
          assertTrue(answers.forall: (ascending, descending) =>
            ordered(starts(ascending.rows), _.isBefore(_)) && ordered(starts(descending.rows), _.isAfter(_)))

    /** Whether both stores find exactly the points within each circle and order them by their distance from its center,
      * as the haversine formula measures it, to a millimeter.
      */
    def haversine(rows: List[Label]): Task[TestResult] =
      def distance(from: Point, to: Point): Double =
        val (fromLatitude, toLatitude) = (math.toRadians(from.latitude), math.toRadians(to.latitude))
        val (latitudes, longitudes) = (toLatitude - fromLatitude, math.toRadians(to.longitude - from.longitude))
        val halfChordSquared = math.pow(math.sin(latitudes / 2), 2) +
          math.cos(fromLatitude) * math.cos(toLatitude) * math.pow(math.sin(longitudes / 2), 2)
        2 * 6371008.8 * math.asin(math.min(1, math.sqrt(halfChordSquared)))
      def answer(store: Of) = ZIO.foreach(circles)(circle => store.lookup(Placed.nearby)(circle).map(circle -> _))
      ZIO
        .foreach(List(left, right))(seeded(rows)(answer))
        .map: answers =>
          assertTrue(answers.forall(_.forall: (circle, found) =>
            val distances = found.flatMap(_.state.place).map(distance(circle.center, _))
            // A later label of an item replaces the row of its earlier ones
            val near =
              rows.groupMapReduce(_.item)(_.place)((_, last) => last).values.flatten.map(distance(circle.center, _))
            distances.zip(distances.drop(1)).forall((nearer, farther) => nearer <= farther + 1e-3) &&
            near.count(_ <= circle.meters - 1e-3) <= found.size &&
            found.size <= near.count(_ <= circle.meters + 1e-3)))

    suite("Lookup kinds agree")(
      test(
        "Equal, Range, Contains, ContainsNone, StartsWith, Near and Overlaps, single and list, over keys and values that order differently by code unit and by code point"
      ):
        check(Gen.listOfBounded(0, 12)(labelling))(agree(answers))
      ,
      test("Ascending, Descending, Near and none, page by page with ties and nulls, cursors included"):
        check(Gen.listOfBounded(0, 12)(labelling))(agree(pagedAnswers))
      ,
      test("what is due, page by page with ties and nulls, and how much is due and due later, at every time"):
        check(Gen.listOfBounded(0, 12)(labelling))(agree(dues))
      ,
      test("the pages of a paged lookup, one after another, hold the same rows whatever their size"):
        check(Gen.listOfBounded(0, 12)(labelling))(concatenated)
      ,
      test("date-times range and order chronologically to the microsecond, whatever their fraction digits"):
        check(Gen.listOfBounded(0, 12)(labelling))(chronological)
      ,
      test("Near finds the points within a circle, nearest first, as the haversine formula measures them"):
        check(Gen.listOfBounded(0, 12)(labelling))(haversine)
      ,
      test("a cursor that no page ended at doesn't read, is foreign, or pages alike, and never fails a statement"):
        val rows = List(
          Label("a", Some("a"), 1, List("a"), flagged = true, Nil, Some(Instant.EPOCH), Some(Point(0, 0))),
          Label("b", None, 1, List("a"), flagged = false, Nil, None, Some(Point(1, 1))),
          Label("c", Some("b"), 1, List("a"), flagged = false, Nil, Some(instants.last), Some(Point(0, 1e-200)))
        )
        val cursors = tampered.mapFilter(printed => Cursor.parse(printed).tupleLeft(printed))
        def answer(store: Of): Task[List[((String, String), Either[Throwable, Paged[?]])]] =
          ZIO
            .foreach(cursors)((printed, cursor) =>
              ZIO.foreach(past(store, cursor))((name, answer) => answer.either.map((name, printed) -> _))
            )
            .map(_.flatten)
        (seeded(rows)(answer)(left) <*> seeded(rows)(answer)(right)).map: (left, right) =>
          val disagreements = left.zip(right).filter((left, right) => left != right)
          val failures = (left ++ right).collect:
            case (asked, Left(error)) if (error match
                  case Defect.ForeignCursor(_, _) => false
                  case _                          => true
                ) =>
              asked -> error.getMessage.take(200)
          assertTrue(cursors.nonEmpty, failures.isEmpty, disagreements.isEmpty)
      ,
      test("a date-time outside the years 1 to 9999 refuses the fold alike"):
        def reason(start: Instant)(acquire: Resource[Task, Of]): Task[Option[String]] =
          val row = Label("a", None, 0, Nil, flagged = false, Nil, Some(start))
          seeded(List(row))(_ => ZIO.unit)(acquire).either.map(_.left.toOption.collect:
            case refused: Defect.Unfoldable => refused.reason)
        ZIO
          .foreach(incomparable)(start => reason(start)(left) <*> reason(start)(right))
          .map(reasons => assertTrue(reasons.forall((left, right) => left.isDefined && left == right)))
    ) @@ TestAspect.samples(20)
