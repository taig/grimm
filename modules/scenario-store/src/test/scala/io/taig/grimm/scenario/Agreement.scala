package io.taig.grimm.scenario

import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Bound
import io.taig.grimm.Bounds
import io.taig.grimm.Contains
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Range
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.readModel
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
  * microsecond, so their text order isn't chronological and some tie only to the microsecond, and from values inside an
  * absent `Option`, so the cases are where stores tend to disagree.
  */
object Agreement:
  final case class Label(
      item: String,
      label: Option[String],
      size: Int,
      tags: List[String],
      flagged: Boolean,
      groups: List[List[String]],
      start: Option[Instant]
  )

  final case class Labels(
      label: Option[String],
      size: Int,
      tags: List[String],
      flagged: Boolean,
      groups: List[List[String]],
      start: Option[Instant]
  )

  /** Otter's `Instant`, written as a JSON Schema `date-time`. */
  val instant: Json[Instant] = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  given Metadata[Unit] = metadata(RNil)

  val Item = tagType("Item", string)

  val labelled = event("Labelled")(
    (field("item", string) :*
      field("label", string).nullable :*
      field("size", int) :*
      field("tags", collection.list(string)) :*
      field("flagged", boolean) :*
      field("groups", collection.list(collection.list(string))) :*
      field("start", instant).nullable).to[Label]
  ).tags(e => Item.of(e.item))

  val labels: Json.Record[Labels] =
    (field("label", string).nullable :*
      field("size", int) :*
      field("tags", collection.list(string)) :*
      field("flagged", boolean) :*
      field("groups", collection.list(collection.list(string))) :*
      field("start", instant).nullable).to[Labels]

  val Labelling = projection("Labelling", by = Item)(Labels(None, 0, Nil, flagged = false, Nil, None))
    .on(labelled): (_, event) =>
      Labels(
        event.data.label,
        event.data.size,
        event.data.tags,
        event.data.flagged,
        event.data.groups,
        event.data.start
      )

  val Labelled = readModel(Labelling, labels, version = 1, Inline)
    .lookup("byLabel")(s => Equal(s.label, string))
    .list
    .lookup("bySize")(s => Equal(s.size, int))
    .list
    .lookup("byBoth")(s => (Equal(s.label, string), Equal(s.size, int)))
    .list
    .lookup("theOne")(s => (Equal(s.label, string), Equal(s.size, int)))
    .single
    .lookup("sized")(s => Range(s.size, int))
    .list
    .lookup("labelWithin")(s => Range(s.label, string))
    .list
    .lookup("tagged")(s => Contains(s.tags, string))
    .list
    .lookup("taggedSized")(s => (Equal(s.size, int), Contains(s.tags, string)))
    .list
    // An element that merely contains the argument doesn't hold it
    .lookup("grouped")(s => Contains(s.groups, collection.list(string)))
    .list
    .lookup("everyone")(_ => EmptyTuple)
    .paged
    .lookup("labelAscending")(s => Ascending(s.label, string))
    .paged
    .lookup("labelDescending")(s => Descending(s.label, string))
    .paged
    .lookup("sizedAscending")(s => (Range(s.size, int), Ascending(s.size, int)))
    .paged
    .lookup("flaggedDescending")(s => (Descending(s.flagged, boolean), Contains(s.tags, string)))
    .paged
    .lookup("startsAt")(s => Equal(s.start, instant))
    .list
    .lookup("startWithin")(s => Range(s.start, instant))
    .list
    .lookup("startAscending")(s => Ascending(s.start, instant))
    .paged
    .lookup("startDescending")(s => Descending(s.start, instant))
    .paged
    .lookup("sizedByStart")(s => (Range(s.size, int), Descending(s.start, instant)))
    .paged

  val label = command("Label", input = labelled.schema)
    .emits(labelled)
    .decide((input, _, _, _) => Right(Accept(List(labelled(input)), ())))

  val model =
    EventModel("Agreement")(Events(labelled), constraints = EmptyTuple, commands = label, readModels = Labelled)

  type Of = Store[Task, model.type]

  type Row = Lookup.Row[String, Labels]

  /** Text that sorts one way by UTF-16 code unit and another by code point: `ﬁ` is U+FB01, above the surrogates that
    * encode `😀`, U+1F600.
    */
  private val texts: List[String] = List("a", "B", "b", "é", "ﬁ", "😀", "a😀", "aﬁ", "")

  private val sizes: List[Int] = List(0, 1, 2)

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

  private val labelling: Gen[Any, Label] =
    for
      item <- Gen.listOfBounded(1, 2)(Gen.elements(texts*)).map(_.mkString)
      label <- Gen.option(Gen.elements(texts*))
      size <- Gen.elements(sizes*)
      tags <- Gen.listOfBounded(0, 3)(Gen.elements(texts*))
      flagged <- Gen.boolean
      groups <- Gen.listOfBounded(0, 2)(Gen.listOfBounded(0, 2)(Gen.elements("a", "b")))
      start <- Gen.option(Gen.elements(instants*))
    yield Label(item, label, size, tags, flagged, groups, start)

  /** Every bounds over `values`: unbounded, or bounded at each value, inclusive or exclusive, on either side. */
  private def bounds[A](values: List[A]): List[Bounds[A]] =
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

  /** Every lookup of `Labelled` with every argument the generated rows can hold, and one they never do. */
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
        bounds(instants ++ incomparable).map(store.lookup(Labelled.startWithin)(_))
    ZIO.foreach(lookups)(_.either)

  /** Every paged lookup of `Labelled`, each page size's pages one after another. */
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
        List(Bounds.atLeast(1), Bounds.below(2)).map(bounds => paged(store.lookup(Labelled.sizedByStart)(bounds, _)))
    ZIO.foreach(lookups)(_.either)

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
        absent.forall(_.isEmpty) && present.flatten.zip(present.flatten.drop(1)).forall((a, b) => !before(b, a))
      def answer(store: Of) =
        store.lookup(Labelled.startAscending)((), Page(rows.size + 1)) <*>
          store.lookup(Labelled.startDescending)((), Page(rows.size + 1))
      ZIO
        .foreach(List(left, right))(seeded(rows)(answer))
        .map: answers =>
          assertTrue(answers.forall: (ascending, descending) =>
            ordered(starts(ascending.rows), _.isBefore(_)) && ordered(starts(descending.rows), _.isAfter(_)))

    suite("Lookup kinds agree")(
      test(
        "Equal, Range and Contains, single and list, over keys and values that order differently by code unit and by code point"
      ):
        check(Gen.listOfBounded(0, 12)(labelling))(agree(answers))
      ,
      test("Ascending, Descending and none, page by page with ties and nulls, cursors included"):
        check(Gen.listOfBounded(0, 12)(labelling))(agree(pagedAnswers))
      ,
      test("the pages of a paged lookup, one after another, hold the same rows whatever their size"):
        check(Gen.listOfBounded(0, 12)(labelling))(concatenated)
      ,
      test("date-times range and order chronologically to the microsecond, whatever their fraction digits"):
        check(Gen.listOfBounded(0, 12)(labelling))(chronological)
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
