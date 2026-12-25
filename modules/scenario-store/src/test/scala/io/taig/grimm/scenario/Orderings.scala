package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Ascending
import io.taig.grimm.Contains
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.event
import io.taig.grimm.global
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.*
import zio.Exit
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Gen
import zio.test.Spec
import zio.test.TestAspect
import zio.test.assertTrue
import zio.test.check
import zio.test.suite
import zio.test.test

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Arrays

/** The order of a lookup with several orderings: each decides between the rows that tie in those before it, rows
  * without a value come last in it, and the keys decide last, in the direction of the last one.
  *
  * What a store answers with is compared with what [[Orderings.sorted]] works out, which shares nothing with a store.
  */
object Orderings:
  final case class Song(
      id: String,
      topics: List[String],
      rating: Option[Int],
      title: Option[String],
      released: Option[Instant]
  )

  given Metadata[Unit] = metadata(RNil)

  val SongId = tagType("Song", string)

  /** Typed by otter, since a record of fields of the widened `Json[Instant]` can crash the compiler. */
  val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  val song: Json.Record[Song] =
    (field("id", string) :*
      field("topics", collection.list(string)) :*
      field("rating", int).nullable :*
      field("title", string).nullable :*
      field("released", instant).nullable).to[Song]

  val recorded = event("Recorded")(song).tags(event => SongId.of(event.id))

  val Ranking =
    projection("Ranking", by = SongId)(Song("", Nil, None, None, None)).on(recorded)((_, event) => event.data)

  /** A lookup per mix of the directions of three orderings, by the rating, the title and the release: `up` ascends,
    * `down` descends.
    */
  val Ranked = readModel(Ranking, song, version = 1, Inline)
    .lookup("upUpUp")(song =>
      (Ascending(song.rating, int), Ascending(song.title, string), Ascending(song.released, instant))
    )
    .paged
    .lookup("upUpDown")(song =>
      (Ascending(song.rating, int), Ascending(song.title, string), Descending(song.released, instant))
    )
    .paged
    .lookup("upDownUp")(song =>
      (Ascending(song.rating, int), Descending(song.title, string), Ascending(song.released, instant))
    )
    .paged
    .lookup("upDownDown")(song =>
      (Ascending(song.rating, int), Descending(song.title, string), Descending(song.released, instant))
    )
    .paged
    .lookup("downUpUp")(song =>
      (Descending(song.rating, int), Ascending(song.title, string), Ascending(song.released, instant))
    )
    .paged
    .lookup("downUpDown")(song =>
      (Descending(song.rating, int), Ascending(song.title, string), Descending(song.released, instant))
    )
    .paged
    .lookup("downDownUp")(song =>
      (Descending(song.rating, int), Descending(song.title, string), Ascending(song.released, instant))
    )
    .paged
    .lookup("downDownDown")(song =>
      (Descending(song.rating, int), Descending(song.title, string), Descending(song.released, instant))
    )
    .paged
    .lookup("byTopic")(song =>
      (Contains(song.topics, string), Descending(song.rating, int), Ascending(song.title, string))
    )
    .paged
    .lookup("titlesFirst")(song => (Ascending(song.title, string), Descending(song.rating, int)))
    .list

  /** The song recorded last, the one row of a read model without keys. */
  val Closing =
    projection("Closing", global)(Song("", Nil, None, None, None)).on(recorded)((_, event) => event.data)

  val Closed = readModel(Closing, song, version = 1, Inline)
    .lookup("sorted")(song => (Descending(song.rating, int), Ascending(song.title, string)))
    .paged

  val model = EventModel("Orderings")(
    Events(recorded),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Ranked, Closed)
  )

  type Of = Store[Task, model.type]

  type Row = Lookup.Row[String, Song]

  /** The lookups over all three orderings, by their names, each with whether its ordering by the rating, the title and
    * the release ascends.
    */
  private def mixes(store: Of): List[(String, (Boolean, Boolean, Boolean), Page => Task[Paged[Row]])] = List(
    ("upUpUp", (true, true, true), store.lookup(Ranked.upUpUp)((), _)),
    ("upUpDown", (true, true, false), store.lookup(Ranked.upUpDown)((), _)),
    ("upDownUp", (true, false, true), store.lookup(Ranked.upDownUp)((), _)),
    ("upDownDown", (true, false, false), store.lookup(Ranked.upDownDown)((), _)),
    ("downUpUp", (false, true, true), store.lookup(Ranked.downUpUp)((), _)),
    ("downUpDown", (false, true, false), store.lookup(Ranked.downUpDown)((), _)),
    ("downDownUp", (false, false, true), store.lookup(Ranked.downDownUp)((), _)),
    ("downDownDown", (false, false, false), store.lookup(Ranked.downDownDown)((), _))
  )

  /** Text by its bytes in UTF-8, which is the order of its code points. */
  private val text: Ordering[String] = (left, right) =>
    Arrays.compareUnsigned(left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8))

  private val microseconds: Ordering[Instant] = Ordering.by(_.truncatedTo(ChronoUnit.MICROS))

  /** `songs` in the order of one `value` of theirs, those without it last, and those that tie as they were before. */
  private def by[A](songs: List[Song], ascending: Boolean, ordering: Ordering[A])(
      value: Song => Option[A]
  ): List[Song] =
    val (present, absent) = songs.partition(value(_).isDefined)
    val direction = if ascending then ordering else ordering.reverse
    // `sortBy` keeps the order of what ties
    present.flatMap(song => value(song).tupleLeft(song)).sortBy(_._2)(using direction).map(_._1) ++ absent

  /** The ids of `songs` ordered by their rating, their title and their release, each ascending or not: sorted by what
    * decides last first, so that every sort leaves what it finds equal in the order of the ones before.
    */
  def sorted(songs: List[Song], rating: Boolean, title: Boolean, released: Boolean): List[String] =
    val byKey = by(songs, released, text)(song => Some(song.id))
    val byRelease = by(byKey, released, microseconds)(_.released)
    val byTitle = by(byRelease, title, text)(_.title)
    by(byTitle, rating, Ordering.Int)(_.rating).map(_.id)

  /** Texts that sort one way by UTF-16 code unit and another by code point, texts that agree in all that an index holds
    * of them, texts that do and have 10000 characters, and one text.
    */
  private val titles: List[List[String]] =
    val shared = Lengths.wide(seed = 12, size = 128)
    val long = Lengths.letters(seed = 11, size = 10000)
    List(
      List("", "a", "B", "ﬁ", "😀"),
      List(shared, shared + "a", shared + "b"),
      List(long, long + "a", long + "B"),
      List(long)
    )

  /** Date-times of which two only differ below the microsecond, so they tie. */
  private val releases: List[Instant] = List(
    "2024-01-01T10:00:00Z",
    "2024-01-01T10:00:00.000000500Z",
    "2024-01-01T10:00:00.500Z",
    "2024-01-01T10:00:01Z"
  ).map(Instant.parse)

  /** One of `values`, or none for every fourth song. */
  private def some[A](values: List[A]): Gen[Any, Option[A]] =
    Gen.weighted(Gen.none -> 1, Gen.elements(values*).map(Some(_)) -> 3)

  /** Songs, each under an id of its own, whose values are few, so that many tie: their titles are all of one kind. */
  private val songs: Gen[Any, List[Song]] =
    for
      titles <- Gen.elements(titles*)
      values <- Gen.listOfBounded(0, 16)(
        (
          Gen.elements("a", "B", "ﬁ", "😀") <*>
            Gen.listOfBounded(0, 2)(Gen.elements("sea", "love")) <*>
            some(List(1, 2)) <*>
            some(titles) <*>
            some(releases)
        ).map(Song(_, _, _, _, _))
      )
    yield values.zipWithIndex.map((song, index) => song.copy(id = s"${song.id}$index"))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    /** What `answer` finds in a fresh store that holds `songs`. */
    def seeded[A](songs: List[Song])(answer: Of => Task[A]): Task[A] =
      Conformance.store(database, model).use(store => store.seed(())(songs.map(recorded(_))*) *> answer(store))

    suite("Several orderings")(
      test("decide one after another, in every mix of directions, as rows are sorted apart from a store, page by page"):
        check(songs): songs =>
          seeded(songs): store =>
            ZIO.foreach(mixes(store)):
              case (name, (rating, title, released), lookup) =>
                ZIO
                  .foreach(List(1, 3, 100))(Conformance.walked(lookup, _))
                  .map(_.map(found => (name, found == sorted(songs, rating, title, released))))
          .map(agreed => assertTrue(agreed.flatten.filterNot(_._2) == Nil))
      ,
      test("decide between the rows that match a filter"):
        check(songs): songs =>
          seeded(songs): store =>
            ZIO.foreach(List(1, 2, 100))(Conformance.walked(store.lookup(Ranked.byTopic)("sea", _), _))
          .map: found =>
            val matching = songs.filter(_.topics.contains("sea")).map(_.copy(released = None))
            // The title is the last ordering, so the keys ascend with it
            val expected = sorted(matching, rating = false, title = true, released = true)
            assertTrue(found.forall(_ == expected))
      ,
      test("decide in the order they are written, not the one their values have in the state"):
        val songs = List(
          Song("a", Nil, Some(1), Some("x"), None),
          Song("b", Nil, Some(2), Some("y"), None),
          Song("c", Nil, Some(2), Some("x"), None),
          Song("d", Nil, Some(3), None, None),
          Song("e", Nil, None, Some("x"), None),
          Song("f", Nil, Some(1), Some("x"), None)
        )
        seeded(songs)(_.lookup(Ranked.titlesFirst)(())).map: found =>
          // The rating descends, so the keys do as well
          assertTrue(found.map(_.key) == List("c", "f", "a", "e", "b", "d"))
      ,
      test("leave whole pages to the keys, in the direction of the last one, where rows tie in all of them"):
        val present = List.tabulate(10)(index => Song(s"a$index", Nil, Some(1), Some("a"), releases.headOption))
        val absent = List.tabulate(10)(index => Song(s"b$index", Nil, None, None, None))
        seeded(absent ++ present): store =>
          (
            Conformance.walked(store.lookup(Ranked.downDownUp)((), _), size = 3),
            Conformance.walked(store.lookup(Ranked.upUpDown)((), _), size = 3)
          ).tupled
        .map: (ascending, descending) =>
          assertTrue(
            ascending == present.map(_.id) ++ absent.map(_.id),
            descending == present.map(_.id).reverse ++ absent.map(_.id).reverse
          )
      ,
      test("answer with the one row of a read model without keys, unless a cursor is at it or past it"):
        def at(rating: Int, title: Option[String]) =
          Cursor(List(Some(Cursor.Value.Number(rating)), title.map(Cursor.Value.Text(_))), Nil)
        seeded(List(Song("a", Nil, Some(2), Some("b"), None))): store =>
          def past(after: Option[Cursor]) = store.lookup(Closed.sorted)((), Page(size = 1, after))
          for
            first <- past(after = None)
            before <- ZIO.foreach(List(at(3, Some("z")), at(2, Some("a"))))(cursor => past(Some(cursor)))
            after <- ZIO.foreach(List(at(2, Some("b")), at(2, None), at(1, Some("a"))))(cursor => past(Some(cursor)))
          yield assertTrue(
            first.rows.map(_.state.id) == List("a"),
            first.next.isEmpty,
            before.forall(_ == first),
            after.forall(_ == Paged(Nil, next = None))
          )
      ,
      test("refuse a cursor that holds another number of values than there are orderings, or one of another kind"):
        val (number, title) = (Some(Cursor.Value.Number(1)), Some(Cursor.Value.Text("a")))
        val foreign = List(
          Nil,
          List(None),
          List(number),
          List(number, title, None),
          List(None, None, None),
          List(title, number),
          List(number, number),
          List(None, Some(Cursor.Value.Boolean(true)))
        )
        val fitting = List(List(number, title), List(number, None), List(None, title), List(None, None))
        seeded(List(Song("b", List("sea"), Some(1), Some("a"), None))): store =>
          def past(orderings: List[Option[Cursor.Value]]) =
            store.lookup(Ranked.byTopic)("sea", Page(size = 1, Some(Cursor(orderings, List("a")))))
          ZIO.foreach(foreign)(past(_).exit) <*> ZIO.foreach(fitting)(past(_).map(_.rows.map(_.key)))
        .map: (refused, found) =>
          assertTrue(
            refused.forall(_ == Exit.fail(Defect.ForeignCursor(Ranked.id, "byTopic"))),
            // The row ties with the first cursor, and comes past its key. It has a title, so it comes before the second
            found == List(List("b"), Nil, Nil, Nil)
          )
    ) @@ TestAspect.samples(20)
