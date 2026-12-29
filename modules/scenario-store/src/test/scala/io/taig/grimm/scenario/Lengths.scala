package io.taig.grimm.scenario

import io.taig.grimm.Ascending
import io.taig.grimm.Async
import io.taig.grimm.Bounds
import io.taig.grimm.Contains
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Overlaps
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Range
import io.taig.grimm.ReadModel
import io.taig.grimm.event
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Refusals.given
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
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import scala.util.Random

/** Tags, keys and what a lookup compares, at the longest that fits an entry of an index in Postgres, and longer, as
  * every store takes and refuses them (ADR 0039). All of it is drawn at random, so Postgres can't compress it into an
  * entry it otherwise wouldn't fit.
  */
object Lengths:
  /** `size` letters and digits of one byte each. */
  def letters(seed: Int, size: Int): String = Random(seed).alphanumeric.take(size).mkString

  /** `size` characters of four bytes each. */
  def wide(seed: Int, size: Int): String =
    val random = Random(seed)
    Iterator.continually(String(Character.toChars(0x10000 + random.nextInt(0x100000)))).take(size).mkString

  /** An integer of `size` significant digits. */
  def digits(seed: Int, size: Int): BigInt =
    val random = Random(seed)
    BigInt(List.fill(size)(1 + random.nextInt(9)).mkString)

  /** Values of tags in 512 bytes, which is as long as they get, and in at least one more. */
  val longest: List[String] = List(letters(seed = 1, size = 512), wide(seed = 2, size = 128))
  val tooLong: List[String] =
    List(letters(seed = 1, size = 513), wide(seed = 2, size = 128) + "a", "a" * 513, letters(seed = 3, size = 9600))

  /** A page of a book, with as many texts, numbers, documents and spans as its lookups join in one index. */
  final case class Leaf(
      id: String,
      title: String,
      genre: String,
      author: String,
      editor: String,
      printer: String,
      price: BigDecimal,
      facts: List[(String, String)],
      words: List[String],
      loan: Loan
  )

  /** A span of time, from `from` up to, but excluding, `until`. */
  final case class Loan(from: Instant, until: Instant)

  val LeafId = tagType("Leaf", string)

  val loan: Json.Record[Loan] =
    val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant
    (field("from", instant) :* field("until", instant)).to[Loan]

  val leaf: Json.Record[Leaf] =
    (field("id", string) :*
      field("title", string) :*
      field("genre", string) :*
      field("author", string) :*
      field("editor", string) :*
      field("printer", string) :*
      field("price", bigDecimal) :*
      field("facts", dictionary.list(string)) :*
      field("words", collection.list(string)) :*
      field("loan", loan)).to[Leaf]

  val turned = event("Turned")(leaf).tags(event => LeafId.of(event.id))

  val Turning = projection("Turning", by = LeafId)(
    Leaf("", "", "", "", "", "", 0, Nil, Nil, Loan(Instant.EPOCH, Instant.EPOCH))
  ).on(turned)((_, event) => event.data)

  /** Every index joins more texts than fit one of its entries whole. */
  object Leaves extends ReadModel(Turning, leaf, version = 1, Inline):
    val ordered = lookup(state =>
      (
        Equal(state.title, string),
        Equal(state.genre, string),
        Equal(state.price, bigDecimal),
        Equal(state.facts, dictionary.list(string)),
        Range(state.author, string),
        Range(state.editor, string),
        Descending(state.printer, string)
      )
    ).list
    val worded = lookup(state =>
      (
        Equal(state.title, string),
        Equal(state.genre, string),
        Equal(state.author, string),
        Equal(state.editor, string),
        Equal(state.printer, string),
        Contains(state.words, string)
      )
    ).list
    val during = lookup(state =>
      (
        Equal(state.title, string),
        Equal(state.genre, string),
        Equal(state.author, string),
        Equal(state.editor, string),
        Equal(state.price, bigDecimal),
        Overlaps(state.loan)(_.from, _.until)
      )
    ).list
    val sorted = lookup(state =>
      (
        Ascending(state.title, string),
        Descending(state.genre, string),
        Ascending(state.author, string),
        Descending(state.editor, string),
        Ascending(state.printer, string),
        Descending(state.price, bigDecimal)
      )
    ).paged

  /** The same rows, delivered asynchronously, where a row that is refused would stop the runner for good. */
  val Shelving = projection("Shelving", by = LeafId)("").on(turned)((_, event) => event.data.title)

  val Shelved = readModel(Shelving, string, version = 1, Async)

  val leaves = EventModel("Lengths")(
    Events(turned),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Leaves, Shelved)
  )

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    import Refusals.Notes
    import Refusals.noted
    import Refusals.plain
    import Refusals.take

    val held = "more than 512 bytes"

    def on(name: String)(body: Store[Task, Refusals.model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, Refusals.model).use(body))

    suite("Values too long for an index")(
      test("a tag whose value has more than 512 bytes is refused, appended, decided on or fetched by"):
        Conformance.deployed(database, Refusals.model): (store, backend, _) =>
          for
            tags <- ZIO.foreach(tooLong)(text => store.seed("ada")(noted(plain.copy(note = text))).exit)
            subjects <- ZIO.foreach(tooLong): text =>
              store.seed("ada")(noted(plain.copy(author = text, secret = Revealed(text, "secret")))).exit
            head <- backend.head
            decided <- ZIO.foreach(tooLong)(text => store.execute(take)(plain.copy(note = text), "ada").exit)
            fetched <- ZIO.foreach(tooLong)(store.get(Notes, _).exit)
            several <- ZIO.foreach(tooLong)(text => store.getAll(Notes, List("a", text)).exit)
          yield assertTrue(
            tags.forall(_ == Exit.fail(Defect.Unstorable("Noted", s"a value of Note with $held"))),
            subjects.forall(_ == Exit.fail(Defect.Unstorable("Noted", s"a value of Author with $held"))),
            head == Position.start,
            decided.forall(_ == Exit.fail(Defect.Untaggable("Note", held))),
            fetched.forall(_ == Exit.fail(Defect.Untaggable("Note", held))),
            several.forall(_ == Exit.fail(Defect.Untaggable("Note", held)))
          )
      ,
      on("a tag whose value has 512 bytes is appended, decided on, fetched by and paged past"): store =>
        for
          _ <- ZIO.foreachDiscard(longest): text =>
            store.seed("ada")(noted(plain.copy(note = text, author = text, secret = Revealed(text, "secret"))))
          decided <- ZIO.foreach(longest)(text => store.execute(take)(plain.copy(note = text, title = "taken"), "ada"))
          fetched <- ZIO.foreach(longest)(store.get(Notes, _))
          several <- store.getAll(Notes, longest)
          pages <- Conformance.walked(store.lookup(Notes.titleAscending)((), _))
        yield assertTrue(
          decided.forall(_.isRight),
          fetched.forall(_.title == "taken"),
          several.keySet == longest.toSet,
          pages == longest
        ),
      on("a text of any length is found, ranged over and ordered by all of it"): store =>
        val long = letters(seed = 4, size = 10000)
        val far = wide(seed = 5, size = 3000)
        // In the order of their code points: most agree in more than an index holds of them
        val titles = List(long.take(127), long.take(128), long.take(129), long, long + "a", long + "b", far, far + "a")
        for
          _ <- store.seed("ada")(
            titles.zipWithIndex.reverse.map((title, index) => noted(plain.copy(note = s"$index", title = title)))*
          )
          found <- ZIO.foreach(titles)(store.lookup(Notes.byTitle)(_))
          missing <- store.lookup(Notes.byTitle)(long + "c")
          between <- store.lookup(Notes.titleWithin)(Bounds.between(long, long + "b"))
          above <- store.lookup(Notes.titleWithin)(Bounds.above(long + "a"))
          upTo <- store.lookup(Notes.titleWithin)(Bounds.atMost(long))
          every <- store.lookup(Notes.titleAscending)((), Page(size = 100))
          pages <- Conformance.walked(store.lookup(Notes.titleAscending)((), _))
        yield assertTrue(
          found.map(_.map(_.key)) == titles.indices.map(index => List(s"$index")).toList,
          missing.isEmpty,
          between.map(_.key) == List("3", "4"),
          above.map(_.key) == List("5", "6", "7"),
          upTo.map(_.key) == List("0", "1", "2", "3"),
          every.rows.map(_.key) == titles.indices.map(_.toString).toList,
          pages == titles.indices.map(_.toString).toList
        )
      ,
      on("JSON of any length is found by equality, and an element of any length by membership"): store =>
        val long = letters(seed = 6, size = 10000)
        def labelled(note: String, text: String) =
          noted(plain.copy(note = note, labels = List("label" -> text), words = List("word", text)))
        for
          _ <- store.seed("ada")(labelled("a", long + "a"), labelled("b", long + "b"))
          labels <- store.lookup(Notes.byLabels)(List("label" -> (long + "b")))
          words <- store.lookup(Notes.worded)(long + "a")
          missing <- store.lookup(Notes.byLabels)(List("label" -> long))
        yield assertTrue(labels.map(_.key) == List("b"), words.map(_.key) == List("a"), missing.isEmpty)
      ,
      on("a number of 1000 significant digits is found and ordered, however many zeros surround them"): store =>
        val integer = digits(seed = 7, size = 1000)
        // In ascending order, and at every offset from the groups of four digits that Postgres keeps
        val scales = List(3000, 2999, 2998, 2997, 3, 0)
        val numbers = scales.map(BigDecimal(integer, _)) :+ BigDecimal(integer + 1) :+ BigDecimal(integer, -5001)
        val whole = scales.size - 1
        for
          _ <- store.seed("ada")(
            numbers.zipWithIndex.map((number, index) => noted(plain.copy(note = s"$index", amount = number)))*
          )
          found <- ZIO.foreach(numbers)(store.lookup(Notes.byAmount)(_))
          within <- store.lookup(Notes.amountWithin)(Bounds.above(BigDecimal(integer)))
          pages <- Conformance.walked(store.lookup(Notes.amountAscending)((), _))
        yield assertTrue(
          found.map(_.map(_.key)) == numbers.indices.map(index => List(s"$index")).toList,
          within.map(_.key) == List(s"${whole + 1}", s"${whole + 2}"),
          pages == numbers.indices.map(_.toString).toList
        )
      ,
      test("a number of more significant digits is refused where a lookup compares it, and stored where none does"):
        Conformance.deployed(database, Refusals.model): (store, backend, _) =>
          val long = BigDecimal(digits(seed = 8, size = 1001), 500)
          val refused = "it is a number of more than 1000 significant digits, which no store compares"
          for
            folded <- store.seed("ada")(noted(plain.copy(amount = long))).exit
            head <- backend.head
            found <- store.lookup(Notes.byAmount)(long).exit
            within <- store.lookup(Notes.amountWithin)(Bounds.atMost(long)).exit
            counted <- store.count(Notes.byAmount)(long).exit
            _ <- store.seed("ada")(Refusals.rescaled(Refusals.Scaled("a", long)))
            _ <- store.settle
            amount <- store.get(Refusals.Amounts, "a")
          yield assertTrue(
            folded.causeOption
              .flatMap(_.failureOption)
              .collect { case Defect.Unfoldable(_, _, reason) => reason }
              .exists(_.contains(refused)),
            head == Position.start,
            found == Exit.fail(Defect.Incomparable(Notes.id, "byAmount", refused)),
            within == Exit.fail(Defect.Incomparable(Notes.id, "amountWithin", refused)),
            counted == Exit.fail(Defect.Incomparable(Notes.id, "byAmount", refused)),
            // What a fold multiplies is rounded
            amount == BigDecimal(1) * long
          )
      ,
      test("a lookup joins more long values than an entry of its index holds, over many rows"):
        Conformance
          .store(database, leaves)
          .use: store =>
            def at(index: Int): Leaf =
              def text(column: Int, size: Int): String = wide(seed = index * 10 + column, size)
              Leaf(
                id = text(column = 0, size = 128),
                title = text(column = 1, size = 1000),
                genre = text(column = 2, size = 128),
                author = text(column = 3, size = 128),
                editor = text(column = 4, size = 128),
                printer = text(column = 5, size = 128),
                price = BigDecimal(digits(seed = index, size = 1000)),
                facts = List("fact" -> text(column = 6, size = 1000)),
                words = List(text(column = 7, size = 1000)),
                loan = Loan(Instant.EPOCH.plusSeconds(index), Instant.EPOCH.plusSeconds(index + 1))
              )
            // Enough of them for the pages of every index to split
            val rows = List.tabulate(100)(at)
            for
              _ <- store.seed("ada")(rows.map(turned(_))*)
              _ <- store.settle
              ordered <- ZIO.foreach(rows): row =>
                store.lookup(Leaves.ordered)(
                  (row.title, row.genre, row.price, row.facts, Bounds.atLeast(row.author), Bounds.atMost(row.editor))
                )
              worded <- ZIO.foreach(rows): row =>
                store.lookup(Leaves.worded)(
                  (row.title, row.genre, row.author, row.editor, row.printer, row.words.mkString)
                )
              during <- ZIO.foreach(rows): row =>
                store.lookup(Leaves.during)(
                  (row.title, row.genre, row.author, row.editor, row.price, Bounds.at(row.loan.from))
                )
              shelved <- ZIO.foreach(rows)(row => store.get(Shelved, row.id))
            yield assertTrue(
              ordered.map(_.map(_.key)) == rows.map(row => List(row.id)),
              worded.map(_.map(_.key)) == rows.map(row => List(row.id)),
              during.map(_.map(_.key)) == rows.map(row => List(row.id)),
              shelved == rows.map(_.title)
            )
      ,
      test("a lookup orders by more long values than an entry of its index holds, by all of them"):
        Conformance
          .store(database, leaves)
          .use: store =>
            // They tie in all that the index holds: in the five texts together, each by more than their first characters
            def at(id: String, printer: Char, price: Int): Leaf =
              def text(column: Int): String = wide(seed = 100 + column, size = 200)
              Leaf(
                id = id,
                title = text(column = 1),
                genre = text(column = 2),
                author = text(column = 3),
                editor = text(column = 4),
                printer = text(column = 5) + printer,
                price = BigDecimal(price),
                facts = Nil,
                words = Nil,
                loan = Loan(Instant.EPOCH, Instant.EPOCH)
              )
            val rows = List(
              at("a", printer = 'b', price = 1),
              at("b", printer = 'a', price = 1),
              at("c", printer = 'a', price = 3),
              at("d", printer = 'b', price = 2),
              at("e", printer = 'a', price = 1),
              at("f", printer = 'a', price = 2)
            )
            for
              _ <- store.seed("ada")(rows.map(turned(_))*)
              every <- store.lookup(Leaves.sorted)((), Page(size = 100))
              pages <- Conformance.walked(store.lookup(Leaves.sorted)((), _))
            yield assertTrue(
              every.rows.map(_.key) == List("c", "f", "e", "b", "d", "a"),
              pages == every.rows.map(_.key)
            )
    )
