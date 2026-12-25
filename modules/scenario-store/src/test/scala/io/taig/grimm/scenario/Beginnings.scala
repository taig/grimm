package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Contains
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.StartsWith
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*
import zio.Exit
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

/** Rows found by the beginnings of texts, as every store finds and refuses them (ADR 0052). */
object Beginnings:
  /** A document, with the `words` it is found by, and those of its notes, if it has any. */
  final case class Document(
      item: String,
      title: String,
      words: List[String],
      notes: Option[List[String]] = None,
      size: Int = 0,
      tags: List[String] = Nil
  )

  given Metadata[Unit] = metadata(RNil)

  val Item = tagType("Item", string)

  val document: Json.Record[Document] =
    (field("item", string) :*
      field("title", string) :*
      field("words", collection.list(string)) :*
      field("notes", collection.list(string)).nullable :*
      field("size", int) :*
      field("tags", collection.list(string))).to[Document]

  val filed = event("Filed")(document).tags(event => Item.of(event.item))

  val Searching = projection("Searching", by = Item)(Document("", "", Nil)).on(filed)((_, event) => event.data)

  val Searched = readModel(Searching, document, version = 1, Inline)
    .lookup("byWords")(state => StartsWith(state.words, string))
    .list
    .lookup("noted")(state => StartsWith(state.notes, string))
    .list
    .lookup("notedIfAsked")(state => StartsWith(state.notes, string).optional)
    .list
    .lookup("bySearch")(state => (StartsWith(state.words, string), Ascending(state.title, string)))
    .paged
    .lookup("filtered")(state =>
      (
        Equal(state.size, int),
        StartsWith(state.words, string),
        StartsWith(state.notes, string),
        Contains(state.tags, string),
        Descending(state.title, string)
      )
    )
    .list

  val file = command[Document]("File").emits(filed).decide((input, _, _, _) => Right(Accept(List(filed(input)), ())))

  val model =
    EventModel("Beginnings")(Events(filed), constraints = EmptyTuple, commands = file, readModels = Searched)

  /** Reads one path by the beginnings of its texts and by its elements. */
  val conflicting = EventModel("Beginnings")(
    Events(filed),
    constraints = EmptyTuple,
    commands = file,
    readModels = readModel(Searching, document, version = 1, Inline)
      .lookup("beginning")(state => StartsWith(state.words, string))
      .list
      .lookup("holding")(state => Contains(state.words, string))
      .list
  )

  type Row = Lookup.Row[String, Document]

  /** What `text` counts as, worked out from its code points: at most the first 128. */
  private def counted(text: String): List[Int] = text.codePoints.toArray.toList.take(128)

  /** Whether each of the `typed` texts begins one of `words`, worked out from their code points. */
  private def found(words: Option[List[String]], typed: List[String]): Boolean =
    typed
      .map(counted)
      .filter(_.nonEmpty)
      .forall(beginning => words.exists(_.map(counted).exists(_.startsWith(beginning))))

  /** Pieces that texts are made of: what a query on Postgres gives a meaning to, what differs only in case or accent,
    * characters of one to four bytes, a combined one, and long ones that end just before, at and after the 128th
    * character.
    */
  private val pieces: List[String] =
    List(
      "'",
      "''",
      "\\",
      "\\'",
      ":",
      ":*",
      "*",
      " ",
      "  ",
      "\t",
      "\n",
      "&",
      "|",
      "!",
      "<->",
      "(",
      ")",
      "\"",
      "%",
      "_"
    ) ++
      List("a", "A", "b", "ab", "é", "e\u0301", "ß", "ﬁ", "😀", "👩‍👩‍👧", "\u0001", "\uffff", "NULL", "1") ++
      List("x" * 126, "x" * 127, "x" * 128, "😀" * 127, "😀" * 128)

  private val texts: Gen[Any, String] = Gen.listOfBounded(0, 4)(Gen.elements(pieces*)).map(_.mkString)

  private val documents: Gen[Any, List[Document]] =
    val document =
      for
        words <- Gen.listOfBounded(0, 4)(texts)
        notes <- Gen.option(Gen.listOfBounded(0, 2)(texts))
        title <- Gen.elements("a", "b", "c")
        size <- Gen.elements(0, 1)
        tags <- Gen.listOfBounded(0, 2)(Gen.elements("red", "blue"))
      yield Document("", title, words, notes, size, tags)
    Gen.listOfBounded(1, 10)(document).map(_.zipWithIndex.map((document, index) => document.copy(item = s"$index")))

  /** Texts to look for: none, any, or beginnings of the words of `documents`, some of them whole or longer. */
  private def typed(documents: List[Document]): Gen[Any, List[String]] =
    val words = documents.flatMap(document => document.words ++ document.notes.toList.flatten)
    val beginning =
      for
        word <- Gen.elements(("" :: words)*)
        size <- Gen.int(0, word.codePointCount(0, word.length))
        longer <- Gen.elements("", "", "", "a")
      yield word.substring(0, word.offsetByCodePoints(0, size)) + longer
    Gen.listOfBounded(0, 3)(Gen.oneOf(beginning, beginning, beginning, texts))

  /** `size` different texts of 128 characters of four bytes each, so each takes 513 bytes. */
  private def wide(size: Int): List[String] =
    List.tabulate(size)(index => String(Character.toChars(0x10000 + index)) + "😀" * 127)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Store[Task, model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, model).use(body))

    def seed(store: Store[Task, model.type])(documents: List[Document]): Task[Unit] =
      store.seed(())(documents.map(filed(_))*).unit

    def keys(rows: List[Row]): List[String] = rows.map(_.key)

    /** The keys of a paged lookup's rows, two at a time, each page past the cursor of the one before. */
    def paged(lookup: Page => Task[Paged[Row]]): Task[List[String]] =
      def from(after: Option[Cursor]): Task[List[String]] =
        lookup(Page(size = 2, after)).flatMap: page =>
          page.next.fold(ZIO.succeed(Nil))(next => from(Cursor.parse(next.print))).map(keys(page.rows) ++ _)
      from(after = None)

    suite("Rows found by the beginnings of texts")(
      on("a row matches if each text begins one of its own, whichever one and in whatever order"): store =>
        val scala = Document("1", "Scala: an introduction", List("scala", "an", "introduction"))
        val music = Document("2", "Introducing scales", List("introducing", "scales"))
        val sql = Document("3", "SQL", List("sql", "an", "overview"))
        for
          _ <- seed(store)(List(scala, music, sql))
          both <- store.lookup(Searched.byWords)(List("intro", "sca"))
          longer <- store.lookup(Searched.byWords)(List("intro", "scal", "scala"))
          whole <- store.lookup(Searched.byWords)(List("sql"))
          inside <- store.lookup(Searched.byWords)(List("ntro"))
          cased <- store.lookup(Searched.byWords)(List("Intro"))
          past <- store.lookup(Searched.byWords)(List("sqlite"))
          one <- store.lookup(Searched.byWords)(List("an", "a", "a"))
        yield assertTrue(
          keys(both) == List("1", "2"),
          keys(longer) == List("1"),
          keys(whole) == List("3"),
          inside.isEmpty,
          cased.isEmpty,
          past.isEmpty,
          keys(one) == List("1", "3")
        )
      ,
      on("an empty text counts for nothing, and an argument without any other is as good as left out"): store =>
        val rows = List(
          Document("absent", "", Nil),
          Document("empty", "", Nil, notes = Some(Nil)),
          Document("blank", "", Nil, notes = Some(List(""))),
          Document("noted", "", Nil, notes = Some(List("", "note")))
        )
        for
          _ <- seed(store)(rows)
          none <- store.lookup(Searched.noted)(Nil)
          empty <- store.lookup(Searched.noted)(List("", ""))
          noted <- store.lookup(Searched.noted)(List("", "no"))
          space <- store.lookup(Searched.noted)(List(" "))
          omitted <- store.lookup(Searched.notedIfAsked)(None)
          blank <- store.lookup(Searched.notedIfAsked)(Some(List("")))
          asked <- store.lookup(Searched.notedIfAsked)(Some(List("", "no")))
        yield assertTrue(
          keys(none) == List("absent", "blank", "empty", "noted"),
          empty == none,
          keys(noted) == List("noted"),
          space.isEmpty,
          omitted == none,
          blank == none,
          asked == noted
        )
      ,
      on("only the first 128 characters of a text count, in a row as in the argument"): store =>
        val long = "😀" * 127
        for
          _ <- seed(store)(List(Document("a", "", List(long + "ab")), Document("b", "", List(long + "bb"))))
          both <- store.lookup(Searched.byWords)(List(long))
          first <- store.lookup(Searched.byWords)(List(long + "a"))
          beyond <- store.lookup(Searched.byWords)(List(long + "a, and whatever comes after it"))
        yield assertTrue(keys(both) == List("a", "b"), keys(first) == List("a"), keys(beyond) == List("a"))
      ,
      test("for random texts, a lookup finds the rows that their code points say, beside other filters and in order"):
        val generated =
          for
            documents <- documents
            words <- typed(documents)
            notes <- typed(documents)
          yield (documents, words, notes)
        check(generated): (documents, words, notes) =>
          val byWords = documents.filter(document => found(Some(document.words), words))
          val noted = documents.filter(document => found(document.notes, notes))
          val filtered = documents.filter: document =>
            document.size == 1 && document.tags.contains("red") && found(Some(document.words), words) &&
              found(document.notes, notes)
          Conformance
            .store(database, model)
            .use: store =>
              for
                _ <- seed(store)(documents)
                rows <- store.lookup(Searched.byWords)(words)
                rowsNoted <- store.lookup(Searched.noted)(notes)
                rowsIfAsked <- store.lookup(Searched.notedIfAsked)(Some(notes))
                rowsFiltered <- store.lookup(Searched.filtered)((1, words, notes, "red"))
                pages <- paged(store.lookup(Searched.bySearch)(words, _))
              yield assertTrue(
                keys(rows) == byWords.map(_.item),
                keys(rowsNoted) == noted.map(_.item),
                rowsIfAsked == rowsNoted,
                keys(rowsFiltered) == filtered
                  .map(document => (document.title, document.item))
                  .sorted
                  .reverse
                  .map(_._2),
                pages == byWords.map(document => (document.title, document.item)).sorted.map(_._2)
              )
      @@ TestAspect.samples(40),
      on("an argument of thousands of texts finds the row that holds them all, and one of far more is answered"):
        store =>
          def words(size: Int) = List.tabulate(size)(index => s"word$index'")
          for
            _ <- seed(store)(List(Document("all", "", words(5000)), Document("most", "", words(5000).drop(1))))
            rows <- store.lookup(Searched.byWords)(words(5000))
            // Postgres goes no deeper into its stack for these than for a few
            none <- store.lookup(Searched.byWords)(words(30000))
          yield assertTrue(keys(rows) == List("all"), none.isEmpty)
      ,
      test("a row and an argument hold about a megabyte of texts, and more are refused"):
        // 1048575 bytes, the most there can be, with one that ends each text, and one more
        val most = wide(2044) :+ "ab"
        val tooMany = wide(2044) :+ "abc"
        val held = "it holds texts whose beginnings take more than 1048575 bytes, which no store holds"
        Conformance.deployed(database, model): (store, backend, _) =>
          for
            refused <- store.seed(())(filed(Document("a", "", tooMany))).exit
            head <- backend.head
            asked <- store.lookup(Searched.byWords)(tooMany).exit
            counted <- store.count(Searched.byWords)(tooMany).exit
            // What counts is what each text begins with, once
            _ <- seed(store)(List(Document("a", "", most ++ wide(2044).map(_ + "e"))))
            first <- store.lookup(Searched.byWords)(most.take(1))
            last <- store.lookup(Searched.byWords)(List("a"))
            all <- store.lookup(Searched.byWords)(most)
            none <- store.lookup(Searched.byWords)(List("e"))
          yield assertTrue(
            refused.causeOption
              .flatMap(_.failureOption)
              .collect { case Defect.Unfoldable(id, _, reason) => (id, reason) }
              .contains((Searched.id, s"A column failed: $held")),
            head == Position.start,
            asked == Exit.fail(Defect.Incomparable(Searched.id, "byWords", held)),
            counted == asked,
            keys(first) == List("a"),
            keys(last) == List("a"),
            keys(all) == List("a"),
            none.isEmpty
          )
      ,
      test("a text that no store holds is refused, in a row and in an argument, however far into it"):
        Conformance.deployed(database, model): (store, backend, _) =>
          ZIO
            .foreach(Refusals.texts.flatMap((text, held) => List(text -> held, ("a" * 200 + text) -> held))):
              (text, held) =>
                for
                  refused <- store.seed(())(filed(Document("a", "", List("word", text)))).exit
                  asked <- store.lookup(Searched.byWords)(List("word", text)).exit
                yield (
                  refused == Exit.fail(Defect.Unstorable("Filed", held)),
                  asked == Exit.fail(
                    Defect.Incomparable(Searched.id, "byWords", s"it holds $held, which no store holds")
                  )
                )
            .zip(backend.head)
            .map((refused, head) => assertTrue(refused.forall(_ == (true, true)), head == Position.start))
      ,
      test("a read model that reads one path by the beginnings of its texts and by its elements refuses to start"):
        database.flatMap: factory =>
          Store[Task](conflicting, factory).use_.exit.map: refused =>
            assertTrue(refused == Exit.fail(Defect.Conflicting(ReadModel.Id("Searching", 1), List("words"))))
      ,
      test("a scenario finds rows by the beginnings of texts"):
        val runner = StoreRunner(model, Conformance.store(database, model))
        val scala = Document("1", "Scala: an introduction", List("scala", "an", "introduction"))
        val sql = Document("2", "SQL", List("sql"))
        val searching = scenario(Searched, "What is typed so far finds the documents it begins words of")
          .givenEvents(())(filed(sql), filed(scala))
        ZIO
          .foreach(
            List(
              searching.thenFound(Searched.bySearch)(List("intro", "sca"), List(scala)),
              searching.thenFound(Searched.bySearch)(Nil, List(sql, scala))
            )
          )(runner.run)
          .map(results => assertTrue(results.forall(_ == Result.Passed)))
    )
