package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Async
import io.taig.grimm.Bounds
import io.taig.grimm.Contains
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Range
import io.taig.grimm.ReadModel
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.subject
import io.taig.grimm.tagType
import io.taig.otter.Json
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

/** Text and numbers that no store holds, since Postgres can't, as every store refuses them (ADR 0037): in an event, in
  * a row that a read model makes of one, as a key and as a lookup's argument, and what lies just within.
  */
object Refusals:
  /** A note as it is taken: `secret` is a personal value of its `author`. */
  final case class Noted(
      note: String,
      title: String,
      amount: BigDecimal,
      labels: List[(String, String)],
      words: List[String],
      author: String,
      secret: Personal[String, String]
  )

  /** A note's amount is multiplied by `factor`. */
  final case class Scaled(note: String, factor: BigDecimal)

  final case class Note(title: String, amount: BigDecimal, labels: List[(String, String)], words: List[String])

  /** Who recorded an event. */
  given Metadata[String] = metadata(string)

  val NoteId = tagType("Note", string)

  val Author = subject("Author", string)

  val labels: Json[List[(String, String)]] = dictionary.list(string)

  val noted = event("Noted")(
    (field("note", string) :*
      field("title", string) :*
      field("amount", bigDecimal) :*
      field("labels", labels) :*
      field("words", collection.list(string)) :*
      field("author", string) :*
      field("secret", personal(Author, string))).to[Noted]
  ).tags(event => (NoteId.of(event.note), Author.of(event.author)))

  val scaling: Json.Record[Scaled] = (field("note", string) :* field("factor", bigDecimal)).to[Scaled]

  val scaled = event("Scaled")(scaling).tags(event => NoteId.of(event.note))

  /** Scales a note for the read model that is delivered asynchronously. */
  val rescaled = event("Rescaled")(scaling).tags(event => NoteId.of(event.note))

  final case class Weighed(note: String)

  /** Multiplies a note's weight by itself. */
  val weighed = event("Weighed")(field("note", string).toRecord.to[Weighed]).tags(event => NoteId.of(event.note))

  val note: Json.Record[Note] =
    (field("title", string) :*
      field("amount", bigDecimal) :*
      field("labels", labels) :*
      field("words", collection.list(string))).to[Note]

  val Noting = projection("Noting", by = NoteId)(Note("", 1, Nil, Nil))
    .on(noted)((_, event) => Note(event.data.title, event.data.amount, event.data.labels, event.data.words))
    .on(scaled)((note, event) => note.copy(amount = note.amount * event.data.factor))

  object Notes extends ReadModel(Noting, note, version = 1, Inline):
    val byTitle = lookup(state => Equal(state.title, string)).list
    val titleWithin = lookup(state => Range(state.title, string)).list
    val byAmount = lookup(state => Equal(state.amount, bigDecimal)).list
    val amountWithin = lookup(state => Range(state.amount, bigDecimal)).list
    val byBoth = lookup(state => (Equal(state.title, string), Equal(state.amount, bigDecimal))).list
    val byLabels = lookup(state => Equal(state.labels, labels)).list
    val worded = lookup(state => Contains(state.words, string)).list
    val titleAscending = lookup(state => Ascending(state.title, string)).paged
    val amountAscending = lookup(state => Ascending(state.amount, bigDecimal)).paged

  val Rescaling = projection("Rescaling", by = NoteId)(BigDecimal(1))
    .on(rescaled)((amount, event) => amount * event.data.factor)

  val Amounts = readModel(Rescaling, bigDecimal, version = 1, Async)

  final case class Weight(value: Double)

  /** Writes any number as text, and reads it again even if it isn't finite, which a lookup's number can't be. */
  val weight: Json.Primitive.Text[Double] =
    codec("weight", text => text.toDoubleOption.toRight(s"$text isn't a weight"), _.toString)

  /** Starts at a weight whose square is more than a `Double` holds, so weighing a note once makes it infinite. */
  val Weighing = projection("Weighing", by = NoteId)(Weight(1e200))
    .on(weighed)((weight, _) => Weight(weight.value * weight.value))

  object Weights extends ReadModel(Weighing, field("value", weight).toRecord.to[Weight], version = 1, Inline):
    val byWeight = lookup(state => Equal(state.value, double)).list
    val weightWithin = lookup(state => Range(state.value, double)).list

  /** Takes a note, reading the one there is by its key. */
  val take = command[Noted]("Take")
    .reads(input => (noting = Noting.of(input.note)))
    .emits(noted)
    .decide((input, _, _, _) => Right(Accept(List(noted(input)), ())))

  val model = EventModel("Refusals")(
    Events(noted, scaled, rescaled, weighed),
    constraints = EmptyTuple,
    commands = take,
    readModels = (Notes, Amounts, Weights)
  )

  type Row = Lookup.Row[String, Note]

  /** Text no store holds, with what a store says it holds. */
  val texts: List[(String, String)] =
    val (high, low) = (Character.MIN_HIGH_SURROGATE, Character.MIN_LOW_SURROGATE)
    List("\u0000", "a\u0000b").map(_ -> "text with U+0000") ++
      List(s"$high", s"a$low", s"$low$high", s"$high$high$low").map(_ -> "text with half of a surrogate pair")

  /** Numbers no store holds, with what a store says of them. */
  val numbers: List[(BigDecimal, String)] =
    List("1e131072", "-1e131072", "1e-16384", "0e-16384", "1e2147483647", "1e-2147483647").map: number =>
      BigDecimal(number) -> "a number of more than 131072 digits before the decimal point or 16383 after it"

  val plain: Noted =
    Noted("a", "title", 1, List("label" -> "value"), List("word"), "ada", Revealed("ada", "secret"))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Store[Task, model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, model).use(body))

    /** The cases of `asked` that didn't end in the defect each is given, with what they ended in instead, never as the
      * value itself, which a console can't print.
      */
    def unrefused(asked: List[(String, Task[?], Defect)]): Task[List[(String, String)]] =
      ZIO
        .foreach(asked): (name, asked, defect) =>
          asked.exit.map:
            case Exit.Success(_)     => Some(name -> "an answer")
            case Exit.Failure(cause) =>
              Option.unless(cause.failureOption.contains(defect))(name -> cause.squash.toString)
        .map(_.flatten)

    /** The case `name` of a lookup that finds rows, and the one of the same lookup that counts them, both refused as
      * `defect`.
      */
    def alike(
        name: String,
        found: Task[?],
        counted: Task[?],
        defect: Defect
    ): List[(String, Task[?], Defect)] =
      List((name, found, defect), (s"a count, $name", counted, defect))

    suite("Values no store holds")(
      test("an event is refused wherever it holds one, a personal value included, and nothing is appended"):
        Conformance.deployed(database, model): (store, backend, _) =>
          val events: List[(String, Noted, String)] =
            texts.flatMap: (text, held) =>
              List(
                ("a tag", plain.copy(note = text), held),
                ("a field", plain.copy(title = text), held),
                ("an object's key", plain.copy(labels = List(text -> "value")), held),
                ("an object's value", plain.copy(labels = List("label" -> text)), held),
                ("an array's element", plain.copy(words = List("word", text)), held),
                ("a personal value", plain.copy(secret = Revealed("ada", text)), held),
                ("a data subject", plain.copy(author = text, secret = Revealed(text, "secret")), held)
              )
            ++ numbers.map((number, held) => ("a number", plain.copy(amount = number), held))
          for
            data <- unrefused(events.map: (where, event, held) =>
              (where, store.seed("ada")(noted(event)), Defect.Unstorable("Noted", held)))
            metadata <- unrefused(texts.map: (text, held) =>
              ("metadata", store.seed(text)(noted(plain)), Defect.Unstorable("Noted", held)))
            // One event of a batch refuses all of it
            batch <- store.seed("ada")(noted(plain), noted(plain.copy(title = "\u0000"))).exit
            head <- backend.head
          yield assertTrue(data.isEmpty, metadata.isEmpty, batch.isFailure, head == Position.start)
      ,
      on("a command is refused if it reads by one, and if it emits an event that holds one"): store =>
        for
          read <- unrefused(texts.map: (text, held) =>
            ("read", store.execute(take)(plain.copy(note = text), "ada"), Defect.Untaggable("Note", held)))
          emitted <- unrefused(texts.map: (text, held) =>
            ("emitted", store.execute(take)(plain.copy(title = text), "ada"), Defect.Unstorable("Noted", held)))
          note <- store.get(Notes, "a")
        yield assertTrue(read.isEmpty, emitted.isEmpty, note == Noting.initial),
      test("a row that would hold one fails the append that folds it, and the runner that does, and stays as it was"):
        Conformance.deployed(database, model): (store, backend, _) =>
          /** What the fold that failed as `exit` says of the row, if it was one of the read model `name`. */
          def reason(name: String, exit: Exit[Throwable, ?]): Option[String] =
            exit.causeOption
              .flatMap(_.failureOption)
              .collect:
                case Defect.Unfoldable(id, _, reason) if id.name == name => reason
          val factor = BigDecimal("1e100000")
          for
            _ <- store.seed("ada")(scaled(Scaled("a", factor)), rescaled(Scaled("a", factor)))
            _ <- store.settle
            before <- backend.head
            inline <- store.seed("ada")(scaled(Scaled("a", factor))).exit
            column <- store.seed("ada")(weighed(Weighed("a"))).exit
            after <- backend.head
            _ <- store.seed("ada")(rescaled(Scaled("a", factor)))
            async <- store.settle.exit
            note <- store.get(Notes, "a")
            amount <- store.get(Amounts, "a")
          yield assertTrue(
            reason("Noting", inline).exists(_.contains("131072 digits")),
            reason("Weighing", column).exists(_.contains("isn't finite")),
            reason("Rescaling", async).exists(_.contains("131072 digits")),
            after == before,
            note.amount == factor,
            amount == factor
          )
      ,
      on("a key is refused, alone and among others"): store =>
        unrefused(texts.flatMap: (text, held) =>
          List(
            ("get", store.get(Notes, text), Defect.Untaggable("Note", held)),
            ("getAll", store.getAll(Notes, List("a", text)), Defect.Untaggable("Note", held))
          )).map(unrefused => assertTrue(unrefused.isEmpty)),
      on("a lookup's argument is refused, whatever holds it, and in a count of its rows alike"): store =>
        def refused(lookup: String, held: String): Defect =
          Defect.Incomparable(Notes.id, lookup, s"it holds $held, which no store holds")
        val byText = texts.flatMap: (text, held) =>
          val (above, below, labels) = (Bounds.atLeast(text), Bounds.below(text), List(text -> "value"))
          List(
            ("byTitle", store.lookup(Notes.byTitle)(text), store.count(Notes.byTitle)(text), "byTitle"),
            (
              "a lower bound",
              store.lookup(Notes.titleWithin)(above),
              store.count(Notes.titleWithin)(above),
              "titleWithin"
            ),
            (
              "an upper bound",
              store.lookup(Notes.titleWithin)(below),
              store.count(Notes.titleWithin)(below),
              "titleWithin"
            ),
            ("byLabels", store.lookup(Notes.byLabels)(labels), store.count(Notes.byLabels)(labels), "byLabels"),
            ("worded", store.lookup(Notes.worded)(text), store.count(Notes.worded)(text), "worded")
          ).flatMap((name, found, counted, lookup) => alike(name, found, counted, refused(lookup, held)))
        val byNumber = numbers.flatMap: (number, held) =>
          val bounds = Bounds.atMost(number)
          alike(
            "byAmount",
            store.lookup(Notes.byAmount)(number),
            store.count(Notes.byAmount)(number),
            refused("byAmount", held)
          ) ++
            alike(
              "amountWithin",
              store.lookup(Notes.amountWithin)(bounds),
              store.count(Notes.amountWithin)(bounds),
              refused("amountWithin", held)
            )
        unrefused(byText ++ byNumber).map(unrefused => assertTrue(unrefused.isEmpty))
      ,
      on("an argument is refused by a lookup that is asked for keys alone"): store =>
        unrefused(texts.map: (text, held) =>
          (
            "keys",
            store.lookupKeys(Notes.byTitle)(text),
            Defect.Incomparable(Notes.id, "byTitle", s"it holds $held, which no store holds")
          )).map(unrefused => assertTrue(unrefused.isEmpty)),
      on("an argument is refused among several to count, and none of them is counted"): store =>
        unrefused(texts.map: (text, held) =>
          (
            "several",
            store.countAll(Notes.byTitle)(List("a", text)),
            Defect.Incomparable(Notes.id, "byTitle", s"it holds $held, which no store holds")
          )).map(unrefused => assertTrue(unrefused.isEmpty)),
      on("the first of two arguments that no store holds is the one that is refused"): store =>
        val both =
          for
            (text, held) <- texts
            (number, _) <- numbers
          yield alike(
            "byBoth",
            store.lookup(Notes.byBoth)((text, number)),
            store.count(Notes.byBoth)((text, number)),
            Defect.Incomparable(Notes.id, "byBoth", s"it holds $held, which no store holds")
          )
        unrefused(both.flatten).map(unrefused => assertTrue(unrefused.isEmpty))
      ,
      on("a number that isn't finite is refused as a lookup's argument, and in a count of its rows alike"): store =>
        def refused(lookup: String): Defect =
          Defect.Incomparable(Weights.id, lookup, "it is a number that isn't finite, which no store holds")
        unrefused(List(Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity).flatMap: number =>
          val bounds = Bounds.atMost(number)
          alike(
            s"byWeight $number",
            store.lookup(Weights.byWeight)(number),
            store.count(Weights.byWeight)(number),
            refused("byWeight")
          ) ++
            alike(
              s"weightWithin $number",
              store.lookup(Weights.weightWithin)(bounds),
              store.count(Weights.weightWithin)(bounds),
              refused("weightWithin")
            )).map(unrefused => assertTrue(unrefused.isEmpty))
      ,
      on("what lies just within is stored, read back, found, and paged past with a cursor that reads back"): store =>
        val texts = List("", "\u0001", "\u007f", "\ud7ff", "\ue000", "\uffff", "\ud83d\ude00")
        val numbers = List("-9.99e131071", "0", "1e-16383", "1.50", "9.99e131071").map(BigDecimal(_))
        val byText = texts.map(text =>
          plain.copy(note = text, title = text, labels = List(text -> text), words = List(text), amount = 2)
        )
        val byNumber = numbers.zipWithIndex.map((number, index) => plain.copy(note = s"number $index", amount = number))
        for
          _ <- store.seed("\uffff")((byText ++ byNumber).map(noted(_))*)
          read <- ZIO.foreach(texts)(store.get(Notes, _))
          titled <- ZIO.foreach(texts)(store.lookup(Notes.byTitle)(_))
          labelled <- ZIO.foreach(texts)(text => store.lookup(Notes.byLabels)(List(text -> text)))
          worded <- ZIO.foreach(texts)(store.lookup(Notes.worded)(_))
          amounts <- ZIO.foreach(numbers)(store.lookup(Notes.byAmount)(_))
          byTitle <- Conformance.walked(store.lookup(Notes.titleAscending)((), _))
          byAmount <- Conformance.walked(store.lookup(Notes.amountAscending)((), _))
        yield assertTrue(
          read.map(_.title) == texts,
          titled.map(_.map(_.key)) == texts.map(List(_)),
          labelled.map(_.map(_.key)) == texts.map(List(_)),
          worded.map(_.map(_.key)) == texts.map(List(_)),
          amounts.map(_.map(_.state.amount)) == numbers.map(List(_)),
          byTitle.filterNot(_.startsWith("number")) == texts,
          byAmount.filter(_.startsWith("number")) == numbers.indices.map(index => s"number $index").toList
        )
      ,
      on("the largest page there is holds every row"): store =>
        for
          _ <- store.seed("ada")(noted(plain), noted(plain.copy(note = "b")))
          first <- store.lookup(Notes.titleAscending)((), Page(size = 1))
          every <- store.lookup(Notes.titleAscending)((), Page(size = Int.MaxValue))
          rest <- store.lookup(Notes.titleAscending)((), Page(size = Int.MaxValue, first.next))
        yield assertTrue(
          every.rows.map(_.key) == List("a", "b"),
          every.next.isEmpty,
          rest.rows.map(_.key) == List("b"),
          rest.next.isEmpty
        )
    )
