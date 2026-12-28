package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.Contains
import io.taig.grimm.ContainsNone
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.tagType
import io.taig.otter.Field
import io.taig.otter.Json
import io.taig.otter.Keys
import io.taig.otter.component.JsonComponent.*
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

/** Rows found by an element that a collection holds, or by several of which it holds none, as every store finds them,
  * whatever the elements are: plain values, which a store may compare in another way than objects (ADR 0054).
  */
object Memberships:
  /** An object that contains another one of the same name without a note. */
  final case class Thing(name: String, note: Option[String])

  /** A text or an object. */
  enum Mixed:
    case Text(value: String)
    case Object(thing: Thing)

  /** A text, or trees within each other. */
  enum Tree:
    case Leaf(value: String)
    case Node(trees: List[Tree])

  final case class Box(
      id: String,
      texts: List[String] = Nil,
      numbers: List[BigDecimal] = Nil,
      booleans: List[Boolean] = Nil,
      labels: List[String] = Nil,
      notes: List[Option[String]] = Nil,
      things: List[Thing] = Nil,
      mixed: List[Mixed] = Nil,
      trees: List[Tree] = Nil
  )

  given Metadata[Unit] = metadata(RNil)

  val Id = tagType("Box", string)

  /** A text whose schema has a name, which JSON Schema refers to instead of repeating it. */
  val label: Json[String] = string.attr(Keys.name, "Label")

  val note: Json[Option[String]] = string.nullable

  val thing: Json.Record[Thing] =
    (field("name", string) :* field("note", string).optional(Field.Presence.Omitted)).to[Thing]

  /** Its JSON Schema names the type of the texts alone, as that of a union told apart by a tag names none. */
  val mixed: Json[Mixed] =
    (branch("text", string.to[Mixed.Text]) :+
      branch("object", branch.nested("thing", thing).toUnion.to[Mixed.Object])).to[Mixed]

  /** A text or an array, whose schema has a name and refers to itself. */
  lazy val tree: Json[Tree] =
    (branch("leaf", string.to[Tree.Leaf]) :+ branch("node", collection.list(tree).to[Tree.Node]))
      .to[Tree]
      .attr(Keys.name, "Tree")

  val box: Json.Record[Box] =
    (field("id", string) :*
      field("texts", collection.list(string)) :*
      field("numbers", collection.list(bigDecimal)) :*
      field("booleans", collection.list(boolean)) :*
      field("labels", collection.list(label)) :*
      field("notes", collection.list(note)) :*
      field("things", collection.list(thing)) :*
      field("mixed", collection.list(mixed)) :*
      field("trees", collection.list(tree))).to[Box]

  val packed = event("Packed")(box).tags(event => Id.of(event.id))

  val Packing = projection("Packing", by = Id)(Box("")).on(packed)((_, event) => event.data)

  val Boxes = readModel(Packing, box, version = 1, Inline)
    .lookup("byText")(state => Contains(state.texts, string))
    .list
    .lookup("byNumber")(state => Contains(state.numbers, bigDecimal))
    .list
    .lookup("byBoolean")(state => Contains(state.booleans, boolean))
    .list
    .lookup("byLabel")(state => Contains(state.labels, label))
    .list
    .lookup("byNote")(state => Contains(state.notes, note))
    .list
    .lookup("byThing")(state => Contains(state.things, thing))
    .list
    .lookup("byMixed")(state => Contains(state.mixed, mixed))
    .list
    .lookup("byTree")(state => Contains(state.trees, tree))
    .list
    // A path that is read by its elements can be compared as a whole as well
    .lookup("byTexts")(state => Equal(state.texts, collection.list(string)))
    .list

  val Sorting = projection("Sorting", by = Id)(Box("")).on(packed)((_, event) => event.data)

  /** The boxes again, by what they don't hold. */
  val Others = readModel(Sorting, box, version = 1, Inline)
    .lookup("withoutTexts")(state => ContainsNone(state.texts, string))
    .list
    .lookup("withoutNumbers")(state => ContainsNone(state.numbers, bigDecimal))
    .list
    .lookup("withoutBooleans")(state => ContainsNone(state.booleans, boolean))
    .list
    .lookup("withoutLabels")(state => ContainsNone(state.labels, label))
    .list
    .lookup("withoutNotes")(state => ContainsNone(state.notes, note))
    .list
    .lookup("withoutThings")(state => ContainsNone(state.things, thing))
    .list
    .lookup("withoutMixed")(state => ContainsNone(state.mixed, mixed))
    .list
    .lookup("withoutTrees")(state => ContainsNone(state.trees, tree))
    .list

  val pack = command[Box]("Pack").emits(packed).decide((input, _, _, _) => Right(Accept(List(packed(input)), ())))

  val model = EventModel("Memberships")(
    Events(packed),
    constraints = EmptyTuple,
    commands = pack,
    readModels = (Boxes, Others)
  )

  type Row = Lookup.Row[String, Box]

  /** Texts that hold each other, that read like other plain values, or that JSON escapes. */
  private val texts: List[String] = List("", "a", "A", "ab", "abc", "b", "1", "1.0", "true", "null", "é", "😀", "\"a\"")

  /** Numbers written in different forms, some of them for the same number. */
  private val numbers: List[BigDecimal] = List(
    "0",
    "0.00",
    "0E+3",
    "1",
    "1.0",
    "10",
    "1E+1",
    "100E-1",
    "-1",
    "-1.00",
    "0.1",
    "1E-1",
    "12345678901234567890.5",
    "12345678901234567890.50",
    "12345678901234567890"
  ).map(BigDecimal(_))

  private val notes: List[Option[String]] = None :: texts.map(Some(_))

  private val things: List[Thing] =
    for
      name <- List("a", "b")
      note <- List(None, Some("a"), Some("b"))
    yield Thing(name, note)

  private val mixtures: List[Mixed] = List("a", "b", "thing").map(Mixed.Text(_)) ++ things.map(Mixed.Object(_))

  /** Texts, and arrays that hold each other's elements. */
  private val trees: List[Tree] =
    val leaves = List("a", "b").map(Tree.Leaf(_))
    leaves ++ List(Nil, leaves.take(1), leaves, leaves.reverse, List(Tree.Node(leaves))).map(Tree.Node(_))

  /** Up to six of `elements`, none and repeated ones included. */
  private def some[A](elements: List[A]): Gen[Any, List[A]] = Gen.listOfBounded(0, 6)(Gen.elements(elements*))

  private val boxes: Gen[Any, List[Box]] =
    val box =
      for
        texts <- some(texts)
        numbers <- some(numbers)
        booleans <- some(List(true, false))
        labels <- some(this.texts)
        notes <- some(notes)
        things <- some(things)
        mixed <- some(mixtures)
        trees <- some(trees)
      yield Box("", texts, numbers, booleans, labels, notes, things, mixed, trees)
    Gen.listOfBounded(1, 8)(box).map(_.zipWithIndex.map((box, index) => box.copy(id = s"$index")))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def keys(rows: List[Row]): List[String] = rows.map(_.key)

    suite("Rows found by an element")(
      test("for random collections, a lookup finds the rows that hold an element equal to the argument"):
        check(boxes): boxes =>
          Conformance
            .store(database, model)
            .use: store =>
              /** The arguments, among `arguments`, that `lookup` finds other rows for than those whose `elements` hold
                * it.
                */
              def differing[A](arguments: List[A], elements: Box => List[A])(
                  lookup: A => Task[List[Row]]
              ): Task[List[A]] =
                ZIO.filter(arguments): argument =>
                  lookup(argument).map(keys(_) != boxes.filter(elements(_).contains(argument)).map(_.id))
              for
                _ <- store.seed(())(boxes.map(packed(_))*)
                byText <- differing(texts, _.texts)(store.lookup(Boxes.byText)(_))
                byNumber <- differing(numbers, _.numbers)(store.lookup(Boxes.byNumber)(_))
                byBoolean <- differing(List(true, false), _.booleans)(store.lookup(Boxes.byBoolean)(_))
                byLabel <- differing(texts, _.labels)(store.lookup(Boxes.byLabel)(_))
                byNote <- differing(notes, _.notes)(store.lookup(Boxes.byNote)(_))
                byThing <- differing(things, _.things)(store.lookup(Boxes.byThing)(_))
                byMixed <- differing(mixtures, _.mixed)(store.lookup(Boxes.byMixed)(_))
                byTree <- differing(trees, _.trees)(store.lookup(Boxes.byTree)(_))
                byTexts <- differing(boxes.map(_.texts), box => List(box.texts))(store.lookup(Boxes.byTexts)(_))
              yield assertTrue(
                byText.isEmpty,
                byNumber.isEmpty,
                byBoolean.isEmpty,
                byLabel.isEmpty,
                byNote.isEmpty,
                byThing.isEmpty,
                byMixed.isEmpty,
                byTree.isEmpty,
                byTexts.isEmpty
              )
      @@ TestAspect.samples(20),
      test(
        "an object that merely contains the argument is no match, whether its collection holds texts as well or not"
      ):
        val noted = Thing("a", Some("b"))
        val plain = Thing("a", note = None)
        Conformance
          .store(database, model)
          .use: store =>
            for
              _ <- store.seed(())(
                packed(Box("noted", things = List(noted), mixed = List(Mixed.Text("a"), Mixed.Object(noted)))),
                packed(Box("plain", things = List(plain), mixed = List(Mixed.Text("a"), Mixed.Object(plain))))
              )
              things <- store.lookup(Boxes.byThing)(plain)
              mixed <- store.lookup(Boxes.byMixed)(Mixed.Object(plain))
              text <- store.lookup(Boxes.byMixed)(Mixed.Text("a"))
            yield assertTrue(
              keys(things) == List("plain"),
              keys(mixed) == List("plain"),
              keys(text) == List("noted", "plain")
            )
      ,
      test("for random collections, a lookup finds the rows that hold no element equal to one of the argument"):
        /** Lists of none, one, two or more of `elements`. */
        def several[A](elements: List[A]): Gen[Any, List[List[A]]] =
          Gen.listOfN(4)(Gen.listOfBounded(0, 4)(Gen.elements(elements*)))
        val generated =
          for
            boxes <- boxes
            texts <- several(texts)
            numbers <- several(numbers)
            booleans <- several(List(true, false))
            notes <- several(notes)
            things <- several(things)
            mixed <- several(mixtures)
            trees <- several(trees)
          yield (boxes, texts, numbers, booleans, notes, things, mixed, trees)
        check(generated): (boxes, texts, numbers, booleans, notes, things, mixed, trees) =>
          Conformance
            .store(database, model)
            .use: store =>
              /** The arguments, among `arguments`, that `lookup` finds other rows for than those whose `elements` hold
                * none of theirs.
                */
              def differing[A](arguments: List[List[A]], elements: Box => List[A])(
                  lookup: List[A] => Task[List[Row]]
              ): Task[List[List[A]]] =
                ZIO.filter(arguments): argument =>
                  lookup(argument).map(keys(_) != boxes.filterNot(elements(_).exists(argument.contains)).map(_.id))
              for
                _ <- store.seed(())(boxes.map(packed(_))*)
                texts <- differing(texts, _.texts)(store.lookup(Others.withoutTexts)(_))
                numbers <- differing(numbers, _.numbers)(store.lookup(Others.withoutNumbers)(_))
                booleans <- differing(booleans, _.booleans)(store.lookup(Others.withoutBooleans)(_))
                labels <- differing(this.texts.map(List(_)), _.labels)(store.lookup(Others.withoutLabels)(_))
                notes <- differing(notes, _.notes)(store.lookup(Others.withoutNotes)(_))
                things <- differing(things, _.things)(store.lookup(Others.withoutThings)(_))
                mixed <- differing(mixed, _.mixed)(store.lookup(Others.withoutMixed)(_))
                trees <- differing(trees, _.trees)(store.lookup(Others.withoutTrees)(_))
              yield assertTrue(
                texts.isEmpty,
                numbers.isEmpty,
                booleans.isEmpty,
                labels.isEmpty,
                notes.isEmpty,
                things.isEmpty,
                mixed.isEmpty,
                trees.isEmpty
              )
      @@ TestAspect.samples(20)
    )
