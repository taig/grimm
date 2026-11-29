package io.taig.grimm.scenario

import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Accept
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
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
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

/** Grimm's own proof that two stores agree on every lookup kind: on generated rows, every lookup answers with the same
  * rows, in the same order, or fails with the same defect, on both. A lookup kind is added to the closed set together
  * with its case here.
  *
  * Keys and values are drawn from text that orders differently by UTF-16 code unit than by code point, and from values
  * inside an absent `Option`, so the cases are where stores tend to disagree.
  */
object Agreement:
  final case class Label(item: String, label: Option[String], size: Int)

  final case class Labels(label: Option[String], size: Int)

  given Metadata[Unit] = metadata(RNil)

  val Item = tagType("Item", string)

  val labelled = event("Labelled")(
    (field("item", string) :* field("label", string).nullable :* field("size", int)).to[Label]
  ).tags(e => Item.of(e.item))

  val labels: Json.Record[Labels] = (field("label", string).nullable :* field("size", int)).to[Labels]

  val Labelling = projection("Labelling", by = Item)(Labels(None, 0))
    .on(labelled)((_, event) => Labels(event.data.label, event.data.size))

  val Labelled = readModel(Labelling, labels, version = 1, Inline)
    .lookup("byLabel")(s => Equal(s.label, string))
    .list
    .lookup("bySize")(s => Equal(s.size, int))
    .list
    .lookup("byBoth")(s => (Equal(s.label, string), Equal(s.size, int)))
    .list
    .lookup("theOne")(s => (Equal(s.label, string), Equal(s.size, int)))
    .single

  val label = command("Label", input = labelled.schema)
    .emits(labelled)
    .decide((input, _, _, _) => Right(Accept(List(labelled(input)), ())))

  val model =
    EventModel("Agreement")(Events(labelled), constraints = EmptyTuple, commands = label, readModels = Labelled)

  type Of = Store[Task, model.type]

  /** Text that sorts one way by UTF-16 code unit and another by code point: `ﬁ` is U+FB01, above the surrogates that
    * encode `😀`, U+1F600.
    */
  private val texts: List[String] = List("a", "B", "b", "é", "ﬁ", "😀", "a😀", "aﬁ", "")

  private val sizes: List[Int] = List(0, 1, 2)

  private val labelling: Gen[Any, Label] =
    for
      item <- Gen.listOfBounded(1, 2)(Gen.elements(texts*)).map(_.mkString)
      label <- Gen.option(Gen.elements(texts*))
      size <- Gen.elements(sizes*)
    yield Label(item, label, size)

  /** Every lookup of `Labelled` with every argument the generated rows can hold, and one they never do. */
  private def answers(store: Of): Task[List[Either[Throwable, List[Lookup.Row[String, Labels]]]]] =
    val strings = "absent" :: texts
    val lookups: List[Task[List[Lookup.Row[String, Labels]]]] =
      strings.map(store.lookup(Labelled.byLabel)(_)) ++
        sizes.map(store.lookup(Labelled.bySize)(_)) ++
        (strings, sizes).mapN((label, size) => store.lookup(Labelled.byBoth)((label, size))) ++
        (strings, sizes).mapN((label, size) => store.lookup(Labelled.theOne)((label, size)).map(_.toList))
    ZIO.foreach(lookups)(_.either)

  /** The cases that hold `left` and `right`, a fresh store each, to the same answers. */
  def apply(left: Resource[Task, Of], right: Resource[Task, Of]): Spec[Any, Throwable] =
    def agree(rows: List[Label]): Task[TestResult] =
      def answered(acquire: Resource[Task, Of]) = acquire.use: store =>
        ZIO.foreachDiscard(rows)(row => store.seed(())(labelled(row))) *> answers(store)
      (answered(left) <*> answered(right)).map((left, right) => assertTrue(left == right))

    suite("Lookup kinds agree")(
      test("Equal, single and list, over keys and values that order differently by code unit and by code point"):
        check(Gen.listOfBounded(0, 12)(labelling))(agree)
    ) @@ TestAspect.samples(20)
