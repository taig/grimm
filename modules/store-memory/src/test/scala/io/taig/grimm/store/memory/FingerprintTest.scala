package io.taig.grimm.store.memory

import io.taig.grimm.Ascending
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.Inline
import io.taig.grimm.Per
import io.taig.grimm.ReadModel
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Agreement
import io.taig.grimm.scenario.Agreement.*
import io.taig.grimm.scenario.Elements.Scheduling
import io.taig.grimm.scenario.Elements.instant
import io.taig.grimm.scenario.Elements.label
import io.taig.grimm.scenario.Elements.session
import io.taig.grimm.scenario.Visitors
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Store
import io.taig.otter.component.JsonComponent.*
import zio.test.*

/** What a read model's fingerprint is, which a stored version is compared with on every deploy. */
object FingerprintTest extends ZIOSpecDefault:
  override val spec: Spec[TestEnvironment, Any] = suite("FingerprintTest")(
    test("a read model whose lookups have at most one ordering keeps the fingerprint it always had"):
      val fingerprints = List(Store.readModels(Visitors.model), Store.readModels(Agreement.model)).flatten
        .filter(_.lookups.forall(_.orderings.sizeIs <= 1))
        .map(readModel => readModel.id.show -> readModel.fingerprint.value)
      // A read model that a scenario gains adds a line, and changes none of the others
      assertTrue(
        fingerprints == List(
          "Visiting v1" -> "7ec319ea331cb6fd",
          "Donors v1" -> "7452ee24e1e3819d",
          "Tally v1" -> "45f28e8f8f7a9376",
          "Labelling v1" -> "82efecc14552af7f",
          "Placing v1" -> "f4acc422c2287806",
          "Finding v1" -> "0163df7b640a6e62",
          "Leaving v1" -> "71b4d7c8e1bfcc82"
        )
      )
    ,
    test("every ordering of a lookup, its direction and its place among them are part of the fingerprint"):
      val declared = readModel(Labelling, labels, version = 1, Inline)
      val fingerprints = List(
        Fingerprint(declared.lookup("sorted")(state => Ascending(state.size, int)).list),
        Fingerprint(
          declared.lookup("sorted")(state => (Ascending(state.size, int), Ascending(state.label, string))).list
        ),
        Fingerprint(
          declared.lookup("sorted")(state => (Ascending(state.size, int), Descending(state.label, string))).list
        ),
        Fingerprint(
          declared.lookup("sorted")(state => (Ascending(state.label, string), Ascending(state.size, int))).list
        )
      )
      assertTrue(fingerprints.distinct == fingerprints)
    ,
    test("the lookups of a read model's object are part of its fingerprint, each by the name of its val"):
      object BySize extends ReadModel(Labelling, labels, version = 1, Inline):
        val bySize = lookup(state => Equal(state.size, int)).list
      object Sized extends ReadModel(Labelling, labels, version = 1, Inline):
        val sized = lookup(state => Equal(state.size, int)).list
      object Without extends ReadModel(Labelling, labels, version = 1, Inline)
      val built = readModel(Labelling, labels, version = 1, Inline)
      val fingerprints = List(BySize, Sized, Without).map(Fingerprint(_))
      assertTrue(
        Fingerprint(BySize) == Fingerprint(built.lookup("bySize")(state => Equal(state.size, int)).list),
        Fingerprint(Without) == Fingerprint(built),
        fingerprints.distinct == fingerprints
      )
    ,
    test("a lookup that counts its rows has the same fingerprint every time it is declared"):
      def declared = readModel(Scheduling, session, version = 1, Inline)
        .lookup("perTopic")(state => Equal(state.published, boolean))
        .counted(state => Per(state.topics, string).highest(state.changed, instant))
      assertTrue(Fingerprint(declared) == Fingerprint(declared))
    ,
    test("what a lookup counts its rows by, and finds the highest value of, is part of the fingerprint"):
      val declared = readModel(Scheduling, session, version = 1, Inline)
      val lookup = declared.lookup("counted")(state => Equal(state.published, boolean))
      val fingerprints = List(
        Fingerprint(declared),
        Fingerprint(lookup.list),
        Fingerprint(lookup.counted(state => Per(state.topics, string))),
        Fingerprint(lookup.counted(state => Per(state.labels, label))),
        Fingerprint(lookup.counted(state => Per(state.topics, string).highest(state.published, boolean))),
        Fingerprint(lookup.counted(state => Per(state.topics, string).highest(state.changed, instant))),
        Fingerprint(lookup.counted(state => Per(state.topics, string).highest(state.size, int))),
        Fingerprint(declared.lookup("counted")(_ => EmptyTuple).counted(state => Per(state.topics, string)))
      )
      assertTrue(fingerprints.distinct == fingerprints)
  )
