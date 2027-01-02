package io.taig.grimm.store.memory

import io.taig.grimm.Ascending
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.Inline
import io.taig.grimm.Per
import io.taig.grimm.Range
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
      object BySize extends ReadModel(Labelling, labels, version = 1, Inline):
        val sorted = lookup(state => Ascending(state.size, int)).list
      object ByBoth extends ReadModel(Labelling, labels, version = 1, Inline):
        val sorted = lookup(state => (Ascending(state.size, int), Ascending(state.label, string))).list
      object ByDescendingLabel extends ReadModel(Labelling, labels, version = 1, Inline):
        val sorted = lookup(state => (Ascending(state.size, int), Descending(state.label, string))).list
      object ByLabelFirst extends ReadModel(Labelling, labels, version = 1, Inline):
        val sorted = lookup(state => (Ascending(state.label, string), Ascending(state.size, int))).list
      val fingerprints = List(BySize, ByBoth, ByDescendingLabel, ByLabelFirst).map(Fingerprint(_))
      assertTrue(fingerprints.distinct == fingerprints)
    ,
    test("when rows are due is part of the fingerprint, and isn't an ordering or a range like any other"):
      object Due extends ReadModel(Waiting, chore, version = 1, Inline):
        val found = lookup(state => Ascending(state.size, int)).due(state => state.due)
      object DueAlone extends ReadModel(Waiting, chore, version = 1, Inline):
        val found = lookup(_ => EmptyTuple).due(state => state.due)
      object Ordered extends ReadModel(Waiting, chore, version = 1, Inline):
        val found = lookup(state => (Ascending(state.size, int), Ascending(state.due, Agreement.instant))).paged
      object Ranged extends ReadModel(Waiting, chore, version = 1, Inline):
        val found = lookup(state =>
          (Range(state.due, Agreement.instant), Ascending(state.size, int), Ascending(state.due, Agreement.instant))
        ).paged
      val fingerprints = List(Due, DueAlone, Ordered, Ranged).map(Fingerprint(_))
      assertTrue(fingerprints.distinct == fingerprints)
    ,
    test("the lookups of a read model's object are part of its fingerprint, each by the name of its val"):
      object BySize extends ReadModel(Labelling, labels, version = 1, Inline):
        val bySize = lookup(state => Equal(state.size, int)).list
      object Sized extends ReadModel(Labelling, labels, version = 1, Inline):
        val sized = lookup(state => Equal(state.size, int)).list
      object Without extends ReadModel(Labelling, labels, version = 1, Inline)
      val fingerprints = List(BySize, Sized, Without).map(Fingerprint(_))
      assertTrue(
        Fingerprint(Without) == Fingerprint(readModel(Labelling, labels, version = 1, Inline)),
        fingerprints.distinct == fingerprints
      )
    ,
    test("a lookup that counts its rows has the same fingerprint every time it is declared"):
      def fingerprint =
        object Declared extends ReadModel(Scheduling, session, version = 1, Inline):
          val perTopic = lookup(state => Equal(state.published, boolean))
            .counted(state => Per(state.topics, string).highest(state.changed, instant))
        Fingerprint(Declared)
      assertTrue(fingerprint == fingerprint)
    ,
    test("what a lookup counts its rows by, and finds the highest value of, is part of the fingerprint"):
      val Without = readModel(Scheduling, session, version = 1, Inline)
      object Listed extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(state => Equal(state.published, boolean)).list
      object PerTopic extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(state => Equal(state.published, boolean)).counted(state => Per(state.topics, string))
      object PerLabel extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(state => Equal(state.published, boolean)).counted(state => Per(state.labels, label))
      object HighestPublished extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(state => Equal(state.published, boolean))
          .counted(state => Per(state.topics, string).highest(state.published, boolean))
      object HighestChanged extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(state => Equal(state.published, boolean))
          .counted(state => Per(state.topics, string).highest(state.changed, instant))
      object HighestSize extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(state => Equal(state.published, boolean))
          .counted(state => Per(state.topics, string).highest(state.size, int))
      object Unfiltered extends ReadModel(Scheduling, session, version = 1, Inline):
        val counted = lookup(_ => EmptyTuple).counted(state => Per(state.topics, string))
      val readModels =
        List(Without, Listed, PerTopic, PerLabel, HighestPublished, HighestChanged, HighestSize, Unfiltered)
      val fingerprints = readModels.map(Fingerprint(_))
      assertTrue(fingerprints.distinct == fingerprints)
  )
