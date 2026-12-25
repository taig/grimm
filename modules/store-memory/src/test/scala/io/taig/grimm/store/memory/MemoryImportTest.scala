package io.taig.grimm.store.memory

import fs2.Stream
import io.taig.grimm.scenario.Imports
import io.taig.grimm.store.Import
import zio.*
import zio.interop.catz.*
import zio.test.*

/** What an import asks of the in-memory backend alone. */
object MemoryImportTest extends ZIOSpecDefault:
  override val spec: Spec[TestEnvironment, Any] =
    suite("An import in memory")(
      test("takes any number of batches"):
        // Far more than calls fit a stack, were each batch to nest one in the commit
        val batches = 200000
        for
          _ <- TestClock.setTime(Imports.wednesday)
          database <- MemoryDatabase.empty[Task]
          _ <- Import[Task](Imports.model, database.factory, since = Imports.monday)(
            Stream.range(0, batches).map(index => List(Imports.loan(index.toString)))
          )
          events <- database.state.get.map(_.events.size)
        yield assertTrue(events == batches)
    )
