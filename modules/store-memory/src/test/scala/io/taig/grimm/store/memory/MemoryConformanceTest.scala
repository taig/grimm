package io.taig.grimm.store.memory

import io.taig.grimm.scenario.Conformance
import zio.*
import zio.interop.catz.*
import zio.test.*

object MemoryConformanceTest extends ZIOSpecDefault:
  override def spec: Spec[TestEnvironment, Any] =
    Conformance(MemoryDatabase.empty[Task].map(_.factory))
