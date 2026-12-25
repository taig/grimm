package io.taig.grimm.store.memory

import cats.effect.Resource
import io.taig.grimm.scenario.KeyStores
import zio.*
import zio.interop.catz.*
import zio.test.*

object MemoryKeyStoreTest extends ZIOSpecDefault:
  override val spec: Spec[TestEnvironment, Any] = KeyStores(Resource.eval(MemoryKeyStore.empty[Task]))
