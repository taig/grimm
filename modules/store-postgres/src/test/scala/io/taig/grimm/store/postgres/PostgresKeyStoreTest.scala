package io.taig.grimm.store.postgres

import cats.effect.Resource
import io.taig.grimm.scenario.KeyStores
import zio.*
import zio.interop.catz.*
import zio.test.*

/** The key store suite on a fresh schema each case, which a backend migrates first. Tagged `postgres`, so a run without
  * Docker can leave it out.
  */
object PostgresKeyStoreTest extends ZIOSpecDefault:
  override val spec: Spec[TestEnvironment, Any] =
    KeyStores(
      Resource
        .eval(TestPostgres.fresh)
        .evalTap(config => PostgresBackend.factory[Task](config).backend.use_)
        .flatMap(PostgresKeyStore[Task](_))
    )
      @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
