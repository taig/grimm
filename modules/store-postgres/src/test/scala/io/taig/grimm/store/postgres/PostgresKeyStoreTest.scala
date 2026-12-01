package io.taig.grimm.store.postgres

import cats.effect.Resource
import io.taig.grimm.scenario.KeyStores
import skunk.codec.all.text
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

/** The key store suite on a fresh schema each case, which a backend migrates first. Tagged `postgres`, so a run without
  * Docker can leave it out.
  */
object PostgresKeyStoreTest extends ZIOSpecDefault:
  /** A fresh schema, migrated by a backend. */
  val migrated: Task[PostgresConfig] =
    TestPostgres.fresh.tap(config => PostgresBackend.factory[Task](config).backend.use_)

  override def spec: Spec[TestEnvironment, Any] =
    suite("PostgresKeyStore")(
      KeyStores(Resource.eval(migrated).flatMap(PostgresKeyStore[Task](_))),
      test("a tombstone keeps no time: the key table holds a subject and its key alone"):
        for
          config <- migrated
          columns <- PostgresBackend
            .pool[Task](config, config.poolSize)
            .use(
              _.use(
                _.execute(
                  sql"""SELECT column_name::text FROM information_schema.columns
                        WHERE table_schema = $text AND table_name = 'key' ORDER BY ordinal_position"""
                    .query(text)
                )(config.schema)
              )
            )
        yield assertTrue(columns == List("subject", "key"))
    )
      @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
