package io.taig.grimm.store.postgres

import org.testcontainers.postgresql.PostgreSQLContainer
import zio.Task
import zio.ZIO
import zio.test.*

/** Proves the Postgres test infrastructure works end to end: Docker, Testcontainers and the PostGIS image every
  * Postgres suite runs on, with the extensions the lookup kinds need.
  */
object PostgisContainerTest extends ZIOSpecDefault:
  private def query(container: PostgreSQLContainer, sql: String): Task[String] =
    ZIO.attemptBlocking(TestPostgres.psql(container, container.getDatabaseName, sql))

  override def spec: Spec[TestEnvironment, Any] = suite("PostgisContainerTest")(
    test("starts PostgreSQL 18 with PostGIS available"):
      for
        container <- TestPostgres.container
        major <- query(container, "SELECT current_setting('server_version_num')::int / 10000")
        postgis <- query(container, "SELECT count(*) FROM pg_available_extensions WHERE name = 'postgis'")
        installed <- query(container, "SELECT string_agg(extname, ',' ORDER BY extname) FROM pg_extension")
      yield assertTrue(
        major == "18",
        postgis == "1",
        TestPostgres.extensions.forall(installed.split(',').contains)
      )
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
