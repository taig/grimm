package io.taig.grimm.store.postgres

import org.testcontainers.postgresql.PostgreSQLContainer
import zio.ZIO
import zio.test.*

/** Proves the Postgres test infrastructure works end to end: Docker, Testcontainers and the PostGIS image every
  * Postgres suite runs on.
  */
object PostgisContainerTest extends ZIOSpecDefault:
  /** Runs `sql` through `psql` inside the container and returns its unaligned, tuples-only output. */
  private def query(container: PostgreSQLContainer, sql: String): ZIO[Any, Throwable, String] = ZIO
    .attemptBlocking:
      container.execInContainer("psql", "-U", container.getUsername, "-d", container.getDatabaseName, "-tAc", sql)
    .filterOrElseWith(_.getExitCode == 0)(result => ZIO.fail(new IllegalStateException(result.getStderr)))
    .map(_.getStdout.trim)

  override def spec: Spec[TestEnvironment, Any] = suite("PostgisContainerTest")(
    test("starts PostgreSQL 18 with PostGIS available"):
      for
        container <- TestPostgres.container
        major <- query(container, "SELECT current_setting('server_version_num')::int / 10000")
        postgis <- query(container, "SELECT count(*) FROM pg_available_extensions WHERE name = 'postgis'")
      yield assertTrue(major == "18", postgis == "1")
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
