package io.taig.grimm.store.postgres

import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import zio.Task
import zio.ZIO

import java.util.UUID

/** The one PostGIS container every Postgres suite of a test run shares, started on first use. Testcontainers removes it
  * when the JVM exits. There is no tag for PostgreSQL 18 alone, so the PostGIS version is pinned alongside it.
  */
object TestPostgres:
  private val image: DockerImageName =
    DockerImageName.parse("postgis/postgis:18-3.7").asCompatibleSubstituteFor("postgres")

  // Suites run their cases in parallel, and each case's store opens a pool of its own
  private lazy val started: PostgreSQLContainer =
    val container = new PostgreSQLContainer(image)
    container.withCommand("postgres", "-c", "fsync=off", "-c", "max_connections=500")
    container.start()
    container

  val container: Task[PostgreSQLContainer] = ZIO.attemptBlocking(started)

  /** Settings for a schema no other case uses, on the shared container. */
  val fresh: Task[PostgresConfig] = container.map: container =>
    PostgresConfig(
      host = container.getHost,
      port = container.getMappedPort(5432),
      database = container.getDatabaseName,
      user = container.getUsername,
      password = container.getPassword,
      schema = "grimm_" + UUID.randomUUID().toString.replace("-", ""),
      poolSize = 4
    )
