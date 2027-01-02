package io.taig.grimm.store.postgres

import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import zio.RIO
import zio.Scope
import zio.Task
import zio.ZIO

import java.util.UUID

/** The one PostGIS container every Postgres suite of a module's test run shares, started on first use. Testcontainers
  * removes it when the JVM exits, so the build runs these tests in a JVM of their own: the sbt server's outlives the
  * run. There is no tag for PostgreSQL 18 alone, so the PostGIS version is pinned alongside it.
  *
  * Its database has every extension a lookup kind needs, created once, as an operator creates them: Grimm never does.
  */
object TestPostgres:
  private val image: DockerImageName =
    DockerImageName.parse("postgis/postgis:18-3.7").asCompatibleSubstituteFor("postgres")

  /** The extensions every lookup kind together needs. */
  val extensions: List[String] = List("btree_gin", "btree_gist", "cube")

  // Suites run their cases in parallel, and each case's store opens a pool of its own
  private lazy val started: PostgreSQLContainer = start()

  private def start(): PostgreSQLContainer =
    val container = new PostgreSQLContainer(image)
    // Commit timestamps show the order appends committed in, which the load test compares with their positions.
    // Statements are only counted in a `counting` database, and plans only logged in an `explaining` one
    container.withCommand(
      "postgres",
      "-c",
      "fsync=off",
      "-c",
      "max_connections=500",
      "-c",
      "track_commit_timestamp=on",
      "-c",
      "shared_preload_libraries=pg_stat_statements,auto_explain",
      "-c",
      "pg_stat_statements.track=none"
    )
    container.start()
    extensions.foreach(name => psql(container, container.getDatabaseName, s"CREATE EXTENSION IF NOT EXISTS $name"))
    container

  val container: Task[PostgreSQLContainer] = ZIO.attemptBlocking(started)

  /** A container that no other case uses, so that one may be [[silenced]]. */
  val alone: RIO[Scope, PostgreSQLContainer] =
    ZIO.acquireRelease(ZIO.attemptBlocking(start()))(container => ZIO.attemptBlocking(container.stop()).orDie)

  /** Runs `task` while nothing that runs in `container` gets to do anything. Its connections stay open, and what is
    * sent over them is acknowledged, but never answered before `task` ended.
    */
  def silenced[A](container: PostgreSQLContainer)(task: Task[A]): Task[A] =
    val docker = container.getDockerClient
    val id = container.getContainerId
    ZIO.acquireReleaseWith(ZIO.attemptBlocking(docker.pauseContainerCmd(id).exec()))(_ =>
      ZIO.attemptBlocking(docker.unpauseContainerCmd(id).exec()).orDie
    )(_ => task)

  /** How many connections there are to the database of `container`, or to `database` in it. */
  def connections(container: PostgreSQLContainer): Task[Int] = connections(container, container.getDatabaseName)

  def connections(container: PostgreSQLContainer, database: String): Task[Int] =
    ZIO.attemptBlocking(
      psql(
        container,
        container.getDatabaseName,
        s"SELECT count(*) FROM pg_stat_activity WHERE datname = '$database' AND pid <> pg_backend_pid()"
      ).toInt
    )

  /** Runs `sql` through `psql` inside `container`, on `database`, and returns its unaligned, tuples-only output. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def psql(container: PostgreSQLContainer, database: String, sql: String): String =
    val result = container.execInContainer("psql", "-U", container.getUsername, "-d", database, "-tAc", sql)
    if result.getExitCode == 0 then result.getStdout.trim else throw new IllegalStateException(result.getStderr)

  /** Settings for a schema no other case uses, on the shared container. */
  val fresh: Task[PostgresConfig] = container.map(config)

  /** Settings for a schema no other case uses, on `container`. */
  def config(container: PostgreSQLContainer): PostgresConfig =
    PostgresConfig(
      host = container.getHost,
      port = container.getMappedPort(5432),
      database = container.getDatabaseName,
      user = container.getUsername,
      password = container.getPassword,
      schema = "grimm_" + UUID.randomUUID().toString.replace("-", ""),
      poolSize = 4
    )

  /** Settings for a database of its own on the shared container, which has no extension. */
  val bare: Task[PostgresConfig] =
    for
      config <- fresh
      container <- container
      _ <- ZIO.attemptBlocking(psql(container, container.getDatabaseName, s"CREATE DATABASE ${config.schema}"))
    yield config.copy(database = config.schema)

  /** Settings for a database of its own, as [[bare]] ones are, in which Postgres counts the statements it executes. */
  val counting: Task[PostgresConfig] =
    for
      config <- bare
      container <- container
      _ <- ZIO.attemptBlocking:
        psql(
          container,
          config.database,
          s"""CREATE EXTENSION pg_stat_statements;
              ALTER DATABASE ${config.database} SET pg_stat_statements.track = 'top'"""
        )
    yield config

  /** Settings for a database of its own, as [[bare]] ones are, in which Postgres logs the plan of every statement that
    * it executes.
    */
  val explaining: Task[PostgresConfig] =
    for
      config <- bare
      container <- container
      _ <- ZIO.attemptBlocking:
        psql(
          container,
          config.database,
          s"ALTER DATABASE ${config.database} SET auto_explain.log_min_duration = 0"
        )
    yield config

  /** The plans of the statements that hold `text` among those on the tables of `config`'s schema that Postgres executed
    * in an [[explaining]] database, in their order, as far as they reached its log.
    */
  def plans(config: PostgresConfig, text: String): Task[List[String]] =
    container.flatMap: container =>
      ZIO.attemptBlocking:
        container.getLogs
          .split("duration: [0-9.]+ ms  plan:")
          .toList
          .drop(1)
          // A plan's lines are indented, and the next entry of the log isn't
          .map(_.linesIterator.takeWhile(line => line.isEmpty || line.head.isWhitespace).mkString("\n"))
          .filter(logged => logged.contains(s"\"${config.schema}\".") && logged.contains(text))

  /** How many statements on the tables of `config`'s schema Postgres executed so far, in a [[counting]] database. */
  def executed(config: PostgresConfig): Task[Int] = summarized(config, "coalesce(sum(calls), 0)").map(_.toInt)

  /** The statements on the tables of `config`'s schema that Postgres executed so far, in a [[counting]] database, each
    * once.
    */
  def statements(config: PostgresConfig): Task[List[String]] =
    summarized(config, "coalesce(json_agg(query), '[]')").flatMap: queries =>
      ZIO.fromEither(io.circe.parser.decode[List[String]](queries))

  /** The `aggregate`, an SQL expression over `pg_stat_statements`, of the statements on the tables of `config`'s schema
    * that Postgres executed so far, in a [[counting]] database.
    */
  private def summarized(config: PostgresConfig, aggregate: String): Task[String] =
    container.flatMap: container =>
      ZIO.attemptBlocking:
        psql(
          container,
          config.database,
          s"""SELECT $aggregate FROM pg_stat_statements
              JOIN pg_database ON pg_database.oid = dbid
              WHERE datname = '${config.database}' AND query LIKE '%"${config.schema}".%'"""
        )
