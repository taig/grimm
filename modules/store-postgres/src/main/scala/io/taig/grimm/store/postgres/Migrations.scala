package io.taig.grimm.store.postgres

/** Grimm's own tables, as forward-only migrations: the `n`th entry takes a schema from internal version `n` to `n + 1`.
  * A released migration is never edited, only followed by another one.
  *
  * All of them that a schema lacks run in the transaction that ends the tenure of the version before (ADR 0059), so
  * every append waits for them. That transaction may read personal values through the key store, over a connection of
  * its own. So a migration that locks `key` against reads would wait for itself, and needs another way first.
  *
  * No name these tables, their indexes and constraints are given, or that Postgres gives them, may start with `view_`
  * or hold `_v` followed by a digit: those are the names of the read models' views and versions (ADR 0028).
  */
private[postgres] object Migrations:
  /** What one migration runs: statements, each of which is given the quoted schema. */
  type Migration = List[String => String]

  val all: List[Migration] = List(
    List(
      schema => s"""CREATE TABLE $schema.event (
                   |  position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                   |  id uuid NOT NULL UNIQUE,
                   |  type text NOT NULL,
                   |  version integer NOT NULL,
                   |  tags text[] NOT NULL,
                   |  data jsonb NOT NULL,
                   |  metadata jsonb NOT NULL,
                   |  recorded timestamptz NOT NULL
                   |)""".stripMargin,
      // With a pending list, whichever append happens to fill it would flush it while holding the store-wide lock
      schema => s"CREATE INDEX event_tags ON $schema.event USING gin (tags) WITH (fastupdate = off)",
      schema => s"CREATE INDEX event_type_position ON $schema.event (type, position)"
    ),
    List(
      // What a read model version is. Its checkpoint is its registration in `checkpoint` (ADR 0031)
      schema => s"""CREATE TABLE $schema.read_model (
                   |  name text NOT NULL,
                   |  version integer NOT NULL,
                   |  fingerprint text NOT NULL,
                   |  current boolean NOT NULL,
                   |  PRIMARY KEY (name, version)
                   |)""".stripMargin,
      // Exactly one current version per read model, which its view shows
      schema => s"CREATE UNIQUE INDEX read_model_current ON $schema.read_model (name) WHERE current"
    ),
    List(
      // The lease of the one node that runs the store's runners, until it expires by the clock of the node that took it
      schema => s"""CREATE TABLE $schema.runner_lock (
                   |  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                   |  holder uuid NOT NULL,
                   |  expires timestamptz NOT NULL
                   |)""".stripMargin
    ),
    List(
      // A tombstone is a subject without a key. It keeps no time: the erasure event records when (ADR 0030)
      schema => s"""CREATE TABLE $schema.key (
                   |  subject text PRIMARY KEY,
                   |  key bytea
                   |)""".stripMargin
    ),
    List(
      // The registry: every runner registered, by its kind and its name and version within it, with its checkpoint and
      // why it failed last, if it hasn't advanced since (ADR 0031). A read model version is named by its read model's
      // name and its version, so it joins `read_model`. The erasure runner is named by the fingerprint of its erasure
      // event types and an automation by its name, both with version 0
      schema => s"""CREATE TABLE $schema.checkpoint (
                   |  kind text NOT NULL,
                   |  name text NOT NULL,
                   |  version integer NOT NULL,
                   |  position bigint NOT NULL,
                   |  failed_position bigint,
                   |  failure text,
                   |  PRIMARY KEY (kind, name, version)
                   |)""".stripMargin
    ),
    List(
      // The tagging of each event type that a store was started with last, or that its history was imported with. It is
      // held to it once it holds an event of that type (ADR 0048)
      schema => s"""CREATE TABLE $schema.event_type (
                   |  name text PRIMARY KEY,
                   |  tags jsonb NOT NULL
                   |)""".stripMargin
    ),
    List(
      // The tenure that holds the store: its number, and the fingerprint of the application version it is of. It has no
      // row until an application version takes the store over (ADR 0056). No later migration may change this table: a
      // release that knows none of it reads the number before each of its writes, to notice that it was replaced
      schema => s"""CREATE TABLE $schema.tenure (
                   |  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                   |  number bigint NOT NULL,
                   |  version text NOT NULL
                   |)""".stripMargin
    ),
    List(
      // Whether the application version that holds the store declares this version, and so keeps it up (ADR 0057). Which
      // ones the last one before this column declared isn't known, so none of them is taken to be
      schema => s"ALTER TABLE $schema.read_model ADD COLUMN maintained boolean NOT NULL DEFAULT false"
    ),
    List(
      // What each runner took and isn't done with, by the key of it: the position of an event, as a number, or the key
      // of a row, as an array of texts. An entry of a row says at which position it took it (ADR 0071). If it failed, it
      // says when the first attempt that did was started, how often it failed, and the class of the last error (ADR
      // 0065). If an attempt at it began and hasn't ended, it says on which node and when (ADR 0070). The runner is named
      // as in `checkpoint`
      schema => s"""CREATE TABLE $schema.entry (
                   |  kind text NOT NULL,
                   |  name text NOT NULL,
                   |  version integer NOT NULL,
                   |  key jsonb NOT NULL,
                   |  position bigint,
                   |  tried timestamptz,
                   |  due timestamptz NOT NULL,
                   |  failures integer NOT NULL,
                   |  failure text,
                   |  node uuid,
                   |  started timestamptz,
                   |  PRIMARY KEY (kind, name, version, key),
                   |  CHECK (jsonb_typeof(key) = CASE WHEN position IS NULL THEN 'number' ELSE 'array' END),
                   |  CHECK ((failures > 0) = (failure IS NOT NULL)),
                   |  CHECK ((tried IS NULL) = (failure IS NULL)),
                   |  CHECK ((node IS NULL) = (started IS NULL))
                   |)""".stripMargin,
      // A runner asks for the one due first, however many there are
      schema => s"CREATE INDEX entry_due ON $schema.entry (kind, name, version, due, key)"
    ),
    // The runner lock is an advisory lock (ADR 0066)
    List(schema => s"DROP TABLE $schema.runner_lock"),
    List(
      // Until when a runner pauses, as its port asked to be left alone, how often in a row that did, and how long the
      // runner paused in all (ADR 0069)
      schema => s"""ALTER TABLE $schema.checkpoint
                   |  ADD COLUMN paused_until timestamptz,
                   |  ADD COLUMN refusals integer,
                   |  ADD COLUMN paused_for interval NOT NULL DEFAULT '0',
                   |  ADD CHECK ((paused_until IS NULL) = (refusals IS NULL))""".stripMargin,
      schema => s"ALTER TABLE $schema.checkpoint ALTER COLUMN paused_for DROP DEFAULT"
    )
  )

  /** The internal version a schema has once every migration is applied. */
  val version: Int = all.size
