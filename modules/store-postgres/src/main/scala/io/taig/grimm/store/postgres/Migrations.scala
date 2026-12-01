package io.taig.grimm.store.postgres

/** Grimm's own tables, as forward-only migrations: the `n`th entry takes a schema from internal version `n` to `n + 1`.
  * A released migration is never edited, only followed by another one. Each statement is given the quoted schema.
  *
  * No name these tables, their indexes and constraints are given, or that Postgres gives them, may start with `view_`
  * or hold `_v` followed by a digit: those are the names of the read models' views and versions (ADR 0028).
  */
private[postgres] object Migrations:
  val all: List[List[String => String]] = List(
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
      schema => s"""CREATE TABLE $schema.read_model (
                   |  name text NOT NULL,
                   |  version integer NOT NULL,
                   |  fingerprint text NOT NULL,
                   |  position bigint NOT NULL,
                   |  current boolean NOT NULL,
                   |  PRIMARY KEY (name, version)
                   |)""".stripMargin,
      // Exactly one current version per read model, which its view shows
      schema => s"CREATE UNIQUE INDEX read_model_current ON $schema.read_model (name) WHERE current"
    ),
    List(
      // Why a version's runner failed last, if it hasn't advanced since: where, and the exception's class
      schema => s"ALTER TABLE $schema.read_model ADD COLUMN failed_position bigint, ADD COLUMN failure text",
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
      // The erasure runner: the erasure event types it is registered for, as a sorted JSON array of their names, its
      // checkpoint, and why it failed last, if it hasn't advanced since
      schema => s"""CREATE TABLE $schema.erasure (
                   |  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                   |  types jsonb NOT NULL,
                   |  position bigint NOT NULL,
                   |  failed_position bigint,
                   |  failure text
                   |)""".stripMargin
    ),
    List(
      // The registry: every runner registered, by its kind and its identity within it, with its checkpoint and why it
      // failed last, if it hasn't advanced since (ADR 0031)
      schema => s"""CREATE TABLE $schema.checkpoint (
                   |  kind text NOT NULL,
                   |  identity text NOT NULL,
                   |  position bigint NOT NULL,
                   |  failed_position bigint,
                   |  failure text,
                   |  PRIMARY KEY (kind, identity)
                   |)""".stripMargin
    )
  )

  /** The internal version a schema has once every migration is applied. */
  val version: Int = all.size
