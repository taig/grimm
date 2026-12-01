package io.taig.grimm.store.postgres

/** Grimm's own tables, as forward-only migrations: the `n`th entry takes a schema from internal version `n` to `n + 1`.
  * A released migration is never edited, only followed by another one. Each statement is given the quoted schema.
  */
private[postgres] object Migrations:
  val all: List[List[String => String]] = List(
    List(
      schema => s"""CREATE TABLE $schema.grimm_event (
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
      schema => s"CREATE INDEX grimm_event_tags ON $schema.grimm_event USING gin (tags) WITH (fastupdate = off)",
      schema => s"CREATE INDEX grimm_event_type_position ON $schema.grimm_event (type, position)"
    ),
    List(
      schema => s"""CREATE TABLE $schema.grimm_read_model (
                   |  name text NOT NULL,
                   |  version integer NOT NULL,
                   |  fingerprint text NOT NULL,
                   |  position bigint NOT NULL,
                   |  current boolean NOT NULL,
                   |  PRIMARY KEY (name, version)
                   |)""".stripMargin,
      // Exactly one current version per read model, which its view shows
      schema => s"CREATE UNIQUE INDEX grimm_read_model_current ON $schema.grimm_read_model (name) WHERE current"
    ),
    List(
      // Why a version's runner failed last, if it hasn't advanced since: where, and the exception's class
      schema => s"ALTER TABLE $schema.grimm_read_model ADD COLUMN failed_position bigint, ADD COLUMN failure text",
      // The lease of the one node that runs the store's runners, until it expires by the database's clock
      schema => s"""CREATE TABLE $schema.grimm_runner_lock (
                   |  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                   |  holder uuid NOT NULL,
                   |  expires timestamptz NOT NULL
                   |)""".stripMargin
    ),
    List(
      // A tombstone is a subject without a key, destroyed at some time
      schema => s"""CREATE TABLE $schema.grimm_key (
                   |  subject text PRIMARY KEY,
                   |  key bytea,
                   |  destroyed_at timestamptz,
                   |  CHECK ((key IS NULL) = (destroyed_at IS NOT NULL))
                   |)""".stripMargin
    ),
    List(
      // The erasure runner: the erasure event types it is registered for, as a sorted JSON array of their names, its
      // checkpoint, and why it failed last, if it hasn't advanced since
      schema => s"""CREATE TABLE $schema.grimm_erasure (
                   |  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                   |  types jsonb NOT NULL,
                   |  position bigint NOT NULL,
                   |  failed_position bigint,
                   |  failure text
                   |)""".stripMargin
    ),
    List(
      // Every automation registered, with its checkpoint and why its runner failed last, if it hasn't advanced since
      schema => s"""CREATE TABLE $schema.grimm_automation (
                   |  name text PRIMARY KEY,
                   |  position bigint NOT NULL,
                   |  failed_position bigint,
                   |  failure text
                   |)""".stripMargin
    )
  )

  /** The internal version a schema has once every migration is applied. */
  val version: Int = all.size
