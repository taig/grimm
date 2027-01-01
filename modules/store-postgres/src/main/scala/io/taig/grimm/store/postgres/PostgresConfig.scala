package io.taig.grimm.store.postgres

import scala.concurrent.duration.*

/** Where a Postgres store lives and how it connects. The store opens every connection it uses itself (ADR 0005), so the
  * driver never appears here.
  *
  * The schema belongs to the store alone (ADR 0028). It holds Grimm's own tables, such as `event` and `key`, each read
  * model version's table, `<name>_v<n>`, and the view of each read model's current version, `view_<name>`, which is
  * what the application's own SQL reads. Grimm grants nothing. A role that only reads the read models needs `USAGE` on
  * the schema and `SELECT` on each `view_<name>`, granted again for every read model a deploy adds. A grant on every
  * table in the schema would cover `key` as well, which holds the key of every data subject's personal values.
  *
  * @param schema
  *   the one store this schema holds, created if it doesn't exist. A second store in the same database needs a schema
  *   of its own
  * @param poolSize
  *   the most connections the store's pool holds open at once. Besides them, a node holds one more for as long as it
  *   has the store prepared or open, by which the other nodes see that it does, and whether it runs the runners (ADR
  *   0058, ADR 0066), and on which Postgres tells it of every append (ADR 0067). Postgres shows that one as `grimm` and
  *   the node's id. It has to reach Postgres itself, or a pooler that keeps one session per connection
  * @param keyPoolSize
  *   the most connections the key store holds open at once, besides the store's, so an append holding the store-wide
  *   lock can always fetch its keys
  * @param lockTimeout
  *   how long an append, the last attempt of a command, a rebuild or an import waits for the store-wide lock before it
  *   fails as a [[io.taig.grimm.store.Defect.LockTimeout]]. The takeover by a new application version, which every
  *   append waits for, waits as long for the writes that run already, and half as long for whoever still reads a view
  *   or a table that it replaces, and so does a migration of Grimm's own tables
  * @param batchSize
  *   how many events one statement of a read fetches
  */
final case class PostgresConfig(
    host: String,
    port: Int,
    database: String,
    user: String,
    password: String,
    schema: String = PostgresConfig.Defaults.schema,
    poolSize: Int = PostgresConfig.Defaults.poolSize,
    keyPoolSize: Int = PostgresConfig.Defaults.keyPoolSize,
    lockTimeout: FiniteDuration = PostgresConfig.Defaults.lockTimeout,
    batchSize: Int = PostgresConfig.Defaults.batchSize
)

object PostgresConfig:
  object Defaults:
    val schema: String = "grimm"
    val poolSize: Int = 10
    val keyPoolSize: Int = 2
    val lockTimeout: FiniteDuration = 5.seconds
    val batchSize: Int = 1000
