package io.taig.grimm.store.postgres

import scala.concurrent.duration.*

/** Where a Postgres store lives and how it connects. The store opens every connection it uses itself (ADR 0005), so the
  * driver never appears here.
  *
  * @param schema
  *   the one store this schema holds, created if it doesn't exist
  * @param poolSize
  *   the most connections the store holds open at once
  * @param lockTimeout
  *   how long an append waits for the store-wide lock before it fails as a [[io.taig.grimm.store.Defect.LockTimeout]]
  * @param batchSize
  *   how many events one statement of a read fetches
  */
final case class PostgresConfig(
    host: String,
    port: Int,
    database: String,
    user: String,
    password: String,
    schema: String,
    poolSize: Int = PostgresConfig.Defaults.poolSize,
    lockTimeout: FiniteDuration = PostgresConfig.Defaults.lockTimeout,
    batchSize: Int = PostgresConfig.Defaults.batchSize
)

object PostgresConfig:
  object Defaults:
    val poolSize: Int = 10
    val lockTimeout: FiniteDuration = 5.seconds
    val batchSize: Int = 1000
