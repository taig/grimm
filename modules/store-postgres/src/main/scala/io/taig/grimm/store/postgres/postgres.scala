package io.taig.grimm.store.postgres

import cats.effect.Async
import cats.effect.Resource
import io.taig.grimm.EventModel
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store

extension (store: Store.type)
  /** The store of `model` in the Postgres schema `config` names, which it creates and migrates on acquire, reporting
    * what acquiring it does to `signals`. It opens its own pool, and releasing the store closes it.
    */
  def postgres[F[_]](using
      Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      config: PostgresConfig,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] = Store(model, PostgresBackend[F](config, _), settings, signals)
