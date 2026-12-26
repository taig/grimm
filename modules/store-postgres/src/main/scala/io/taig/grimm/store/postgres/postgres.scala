package io.taig.grimm.store.postgres

import cats.effect.Async
import cats.effect.Resource
import io.taig.grimm.EventModel
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store

extension (store: Store.type)
  /** The store of `model` in the Postgres schema `config` names, which it creates and migrates on acquire, reporting
    * what acquiring it does to `signals`. It opens its own pools, the store's and the key store's, and releasing the
    * store closes them. To open it in two steps, [[Store.prepare]] it over a [[PostgresBackend.factory]].
    */
  def postgres[F[_]](using
      Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      config: PostgresConfig,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] = Store(model, PostgresBackend.factory[F](config), settings, signals)
