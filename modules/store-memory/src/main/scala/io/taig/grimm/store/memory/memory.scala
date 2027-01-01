package io.taig.grimm.store.memory

import cats.effect.Async
import cats.effect.Resource
import io.taig.grimm.EventModel
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store

extension (store: Store.type)
  /** A fresh in-memory store of `model`, with the guarantees of the Postgres store: what passes here passes there. To
    * acquire a store again over the same events, as a deploy does, acquire it over a [[MemoryDatabase]].
    */
  def memory[F[_]](using
      Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] = Resource.eval(MemoryDatabase.empty[F]).flatMap(_.store(model, settings, signals))
