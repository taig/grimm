package io.taig.grimm.store.memory

import cats.effect.Async
import cats.effect.Resource
import io.taig.grimm.EventModel
import io.taig.grimm.store.Store

extension (store: Store.type)
  /** A fresh in-memory store of `model`, with the guarantees of the Postgres store: what passes here passes there. */
  def memory[F[_]](using
      Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      settings: Store.Settings = Store.Settings.default
  ): Resource[F, Store[F, X]] = Store(model, readModels => Resource.eval(MemoryBackend[F](readModels)), settings)
