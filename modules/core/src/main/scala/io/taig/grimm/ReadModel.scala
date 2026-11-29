package io.taig.grimm

import io.taig.otter.Json

/** Durable state kept up to date by a projection, one row per key of the tag types the projection is kept by, or one
  * row for a global projection, so the application can answer lookups. Its name is its projection's, `N`, and `K` is
  * what it is fetched by: a value of the kept-by tag type, or `Unit` for a global projection.
  *
  * A row is its key, the state as JSON through `schema`, and the position of the last event folded into it. Every
  * change to the declaration is a new `version`.
  */
final class ReadModel[N <: String, S, K, D <: Delivery, M] private[grimm] (
    val projection: Projection[N, S, ?, M],
    val schema: Json[S],
    val version: Int,
    val delivery: D
):
  /** The name, its projection's. */
  def name: N = projection.name

  /** The name and version, which identify the stored rows. */
  def id: ReadModel.Id = ReadModel.Id(name, version)

object ReadModel:
  /** A read model's identity: its name and version. */
  final case class Id(name: String, version: Int):
    /** Shown as `Agenda v1`. */
    def show: String = s"$name v$version"

  /** The name of a read model, from its type. */
  type Name[X] <: String = X match
    case ReadModel[n, ?, ?, ?, ?] => n

/** How a read model is kept up to date. */
sealed trait Delivery

object Delivery:
  /** In the same commit as the append that writes its events, so a command followed by a fetch reads its own write. */
  case object Inline extends Delivery
