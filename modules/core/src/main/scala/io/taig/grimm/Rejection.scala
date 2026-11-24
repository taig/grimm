package io.taig.grimm

import io.taig.otter.Json

/** A rejection as `decide` returns it: a named reason, with data if its declaration carries a schema. */
sealed trait Rejected[+N <: String]:
  def rejection: Rejection[? <: N]

object Rejected:
  /** A rejection with data, `ScheduleOverlap(session)`. */
  final case class Of[N <: String, A] private[grimm] (rejection: Rejection.Of[N, A], data: A) extends Rejected[N]

/** A declared rejection: a permanent literal name `N`, shareable between commands. */
sealed trait Rejection[N <: String]:
  def name: N

  def description: Option[String]

object Rejection:
  /** A rejection without data, which is its own value: `Left(SessionFull)`. */
  final class Plain[N <: String] private[grimm] (val name: N, val description: Option[String])
      extends Rejection[N],
        Rejected[N]:
    override def rejection: Rejection[N] = this

    def description(text: String): Plain[N] = Plain(name, Some(text))

    override def toString: String = name

  /** A rejection carrying an `A`, written through its schema wherever it has to be serialized. */
  final class Of[N <: String, A] private[grimm] (val name: N, val schema: Json[A], val description: Option[String])
      extends Rejection[N]:
    def apply(data: A): Rejected.Of[N, A] = Rejected.Of(this, data)

    def description(text: String): Of[N, A] = Of(name, schema, Some(text))

    override def toString: String = name

  /** What `decide` returns for a single declared rejection or a tuple of them, as a union. */
  type Values[X] <: Rejected[String] = X match
    case Plain[n]      => Plain[n]
    case Of[n, a]      => Rejected.Of[n, a]
    case EmptyTuple    => Nothing
    case Plain[n] *: t => Plain[n] | Values[t]
    case Of[n, a] *: t => Rejected.Of[n, a] | Values[t]
