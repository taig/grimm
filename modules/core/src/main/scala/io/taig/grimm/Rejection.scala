package io.taig.grimm

import io.taig.otter.Json

import scala.annotation.implicitNotFound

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
    override val rejection: Rejection[N] = this

    def description(text: String): Plain[N] = Plain(name, Some(text))

    override val toString: String = name

  /** A rejection carrying an `A`, written through its schema wherever it has to be serialized. */
  final class Of[N <: String, A] private[grimm] (val name: N, val schema: Json[A], val description: Option[String])
      extends Rejection[N]:
    def apply(data: A): Rejected.Of[N, A] = Rejected.Of(this, data)

    def description(text: String): Of[N, A] = Of(name, schema, Some(text))

    override val toString: String = name

  /** What `decide` returns for a single declared rejection or a group of them, a tuple of rejections and of further
    * groups, as a union. A group shared between commands gives the checks that lead to it their type:
    * `type Refusals = Rejection.Values[refusals.type]`.
    */
  type Values[X] <: Rejected[String] = X match
    case Plain[n]   => Plain[n]
    case Of[n, a]   => Rejected.Of[n, a]
    case EmptyTuple => Nothing
    case h *: t     => Values[h] | Values[t]

  /** Evidence that `X` is a single declared rejection or a group of them: a tuple of rejections and of further groups,
    * in groups as deep as wanted.
    */
  @implicitNotFound(
    "${X} is neither a rejection nor a group of rejections, a tuple of rejections and of further groups"
  )
  sealed trait Group[-X]:
    /** Every rejection of `group`, in order, as often as it is in there. */
    def toList(group: X): List[Rejection[?]]

  object Group:
    given one: Group[Rejection[?]]:
      override def toList(rejection: Rejection[?]): List[Rejection[?]] = List(rejection)

    given empty: Group[EmptyTuple]:
      override def toList(group: EmptyTuple): List[Rejection[?]] = Nil

    given several: [H, T <: Tuple] => (head: Group[H], tail: Group[T]) => Group[H *: T]:
      override def toList(group: H *: T): List[Rejection[?]] = head.toList(group.head) ++ tail.toList(group.tail)
