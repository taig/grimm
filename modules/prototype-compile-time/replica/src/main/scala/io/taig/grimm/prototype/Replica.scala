package io.taig.grimm.prototype

// PROTOTYPE, throwaway: nothing here runs, it only has to type check like the real thing

import io.taig.grimm.Delivery
import io.taig.grimm.EventModel
import io.taig.grimm.KeyedProjection
import io.taig.grimm.Lookup
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Path
import io.taig.grimm.ReadModel
import io.taig.grimm.Several
import io.taig.grimm.store.Store
import io.taig.otter.Json

import scala.compiletime.constValue
import scala.compiletime.error
import scala.quoted.*

/** The lookups of `Store`, with the same overloads, but proved by `P` instead of `Store.Looks` */
trait ReplicaStore[F[_], X, P[_, _, _, _]]:
  def lookup[N <: String, K, S, A, Q[_]](lookup: Lookup[N, K, S, A, Q])(using
      P[X, N, S, K],
      Store.Whole[Q]
  )(arguments: A): F[Q[Lookup.Row[K, S]]]

  def lookup[N <: String, K, S, A](lookup: Lookup[N, K, S, A, Paged])(using
      P[X, N, S, K]
  )(arguments: A, page: Page): F[Paged[Lookup.Row[K, S]]]

  def lookup[N <: String, K, S, A, E, C](lookup: Lookup[N, K, S, A, Lookup.Counted[E, C]])(using
      P[X, N, S, K]
  )(arguments: A): F[Map[E, C]]

/** Today's proof, as `Store.Looks` has it */
sealed trait MatchLooks[X, N, S, K]

object MatchLooks:
  given [X, N, S, K] => (Has[EventModel.ReadModels[X], N, S, K] =:= true) => MatchLooks[X, N, S, K] =
    new MatchLooks[X, N, S, K] {}

  type Has[R <: Tuple, N, S, K] <: Boolean = R match
    case ReadModel[N, S, K, ?, ?, ?] *: ? => true
    case ? *: t                           => Has[t, N, S, K]
    case EmptyTuple                       => false

/** The same proof by a macro, which compares the name, state and key of each read model and nothing else */
sealed trait MacroLooks[X, N, S, K]

object MacroLooks:
  val instance: MacroLooks[Any, Any, Any, Any] = new MacroLooks[Any, Any, Any, Any] {}

  inline given [X, N, S, K] => MacroLooks[X, N, S, K] = ${ looks[X, N, S, K] }

  def looks[X: Type, N: Type, S: Type, K: Type](using Quotes): Expr[MacroLooks[X, N, S, K]] =
    import quotes.reflect.*

    val cons = Symbol.requiredClass("scala.*:")

    def elements(tuple: TypeRepr): List[TypeRepr] = tuple.dealias match
      case AppliedType(constructor, List(head, tail)) if constructor.typeSymbol == cons => head :: elements(tail)
      case AppliedType(constructor, arguments) if constructor.typeSymbol.fullName.startsWith("scala.Tuple") =>
        arguments
      case _ => Nil

    val readModels = TypeRepr.of[X].widen.dealias match
      case AppliedType(_, List(_, _, _, _, readModels, _, _)) => elements(readModels)
      case other                                              => report.errorAndAbort(s"${other.show} isn't an event model")

    val found = readModels.exists(_.dealias match
      case AppliedType(_, name :: state :: key :: _) =>
        name =:= TypeRepr.of[N] && state =:= TypeRepr.of[S] && key =:= TypeRepr.of[K]
      case _ => false)

    if found then '{ MacroLooks.instance.asInstanceOf[MacroLooks[X, N, S, K]] }
    else report.errorAndAbort(s"The event model has no read model named ${Type.show[N]}")

/** A read model declared as an object, whose lookups are its vals: its type never holds them */
abstract class NominalReadModel[N <: String, S, K <: String, V, E <: String, M](
    val projection: KeyedProjection[N, S, K, V, E, M],
    val schema: Json[S],
    val version: Int,
    val delivery: Delivery
):
  protected inline def lookup[LN <: String & Singleton](name: LN): NominalReadModel.Declaring[N, S, V, LN] =
    NominalReadModel.Declaring(name)

object NominalReadModel:
  /** As `ReadModel.Declaring`, with the same checks */
  final class Declaring[N <: String, S, V, LN <: String](val name: LN):
    inline def apply[P](parts: Path[S, S] => P)(using
        several: Several[P, Lookup.Part[S]]
    ): Filtered[N, S, V, Lookup.Arguments[P]] =
      inline if constValue[Lookup.Nearness[Several.Tupled[P]]] && constValue[Lookup.Orderings[Several.Tupled[P]]] > 1
      then error("The lookup " + constValue[LN] + " has a Near, which takes no other ordering")
      else
        val _ = (parts, several)
        Filtered()

  final class Filtered[N <: String, S, V, A]:
    def single: Lookup[N, V, S, A, Option] = ???
    def list: Lookup[N, V, S, A, List] = ???
    def paged: Lookup[N, V, S, A, Paged] = ???

/** The event model of nominal read models, reduced to its read models */
final class NominalModel[R <: Tuple](val readModels: R)

object NominalModel:
  type ReadModels[X] <: Tuple = X match
    case NominalModel[r] => r

/** Today's proof, as a match type, over nominal read models */
sealed trait NominalLooks[X, N, S, K]

object NominalLooks:
  given [X, N, S, K] => (Has[NominalModel.ReadModels[X], N, S, K] =:= true) => NominalLooks[X, N, S, K] =
    new NominalLooks[X, N, S, K] {}

  type Has[R <: Tuple, N, S, K] <: Boolean = R match
    case NominalReadModel[N, S, ?, K, ?, ?] *: ? => true
    case ? *: t                                  => Has[t, N, S, K]
    case EmptyTuple                              => false
