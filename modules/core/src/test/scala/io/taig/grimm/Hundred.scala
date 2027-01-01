package io.taig.grimm

import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.Rare
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.memberId
import io.taig.otter.component.JsonComponent.*

import scala.compiletime.constValueTuple
import scala.compiletime.ops.any.ToString
import scala.compiletime.ops.int.+
import scala.compiletime.ops.int.S

/** An event model of a hundred of everything that has a name of its own, `1` to `100`.
  *
  * Grimm's checks are expanded where a model is declared, so it is the compiler's limits there that they have to stay
  * within, such as `-Xmax-inlines`. Grimm's own build raises none of them, so that this model compiles only if that of
  * an application would.
  */
object Hundred:
  type Names = UpTo[100, EmptyTuple]

  /** The numbers from 1 to `N` as strings, followed by `After`. */
  type UpTo[N <: Int, After <: Tuple] <: Tuple = N match
    case 0    => After
    case S[n] => UpTo[n, ToString[N] *: After]

  /** The names of the jobs, `101` to `200`, as an automation and a job share none. */
  type JobNames = After[100, EmptyTuple]

  /** The numbers from 101 to 100 and `N` as strings, followed by `Rest`. */
  type After[N <: Int, Rest <: Tuple] <: Tuple = N match
    case 0    => Rest
    case S[n] => After[n, ToString[100 + N] *: Rest]

  /** What `declare` makes of each of the names, typed as if every one of them was written out. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def of[F[_ <: String]](declare: [N <: String & Singleton] => (name: N) => F[N]): Tuple.Map[Names, F] =
    declared(constValueTuple[Names], declare).asInstanceOf[Tuple.Map[Names, F]]

  /** What `declare` makes of each of the names of the jobs, as [[of]]. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def ofJobs[F[_ <: String]](declare: [N <: String & Singleton] => (name: N) => F[N]): Tuple.Map[JobNames, F] =
    declared(constValueTuple[JobNames], declare).asInstanceOf[Tuple.Map[JobNames, F]]

  private def declared[F[_ <: String]](
      names: Tuple,
      declare: [N <: String & Singleton] => (name: N) => F[N]
  ): Tuple =
    Tuple.fromArray(names.toList.map(_.toString).map(name => declare[name.type](name)).toArray[Any])

  val eventTypes = of[[N <: String] =>> EventType[N, MemberId, "Rare"]]([N <: String & Singleton] =>
    (name: N) => event(name)(memberId).tags(_ => Rare.always)
  )

  val other = event("Other")(memberId)

  val events = Events(eventTypes)

  val constraints = of[
    [N <: String] =>> Constraint[N, Subject["Member", MemberId], MemberId, EmptyTuple, "Taken", Author]
  ]([N <: String & Singleton] =>
    (name: N) => unique(name, value = Fixture.Member, holder = Fixture.Member).rejects("Taken")
  )

  val commands = of[
    [N <: String] =>> Command[N, MemberId, Unit, NamedTuple.Empty, "1", Nothing, NamedTuple.Empty, Author]
  ]([N <: String & Singleton] =>
    (name: N) => command[MemberId](name).emits(eventTypes.head).decide((_, _, _, _) => Right(Accept(Nil, ())))
  )

  val readModels = of[
    [N <: String] =>> ReadModel[N, Int, Unit, Delivery.Inline.type, Author]
  ]([N <: String & Singleton] => (name: N) => readModel(projection(name, by = global)(0), int, version = 1, Inline))

  val Bell = port("Bell", request = memberId)

  val automations = of[[N <: String] =>> Automation[
    N,
    "1",
    MemberId,
    NamedTuple.Empty,
    Port["Bell", MemberId, Unit] *: EmptyTuple,
    Nothing,
    Nothing,
    NamedTuple.Empty,
    Author
  ]]([N <: String & Singleton] =>
    (name: N) => automation(name).triggeredBy(eventTypes.head).calls(Bell)((event, _) => Some(event.data))
  )

  val jobs = ofJobs[[N <: String] =>> Job[
    N,
    Wishing.WishId,
    Wishing.Standing,
    EmptyTuple,
    "1",
    NamedTuple.Empty,
    "1",
    NamedTuple.Empty,
    Author
  ]]([N <: String & Singleton] =>
    (name: N) =>
      job(name)
        .takes(Wishing.OpenWishes.byUrgency)(true)
        .issues(commands.head)((row, _, _) => Some(row.state.member))
        .givesUp(attempts = 1)(commands.head)((row, _) => row.state.member)
        .metadata(_ => Noticing.automaton)
  )

  val Total = projection("Total", by = global)(0)

  val reads: NamedTuple.NamedTuple[
    Names,
    Tuple.Map[Names, [_] =>> GlobalProjection["Total", Int, Nothing, Author]]
  ] =
    of[[_] =>> GlobalProjection["Total", Int, Nothing, Author]]([N <: String & Singleton] => (_: N) => Total)

  val model = EventModel("Hundred")(events, constraints, commands, readModels, automations, jobs)
