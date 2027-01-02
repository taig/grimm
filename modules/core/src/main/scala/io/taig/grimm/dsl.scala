package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent

import scala.annotation.unused

/** The vocabulary an application declares its event model with. Everything here returns a value, and the event model is
  * made of nothing else.
  */

def metadata[M](schema: Json[M]): Metadata[M] = Metadata(schema)

/** A valued tag type, whose values are printed through `schema`. Its name has no colon. */
inline def tagType[N <: String & Singleton, V](name: N, schema: Json.Primitive.Text[V]): TagType[N, V] =
  colonless[N]
  TagType(name, schema, description = None)

/** A data subject: a valued tag type whose values each have a key of their own, which [[personal]] values of theirs are
  * encrypted under. Its name has no colon.
  */
inline def subject[N <: String & Singleton, V](name: N, schema: Json.Primitive.Text[V]): Subject[N, V] =
  colonless[N]
  Subject(name, schema, description = None)

/** A personal value of `subject` written through `schema`, anywhere in an event's data: stored encrypted under the
  * subject's key, and read back [[Personal.Revealed]], or [[Personal.Shredded]] once the key is destroyed. The event
  * type carries `subject` as a tag, which [[EventModel#validate]] checks.
  */
def personal[N <: String, Id, A](subject: Subject[N, Id], schema: Json[A]): Json.Record.Of[Json.Node, Personal[Id, A]] =
  Personal.schema(subject, schema)

/** A bare tag type, whose one tag is carried by the events it concerns. Its name has no colon. */
inline def tagType[N <: String & Singleton](name: N): BareTagType[N] =
  colonless[N]
  BareTagType(name, description = None)

/** An event type at version 1, whose data round trips through `schema`. It is declared once, and everything that refers
  * to it refers to that one, which [[EventModel#validate]] checks.
  */
def event[N <: String & Singleton, A](name: N)(schema: Json[A]): EventType[N, A, Nothing] =
  EventType(name, version = 1, schema, upcasts = Nil, selectors = Nil, description = None, erased = Nil)

/** An event type at the current version `version`, a positive literal, whose data round trips through `schema`. Above
  * version 1, it is usable once every older version is declared with `upcastFrom`, newest first, down to 1. Like one at
  * version 1, it is declared once.
  */
@SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
def event[N <: String & Singleton, V <: Int & Singleton, A](name: N, version: V)(schema: Json[A])(using
    EventType.Positive[V]
): EventType.Upcasting[N, A, Nothing, V, A] =
  // `Upcasting` is an `EventType` exactly when `version` is 1, which is the case the condition picks
  val declared =
    if version == 1 then
      EventType(name, version, schema, upcasts = Nil, selectors = Nil, description = None, erased = Nil)
    else EventType.Evolving[N, A, Nothing, V, A](name, version, schema, upcasts = Nil, selectors = Nil, None)
  declared.asInstanceOf[EventType.Upcasting[N, A, Nothing, V, A]]

/** A projection kept by the valued tag type `by`: one state per value, starting at `initial`. */
def projection[N <: String & Singleton, S, K <: String, V, M](name: N, by: TagType[K, V])(initial: S)(using
    @unused metadata: Metadata[M]
): KeyedProjection[N, S, K, V, Nothing, M] = KeyedProjection(name, by, initial, Map.empty)

/** A projection kept by no tag type: one state for the whole event store, starting at `initial`. */
def projection[N <: String & Singleton, S, M](name: N, by: global.type)(initial: S)(using
    @unused metadata: Metadata[M]
): GlobalProjection[N, S, Nothing, M] = GlobalProjection(name, initial, Map.empty)

/** A read model without lookups, kept up to date by `projection`, its rows stored through `schema`, at the version
  * `version`, a positive literal, and by `delivery`. It is fetched by a value of the tag type the projection is kept
  * by, or without a key if the projection is global. One with lookups is an object that extends [[ReadModel]].
  */
def readModel[N <: String, S, K, M, D <: Delivery](
    projection: Projection[N, S, K, ?, M],
    schema: Json[S],
    version: Int,
    delivery: D
)(using EventType.Positive[version.type]): ReadModel[N, S, K, D, M] =
  new ReadModel(projection, schema, version, delivery) {}

/** Inline delivery: a read model kept up to date in the same commit as the append that writes its events. */
val Inline: Delivery.Inline.type = Delivery.Inline

/** Asynchronous delivery: a read model kept up to date after the append, by the runners, from its checkpoint. */
val Async: Delivery.Async.type = Delivery.Async

/** A decision model with its parameters, a named tuple of valued tag types, each taking one value, at most one or a set
  * of them: `(session = Session, voucher = Voucher.optional, donors = User.each)`.
  */
inline def decisionModel[N <: String & Singleton, Ns <: Tuple, Vs <: Tuple, M](
    name: N,
    parameters: NamedTuple.NamedTuple[Ns, Vs]
)(using
    declared: Tuple.Union[Vs] <:< Parameter.Declared,
    @unused metadata: Metadata[M]
): DecisionModel.Builder[N, NamedTuple.NamedTuple[Ns, Vs], M] =
  val declarations = Several.named(parameters).map((name, parameter) => name -> Parameter.declaration(parameter))
  DecisionModel.Builder(name, declarations)

/** A command that takes an `I`, declared in order: `command[CreateConference]("CreateConference").reads(…).emits(…)
  * .rejects(…).supplies(…).decide(…)`, of which all but `decide` may be left out. The type of its reply follows from
  * `decide`. A command that has scenarios ends with the [[Command.schemas]] of its input and its reply.
  */
def command[I]: Command.Unnamed[I] = Command.Unnamed()

/** An automation, a reaction to the events that trigger it, declared in order:
  * `automation("TranslateAbstract").triggeredBy(…).reads(…).thenReads(…).calls(…)(…).issues(…)(…).drops(…)
  * .givesUp(after = 1.day).metadata(…)`. It calls a port, issues a command, or both, and may read nothing, or in any
  * number of read steps. One that doesn't say when it gives up tries an event for good.
  */
def automation[N <: String & Singleton, M](name: N)(using metadata: Metadata[M]): Automation.Named[N, M] =
  Automation.Named(name, metadata)

/** A job, which works off the rows that are due of a read model, declared in order:
  *
  * {{{
  * job("TranslateAbstract")
  *   .takes(…)(…).reads(…).thenReads(…).calls(…)(…).issues(…)(…).drops(…)
  *   .givesUp(attempts = 3)(…)(…).metadata(…)
  * }}}
  *
  * What it takes, issues and gives up with can't be left out.
  */
def job[N <: String & Singleton, M](name: N)(using metadata: Metadata[M]): Job.Named[N, M] = Job.Named(name, metadata)

/** An external system that automations and jobs call, by the shape of its requests and its responses:
  * `port("Translator", request = translationRequest, response = translation)`.
  */
def port[N <: String & Singleton, Q, R](name: N, request: Json[Q], response: Json[R]): Port[N, Q, R] =
  Port(name, request, response)

/** A port whose response is `Unit`: it answers that it took the request, and nothing else. */
def port[N <: String & Singleton, Q](name: N, request: Json[Q]): Port[N, Q, Unit] =
  port(name, request, JsonComponent.RNil)

/** A constraint that lets at most one holder, a value of `holder`, hold each of its values, made of `value`: a valued
  * tag type, or a tuple of them for a value scoped by another, `(VoucherCode, Conference)`. Its claims and releases
  * follow, and its rejection last: `.claimedBy(…)(…).releasedBy(…)(…).rejects("SlugTaken")`. Every command that emits
  * one of its claims is guarded.
  */
def atMostOne[N <: String & Singleton, X, H, M](name: N, value: X, holder: TagType[?, H])(using
    values: Constraint.Values[X],
    @unused metadata: Metadata[M]
): Constraint.Builder[N, X, H, EmptyTuple, M, Constraint.Claims] =
  Constraint.Builder(name, Constraint.Bound.AtMostOne, value, values, holder, claims = Nil, releases = Nil)

/** [[atMostOne]]: a value that only one holder can hold at a time. */
def unique[N <: String & Singleton, X, H, M](name: N, value: X, holder: TagType[?, H])(using
    Constraint.Values[X],
    Metadata[M]
): Constraint.Builder[N, X, H, EmptyTuple, M, Constraint.Claims] = atMostOne(name, value, holder)

/** A constraint that keeps at least one holder, a value of `holder`, on each of its values that has had one, made of
  * `value` as for [[atMostOne]], or of a bare tag type for one global value: `atLeastOne("LastAdministrator", value =
  * Administrator, holder = User)`. It is declared the same way, and every command that emits one of its releases is
  * guarded.
  */
def atLeastOne[N <: String & Singleton, X, H, M](name: N, value: X, holder: TagType[?, H])(using
    values: Constraint.Values[X],
    @unused metadata: Metadata[M]
): Constraint.Builder[N, X, H, EmptyTuple, M, Constraint.Releases] =
  Constraint.Builder(name, Constraint.Bound.AtLeastOne, value, values, holder, claims = Nil, releases = Nil)

def rejection[N <: String & Singleton](name: N): Rejection.Plain[N] = Rejection.Plain(name, description = None)

def rejection[N <: String & Singleton, A](name: N, schema: Json[A]): Rejection.Of[N, A] =
  Rejection.Of(name, schema, description = None)

/** The time a command is executed. */
val now: Supply.Now = Supply.Now(new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant)

/** A new identifier, minted from a fresh UUID printed through `schema`. */
def fresh[A](schema: Json.Primitive.Text[A]): Supply.Fresh[A] = Supply.Fresh(schema)
