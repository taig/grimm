package io.taig.grimm.store

import io.circe.Json
import io.circe.Printer
import io.circe.syntax.*
import io.taig.grimm.EventModel
import io.taig.grimm.Lookup
import io.taig.grimm.ReadModel
import io.taig.otter.JsonCirce
import io.taig.otter.JsonSchemaProfile
import io.taig.otter.codec.JsonSchemaRenderer

import java.nio.charset.StandardCharsets

/** A hash of a part of the event model: for an application version, what the nodes that share a store have to agree on
  * ([[Fingerprint.application]]), and otherwise the part a checkpoint depends on: for the erasure runner, the erasure
  * event types with the tag types each erases ([[Fingerprint.erasure]]), and for a read model, the part its rows depend
  * on: its name, the tag types it is kept by, the event types it handles, its state schema, its initial state, and its
  * lookups with the columns they derive, and the paths within a value that a column reads parts of. A current version
  * whose fingerprint changed holds rows the declaration no longer describes, so a store refuses to start on it.
  *
  * The handlers are code and can't be hashed, so changing what one computes still needs a version bump by hand. The
  * versions of the event types it handles are left out on purpose: upcasting keeps the current version's shape what a
  * handler receives, and a schema change is the normal deploy (#6), which shouldn't rebuild every read model it
  * touches. The delivery is left out too, because a takeover catches up every version that appends fold into from then
  * on, whatever its delivery was before.
  */
opaque type Fingerprint = String

object Fingerprint:
  /** The fingerprint of `readModel`'s declaration. */
  private[grimm] def apply[S](readModel: ReadModel[?, S, ?, ?, ?, ?]): Fingerprint =
    val projection = readModel.projection
    val description = Json.obj(
      "name" := (readModel.name: String),
      "keptBy" := projection.keptBy.map(_.name),
      "handles" := projection.handles.toList.sorted,
      "state" := render(readModel.schema),
      "initial" := JsonCirce.encoder(readModel.schema)(projection.initial),
      "lookups" := readModel.lookups.map: lookup =>
        // The orderings after the first only where there are any, so every other fingerprint stays as it was
        val further = lookup.orderings.drop(1)
        Json.fromFields(
          List(
            "name" := lookup.name,
            "answer" := answer(lookup.answer),
            "filters" := lookup.filters.map(part),
            "ordering" := lookup.orderings.headOption.map(part)
          ) ++ Option.when(further.nonEmpty)("thenBy" := further.map(part)) ++ counting(lookup)
        )
      ,
      "columns" := Columns(readModel).map: derived =>
        // The paths within the value only for a column that reads them, so every other fingerprint stays as it was
        val inner = Option.when(derived.column.inner.nonEmpty)("inner" := derived.column.inner)
        Json.fromFields(List("path" := derived.path, "schema" := render(derived.column.schema)) ++ inner)
    )
    hash(description.printWith(Printer.noSpacesSortKeys))

  /** The fingerprint of what `erasing` erases, each erasure event type by its name with the tag types of the data
    * subjects it erases, whatever their order, which identifies the erasure runner that erases it (ADR 0031).
    */
  private[grimm] def erasure(erasing: Map[String, Set[String]]): Fingerprint =
    val description = Json.fromFields(erasing.map((eventType, subjects) => eventType := subjects.toList.sorted))
    hash(description.printWith(Printer.noSpacesSortKeys))

  /** The fingerprint of the application version that `model` declares over a backend whose tables are at `format`: what
    * two nodes have to agree on to write to one store (ADR 0056), whatever order it is declared in. It is every event
    * type with its version, schema and tagging, the schema of the metadata, every read model version with its own
    * fingerprint and its delivery, the names of the automations, what is erased, and `format`.
    *
    * Anything else may differ, such as the commands, the constraints and what the automations do: a node that decides
    * otherwise still appends events that every other node folds alike.
    */
  private[store] def application(model: EventModel[?, ?, ?, ?, ?, ?, ?], format: Int): Fingerprint =
    val eventTypes = model.events.types.map: eventType =>
      (eventType.name: String) := Json.obj(
        "version" := eventType.version,
        "schema" := render(eventType.schema),
        "tagging" := Tagging(eventType)
      )
    val readModels = model.readModels.map: readModel =>
      (readModel.name: String) := Json.obj(
        "version" := readModel.id.version,
        "fingerprint" := Fingerprint(readModel).value,
        "delivery" := readModel.delivery.toString
      )
    val description = Json.obj(
      "eventTypes" := Json.fromFields(eventTypes),
      "metadata" := render(model.events.metadata.schema),
      "readModels" := Json.fromFields(readModels),
      "automations" := model.automations.map(_.name: String).sorted,
      "erasing" := erasure(model.erasing).value,
      "format" := format
    )
    hash(description.printWith(Printer.noSpacesSortKeys))

  /** A lookup's part as the fingerprint describes it: its kind and its path. */
  private def part(part: Lookup.Part[?]): Json =
    Json.obj("kind" := part.kind.toString, "path" := part.path)

  /** How a lookup answers, as the fingerprint describes it. */
  private def answer(answer: Lookup.Answer[?, ?]): String = answer match
    case Lookup.Answer.Single    => "Single"
    case Lookup.Answer.Every     => "Every"
    case Lookup.Answer.Pages     => "Pages"
    case Lookup.Answer.Counts(_) => "Counts"

  /** The paths of what `lookup` counts its rows by, and of what it finds the highest value of, if it counts any, so
    * every other fingerprint stays as it was.
    */
  private def counting(lookup: Lookup[?, ?, ?, ?, ?]): Option[(String, Json)] =
    lookup.counting.map: counting =>
      "counting" := Json.obj("per" := counting.per.path, "highest" := counting.highestAt.map(_.path))

  /** `schema` as otter renders it to JSON Schema, which tells two schemas apart. */
  private[store] def render[A](schema: io.taig.otter.Json[A]): Json =
    JsonSchemaRenderer.writer(JsonSchemaProfile.Draft202012).render(schema).value

  /** A fingerprint as a backend stored it. */
  private[grimm] def stored(text: String): Fingerprint = text

  extension (fingerprint: Fingerprint)
    /** The fingerprint as 16 hexadecimal digits, as a backend stores it. */
    def value: String = fingerprint

    /** What this application version holds a store as whose tables it migrated, until it has built its read models and
      * takes the store over (ADR 0059). A node that finds it can tell that its own version is about to hold the store,
      * and that it doesn't yet, and to every other version, it is another one.
      */
    private[store] def unbuilt: Fingerprint = hash(s"$fingerprint unbuilt")

  /** 64-bit FNV-1a of `text`'s UTF-8 bytes, as 16 hexadecimal digits. Collisions only need to be unlikely between two
    * declarations of one read model, and this is pure, so it runs alike on the JVM and on JS.
    */
  private def hash(text: String): String =
    val hash = text
      .getBytes(StandardCharsets.UTF_8)
      .foldLeft(0xcbf29ce484222325L)((hash, byte) => (hash ^ (byte & 0xff)) * 0x100000001b3L)
    java.lang.Long.toHexString(hash).reverse.padTo(16, '0').reverse
