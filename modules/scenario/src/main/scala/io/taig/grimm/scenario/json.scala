package io.taig.grimm.scenario

import io.circe.Json
import io.taig.data.Data
import io.taig.data.circe.*
import io.taig.otter
import io.taig.otter.Convert
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent

/** The otter vocabulary the scenario schemas are written in. */
private object json extends JsonComponent, JavaTimeComponent[otter.Json.Primitive.Text.Schema]:
  /** A payload as a scenario holds it: any JSON document, the same circe `Json` a backend moves. */
  val payload: otter.Json.Dynamic[Json] = dynamic.any.to[Json]

  private given Convert[Data, Json]:
    override def to(data: Data): Json = data.toJson
    override def from(json: Json): Data = json.toData
