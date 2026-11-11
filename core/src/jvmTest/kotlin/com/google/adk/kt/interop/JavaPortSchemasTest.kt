/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

@file:OptIn(ExperimentalWorkflowApi::class)

package com.google.adk.kt.interop

import com.fasterxml.jackson.core.type.TypeReference
import com.google.adk.kt.annotations.ExperimentalWorkflowApi
import com.google.adk.kt.interop.JavaPortTypes.Box
import com.google.adk.kt.interop.JavaPortTypes.Catchall
import com.google.adk.kt.interop.JavaPortTypes.Chain
import com.google.adk.kt.interop.JavaPortTypes.Contact
import com.google.adk.kt.interop.JavaPortTypes.Coords
import com.google.adk.kt.interop.JavaPortTypes.Counted
import com.google.adk.kt.interop.JavaPortTypes.Defaults
import com.google.adk.kt.interop.JavaPortTypes.Entry
import com.google.adk.kt.interop.JavaPortTypes.Hidden
import com.google.adk.kt.interop.JavaPortTypes.Hinted
import com.google.adk.kt.interop.JavaPortTypes.Holder
import com.google.adk.kt.interop.JavaPortTypes.Invoice
import com.google.adk.kt.interop.JavaPortTypes.Irregular
import com.google.adk.kt.interop.JavaPortTypes.Keywords
import com.google.adk.kt.interop.JavaPortTypes.Label
import com.google.adk.kt.interop.JavaPortTypes.Labels
import com.google.adk.kt.interop.JavaPortTypes.Lenient
import com.google.adk.kt.interop.JavaPortTypes.Level
import com.google.adk.kt.interop.JavaPortTypes.Login
import com.google.adk.kt.interop.JavaPortTypes.Memo
import com.google.adk.kt.interop.JavaPortTypes.Money
import com.google.adk.kt.interop.JavaPortTypes.Note
import com.google.adk.kt.interop.JavaPortTypes.Order
import com.google.adk.kt.interop.JavaPortTypes.Packed
import com.google.adk.kt.interop.JavaPortTypes.Parsed
import com.google.adk.kt.interop.JavaPortTypes.Pet
import com.google.adk.kt.interop.JavaPortTypes.Plain
import com.google.adk.kt.interop.JavaPortTypes.Point
import com.google.adk.kt.interop.JavaPortTypes.Profile
import com.google.adk.kt.interop.JavaPortTypes.Ref
import com.google.adk.kt.interop.JavaPortTypes.Scalars
import com.google.adk.kt.interop.JavaPortTypes.Serial
import com.google.adk.kt.interop.JavaPortTypes.Shipment
import com.google.adk.kt.interop.JavaPortTypes.Sparse
import com.google.adk.kt.interop.JavaPortTypes.Strict
import com.google.adk.kt.interop.JavaPortTypes.Tagged
import com.google.adk.kt.interop.JavaPortTypes.Tags
import com.google.adk.kt.interop.JavaPortTypes.Task
import com.google.adk.kt.interop.JavaPortTypes.Tree
import com.google.adk.kt.interop.JavaPortTypes.Words
import com.google.adk.kt.types.Schema
import com.google.adk.kt.types.Type
import com.google.adk.kt.workflow.node
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlinx.serialization.Serializable

/** Checks the schemas [inferJavaPortSchema] infers from Java port types. */
class JavaPortSchemasTest {

  @Serializable
  data class Ticket(val id: String, val priority: Int, val score: Double, val tags: List<String>)

  @Test
  fun javaRecordAndSerializableTwin_inferTheSameSchemas() {
    // Arrange
    val java = JavaPortTypes.Ticket::class.java
    val kotlinNode = node<Ticket, Ticket>("kotlin") { _, ticket -> ticket }

    // Act
    val output = inferred(java, forOutput = true)
    val input = inferred(java, forOutput = false)

    // Assert
    assertEquals(kotlinNode.outputSchema, output)
    assertEquals(kotlinNode.inputSchema, input)
  }

  @Test
  fun nullableField_isOptionalOnInputAndAnObjectFieldTakesAnyValue() {
    // Act
    val input = inferred(Order::class.java, forOutput = false)
    val output = inferred(Order::class.java, forOutput = true)

    // Assert
    val properties = mapOf("id" to STRING, "note" to NULLABLE_STRING, "extra" to Schema())
    assertEquals(closed(properties, required = listOf("id", "extra")), input)
    assertEquals(closed(properties, required = listOf("id", "note", "extra")), output)
  }

  @Test
  fun profile_inputRequiresNonNullablePropertiesAndOutputRequiresAlwaysWrittenOnes() {
    // Arrange
    val profile = Profile("Ada", /* nickname= */ null, AtomicReference(), /* visits= */ 0)

    // Act
    val input = inferred(Profile::class.java, forOutput = false)
    val output = inferred(Profile::class.java, forOutput = true)
    val written = MAPPER.convertValue(profile, Map::class.java).keys

    // Assert
    // The alias is one more optional input key; NON_NULL omits a null nickname from the output.
    assertEquals(
      closed(
        mapOf(
          "name" to STRING,
          "nickname" to NULLABLE_STRING,
          "nick" to NULLABLE_STRING,
          "email" to NULLABLE_STRING,
          "visits" to INTEGER,
        ),
        required = listOf("name", "visits"),
      ),
      input,
    )
    assertEquals(
      closed(
        mapOf(
          "name" to STRING,
          "nickname" to STRING,
          "email" to NULLABLE_STRING,
          "visits" to INTEGER,
        ),
        required = listOf("name", "email", "visits"),
      ),
      output,
    )
    assertEquals(setOf("name", "email", "visits"), written)
  }

  @Test
  fun jacksonFeatures_shapeTheInferredSchemas() {
    // Arrange
    val task = closed(mapOf("priority" to PRIORITY), listOf("priority"))
    val scalars =
      mapOf(
        "bytes" to STRING,
        "chars" to STRING,
        "letter" to STRING,
        "flag" to Schema(type = Type.BOOLEAN),
        "counts" to Schema(type = Type.OBJECT),
      )
    val point = closed(mapOf("x" to INTEGER), listOf("x"))
    val tags = Schema(type = Type.ARRAY, items = STRING)
    val strict = closed(mapOf("id" to NULLABLE_STRING), listOf("id"))
    val hinted = mapOf("text" to STRING, "hint" to NULLABLE_STRING)
    val invoice = mapOf("id" to STRING, "quantity" to INTEGER)
    val lenient = mapOf("count" to INTEGER, "unit" to closed(mapOf("id" to STRING), listOf("id")))
    val expected =
      mapOf(
        // Jackson writes a byte[], char[] and char as text, and a map as an object.
        Task::class.java to listOf(task, task),
        Scalars::class.java to listOf(closed(scalars), closed(scalars, scalars.keys.toList())),
        // Jackson 2.18 leaves a factory's parameters out of the deserializer's properties. An
        // abstract type writes as its value's own class, so no output schema.
        Point::class.java to listOf(point, null),
        // No fixed keys: unwrapped, array shape, any-getter, any-setter, object id or type id.
        Contact::class.java to listOf(null, null),
        Coords::class.java to listOf(null, null),
        Tagged::class.java to listOf(null, null),
        Catchall::class.java to listOf(null, null),
        Ref::class.java to listOf(null, null),
        Pet::class.java to listOf(null, null),
        Shipment::class.java to listOf(null, null),
        // A type that contains itself, or an enum written as numbers, has no schema either.
        Tree::class.java to listOf(null, null),
        Level::class.java to listOf(null, null),
        // Jackson reads every input through a delegating creator. Another scalar creator, a
        // delegating one of a String included, adds a form, so no input schema.
        Tags::class.java to
          listOf(Schema(type = Type.OBJECT), closed(mapOf("values" to tags), listOf("values"))),
        Label::class.java to listOf(null, closed(mapOf("text" to STRING), listOf("text"))),
        Money::class.java to
          listOf(null, closed(mapOf("amount" to Schema(type = Type.NUMBER)), listOf("amount"))),
        // A @Nullable on any accessor counts, a declaration annotation too.
        Note::class.java to
          listOf(
            closed(mapOf("text" to NULLABLE_STRING)),
            closed(mapOf("text" to NULLABLE_STRING), listOf("text")),
          ),
        Memo::class.java to
          listOf(
            closed(mapOf("note" to NULLABLE_STRING)),
            closed(mapOf("note" to NULLABLE_STRING), listOf("note")),
          ),
        Hinted::class.java to
          listOf(closed(hinted, listOf("text")), closed(hinted, listOf("text", "hint"))),
        // A creator property marked required is required, even when nullable.
        Strict::class.java to listOf(strict, strict),
        // An input never requires a field that no creator reads.
        Plain::class.java to
          listOf(closed(mapOf("name" to STRING)), closed(mapOf("name" to STRING), listOf("name"))),
        // An aliased key is never required; NON_EMPTY may omit an empty list.
        Labels::class.java to
          listOf(
            closed(mapOf("name" to STRING, "title" to STRING, "tags" to tags)),
            closed(mapOf("name" to STRING, "tags" to tags), required = listOf("name")),
          ),
        // An input has only the keys the type reads, not the marked total it only writes.
        Invoice::class.java to
          listOf(
            closed(invoice, listOf("id", "quantity")),
            closed(invoice + ("total" to INTEGER), listOf("id", "quantity", "total")),
          ),
        // NON_EMPTY never omits a number or a record, but an input requires no key with a rule.
        Lenient::class.java to listOf(closed(lenient), closed(lenient, listOf("count", "unit"))),
        // allowSetters hides b from writing, but an input still requires it: absent, it reads null.
        Hidden::class.java to
          listOf(
            closed(mapOf("a" to STRING, "b" to STRING), listOf("a", "b")),
            closed(mapOf("a" to STRING), listOf("a")),
          ),
      )

    // Act
    val inferred =
      expected.keys.associateWith {
        listOf(inferred(it, forOutput = false), inferred(it, forOutput = true))
      }

    // Assert
    assertEquals(expected, inferred)
  }

  @Test
  fun delegatingCreator_givesItsDelegatesInputSchemaUnlessAnotherFormIsRead() {
    // Arrange
    val expected =
      mapOf(
        Entry::class.java to Schema(type = Type.OBJECT),
        // A BigInteger delegate is a scalar creator too, of the delegate's own form.
        Serial::class.java to Schema(type = Type.INTEGER),
        Chain::class.java to null,
        Holder::class.java to closed(mapOf("tags" to Schema(type = Type.OBJECT)), listOf("tags")),
        // A string or list creator reads a second form, and an own deserializer reads any.
        Keywords::class.java to null,
        Words::class.java to null,
        Parsed::class.java to null,
      )

    // Act
    val inferred = expected.keys.associateWith { inferred(it, forOutput = false) }

    // Assert
    assertEquals(expected, inferred)
  }

  @Test
  fun inclusionsThatMayOmitAKey_makeItOptional() {
    // Act
    val sparseInput = inferred(Sparse::class.java, forOutput = false)
    val sparseOutput = inferred(Sparse::class.java, forOutput = true)
    val countedInput = inferred(Counted::class.java, forOutput = false)
    val countedOutput = inferred(Counted::class.java, forOutput = true)
    val defaultsOutput = inferred(Defaults::class.java, forOutput = true)
    val packedOutput = inferred(Packed::class.java, forOutput = true)

    // Assert: an omitted key is never null, but NON_NULL still writes an empty reference as null.
    assertEquals(
      closed(
        mapOf(
          "text" to STRING,
          "count" to INTEGER,
          "model" to NULLABLE_STRING,
          "label" to NULLABLE_STRING,
          "code" to INTEGER,
          "plain" to STRING,
        ),
        required = listOf("code", "plain"),
      ),
      sparseInput,
    )
    assertEquals(
      closed(
        mapOf(
          "text" to STRING,
          "count" to INTEGER,
          "model" to STRING,
          "label" to NULLABLE_STRING,
          "code" to Schema(),
          "plain" to STRING,
        ),
        required = listOf("code", "plain"),
      ),
      sparseOutput,
    )
    assertEquals(
      closed(
        mapOf(
          "count" to INTEGER,
          "label" to STRING,
          "note" to NULLABLE_STRING,
          "tag" to NULLABLE_STRING,
        )
      ),
      countedInput,
    )
    assertEquals(
      closed(
        mapOf("count" to INTEGER, "label" to STRING, "note" to STRING, "tag" to NULLABLE_STRING),
        required = listOf("count", "label"),
      ),
      countedOutput,
    )
    // A class-level NON_DEFAULT may omit any value of a POJO, but a record always writes its
    // record.
    assertEquals(
      closed(mapOf("priority" to PRIORITY, "note" to STRING, "extra" to NULLABLE_STRING)),
      defaultsOutput,
    )
    val unit = closed(mapOf("id" to STRING), listOf("id"))
    assertEquals(closed(mapOf("count" to INTEGER, "unit" to unit), listOf("unit")), packedOutput)
  }

  @Test
  fun writeOnlyAndReadOnlyProperties_areOnlyOnTheirSide() {
    // Act
    val input = inferred(Login::class.java, forOutput = false)
    val output = inferred(Login::class.java, forOutput = true)

    // Assert
    assertEquals(
      closed(mapOf("user" to STRING, "password" to STRING), listOf("user", "password")),
      input,
    )
    assertEquals(closed(mapOf("user" to STRING, "role" to STRING), listOf("user", "role")), output)
  }

  @Test
  fun propertiesOfNoFixedJsonType_takeAnyValue() {
    // Act
    val input = inferred(Irregular::class.java, forOutput = false)
    val output = inferred(Irregular::class.java, forOutput = true)

    // Assert: each codec shapes only its side; a list of typed elements is still a list.
    val keys =
      listOf(
        "id",
        "parsed",
        "codes",
        "notes",
        "read",
        "count",
        "typed",
        "typedTickets",
        "byId",
        "pets",
        "raw",
      )
    val list = Schema(type = Type.ARRAY)
    assertEquals(
      closed(
        mapOf(
          "id" to INTEGER,
          "parsed" to Schema(),
          "codes" to list.copy(items = INTEGER),
          "notes" to Schema(),
          "read" to Schema(),
          "count" to Schema(),
          "typed" to Schema(),
          "typedTickets" to list,
          "byId" to Schema(),
          "pets" to list,
          "raw" to Schema(),
        ),
        // Jackson wraps an object id reference in a property of its own, not a creator property.
        keys - "byId",
      ),
      input,
    )
    assertEquals(
      closed(
        mapOf(
          "id" to Schema(),
          "parsed" to STRING,
          "codes" to Schema(),
          "notes" to list.copy(items = STRING),
          "read" to INTEGER,
          "count" to Schema(),
          "typed" to Schema(),
          "typedTickets" to list,
          "byId" to Schema(),
          "pets" to list,
          "raw" to Schema(),
        ),
        keys,
      ),
      output,
    )
  }

  @Test
  fun creatorAnySetter_infersNoSchemaOnInputOrOutput() {
    // Act
    val input = inferred(JavaPortTypes.CreatorAnySetter::class.java, forOutput = false)
    val output = inferred(JavaPortTypes.CreatorAnySetter::class.java, forOutput = true)

    // Assert: @JsonAnySetter on a creator parameter accepts unknown keys, like an any-setter
    // method.
    assertNull(input)
    assertNull(output)
  }

  @Test
  fun staticFactoryWithPublicFields_requiresCreatorParametersOnInput() {
    // Act
    val input = inferred(JavaPortTypes.FactoryWithField::class.java, forOutput = false)

    // Assert: Jackson 2.18 also puts FieldProperty in properties(), but CreatorProperty must win.
    assertEquals(closed(mapOf("id" to STRING, "count" to INTEGER), listOf("id", "count")), input)
  }

  @Test
  fun enumWithCreatorOrCustomDeserializer_infersOutputOnlyAndNoInputSchema() {
    // Act
    val creatorIn = inferred(JavaPortTypes.IntCreatorEnum::class.java, forOutput = false)
    val creatorOut = inferred(JavaPortTypes.IntCreatorEnum::class.java, forOutput = true)
    val customIn = inferred(JavaPortTypes.CustomDeserEnum::class.java, forOutput = false)
    val customOut = inferred(JavaPortTypes.CustomDeserEnum::class.java, forOutput = true)

    // Assert: writing still emits text names, while reading uses the custom creator/deserializer.
    assertNull(creatorIn)
    assertEquals(Schema(type = Type.STRING, enum = listOf("ONE", "TWO")), creatorOut)
    assertNull(customIn)
    assertEquals(Schema(type = Type.STRING, enum = listOf("ALPHA", "BETA")), customOut)
  }

  @Test
  fun writeOnlyNullableField_customClassSerializer_andTypedReference_shapeInputSchemas() {
    // Act
    val writeOnlyNullable = inferred(JavaPortTypes.WriteOnlyNullable::class.java, forOutput = false)
    val customSerializerIn =
      inferred(JavaPortTypes.CustomSerializedCreator::class.java, forOutput = false)
    val customSerializerOut =
      inferred(JavaPortTypes.CustomSerializedCreator::class.java, forOutput = true)
    val typedRefIn = inferred(JavaPortTypes.TypedReference::class.java, forOutput = false)
    val typedRefOut = inferred(JavaPortTypes.TypedReference::class.java, forOutput = true)

    // Assert: readView catches @Nullable on WRITE_ONLY fields; non-bean serializers leave creator
    // keys optional; @JsonTypeInfo on an AtomicReference leaves its schema unconstrained.
    assertEquals(
      closed(mapOf("id" to STRING, "secret" to NULLABLE_STRING), listOf("id")),
      writeOnlyNullable,
    )
    assertEquals(closed(mapOf("id" to STRING)), customSerializerIn)
    assertNull(customSerializerOut)
    assertEquals(closed(mapOf("ticket" to Schema())), typedRefIn)
    assertEquals(closed(mapOf("ticket" to Schema()), listOf("ticket")), typedRefOut)
  }

  @Test
  fun repeatedOrNestedGenericType_isNotACycle() {
    // Arrange
    val type = MAPPER.typeFactory.constructType(object : TypeReference<Box<Box<Int>>>() {})

    // Act
    val box = inferJavaPortSchema(type, forOutput = false)

    // Assert
    val sides = listOf("left", "right")
    val intBox = closed(mapOf("left" to INTEGER, "right" to INTEGER), sides)
    assertEquals(closed(mapOf("left" to intBox, "right" to intBox), sides), box)
  }

  private fun inferred(type: Class<*>, forOutput: Boolean) =
    inferJavaPortSchema(MAPPER.typeFactory.constructType(type), forOutput)

  private fun closed(properties: Map<String, Schema>, required: List<String>? = null) =
    Schema(
      type = Type.OBJECT,
      properties = properties,
      required = required,
      additionalProperties = false,
    )

  companion object {
    private val STRING = Schema(type = Type.STRING)
    private val NULLABLE_STRING = STRING.copy(nullable = true)
    private val INTEGER = Schema(type = Type.INTEGER)
    private val PRIORITY = Schema(type = Type.STRING, enum = listOf("LOW", "urgent"))
  }
}
