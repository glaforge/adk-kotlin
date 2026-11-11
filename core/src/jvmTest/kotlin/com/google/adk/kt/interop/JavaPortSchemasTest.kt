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

@file:OptIn(AdkJavaInteropApi::class, ExperimentalWorkflowApi::class)

package com.google.adk.kt.interop

import com.fasterxml.jackson.core.type.TypeReference
import com.google.adk.kt.annotations.AdkJavaInteropApi
import com.google.adk.kt.annotations.ExperimentalWorkflowApi
import com.google.adk.kt.apps.App
import com.google.adk.kt.events.Event
import com.google.adk.kt.interop.JavaPortTypes.Box
import com.google.adk.kt.interop.JavaPortTypes.Catchall
import com.google.adk.kt.interop.JavaPortTypes.Chain
import com.google.adk.kt.interop.JavaPortTypes.Contact
import com.google.adk.kt.interop.JavaPortTypes.Coords
import com.google.adk.kt.interop.JavaPortTypes.Counted
import com.google.adk.kt.interop.JavaPortTypes.Customer
import com.google.adk.kt.interop.JavaPortTypes.Defaults
import com.google.adk.kt.interop.JavaPortTypes.Entry
import com.google.adk.kt.interop.JavaPortTypes.Hidden
import com.google.adk.kt.interop.JavaPortTypes.Hinted
import com.google.adk.kt.interop.JavaPortTypes.Holder
import com.google.adk.kt.interop.JavaPortTypes.Invoice
import com.google.adk.kt.interop.JavaPortTypes.InvoiceLine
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
import com.google.adk.kt.interop.JavaPortTypes.NullableDraft
import com.google.adk.kt.interop.JavaPortTypes.Order
import com.google.adk.kt.interop.JavaPortTypes.Packed
import com.google.adk.kt.interop.JavaPortTypes.Parsed
import com.google.adk.kt.interop.JavaPortTypes.Pet
import com.google.adk.kt.interop.JavaPortTypes.Plain
import com.google.adk.kt.interop.JavaPortTypes.Point
import com.google.adk.kt.interop.JavaPortTypes.Priced
import com.google.adk.kt.interop.JavaPortTypes.Profile
import com.google.adk.kt.interop.JavaPortTypes.Quote
import com.google.adk.kt.interop.JavaPortTypes.Ref
import com.google.adk.kt.interop.JavaPortTypes.Scalars
import com.google.adk.kt.interop.JavaPortTypes.Serial
import com.google.adk.kt.interop.JavaPortTypes.Shipment
import com.google.adk.kt.interop.JavaPortTypes.Signup
import com.google.adk.kt.interop.JavaPortTypes.Slip
import com.google.adk.kt.interop.JavaPortTypes.Sparse
import com.google.adk.kt.interop.JavaPortTypes.Strict
import com.google.adk.kt.interop.JavaPortTypes.Tagged
import com.google.adk.kt.interop.JavaPortTypes.Tags
import com.google.adk.kt.interop.JavaPortTypes.Tally
import com.google.adk.kt.interop.JavaPortTypes.Task
import com.google.adk.kt.interop.JavaPortTypes.Tree
import com.google.adk.kt.interop.JavaPortTypes.Words
import com.google.adk.kt.runners.InMemoryRunner
import com.google.adk.kt.types.Content
import com.google.adk.kt.types.Role
import com.google.adk.kt.types.Schema
import com.google.adk.kt.types.Type
import com.google.adk.kt.workflow.Edge
import com.google.adk.kt.workflow.GraphValidationException
import com.google.adk.kt.workflow.Node
import com.google.adk.kt.workflow.Start
import com.google.adk.kt.workflow.Workflow
import com.google.adk.kt.workflow.node
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable

/**
 * Checks the schemas [inferJavaPortSchema] infers from Java port types, and that edges between Java
 * and Kotlin ports build and run as those schemas say.
 */
class JavaPortSchemasTest {

  @Serializable
  data class Ticket(val id: String, val priority: Int, val score: Double, val tags: List<String>)

  @Serializable data class Draft(val note: String?)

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
    val invoice = mapOf("id" to STRING, "quantity" to INTEGER, "total" to INTEGER)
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
        // An input also takes, as optional, the marked total the type only writes.
        Invoice::class.java to
          listOf(
            closed(invoice, listOf("id", "quantity")),
            closed(invoice, listOf("id", "quantity", "total")),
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
  fun writeOnlyPropertyIsNotWritten_andReadOnlyOneIsOptionalOnInput() {
    // Act
    val input = inferred(Login::class.java, forOutput = false)
    val output = inferred(Login::class.java, forOutput = true)

    // Assert
    val inputKeys = mapOf("user" to STRING, "password" to STRING, "role" to STRING)
    assertEquals(closed(inputKeys, listOf("user", "password")), input)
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

  @Test
  fun nullableKotlinField_failsIntoAJavaFieldWhenBuiltUnlessTheFieldIsNullable() {
    // Arrange
    val draft = node<String, Draft>("draft") { _, _ -> Draft(null) }
    val strict =
      FunctionNodes.of("read", JavaPortTypes.Draft::class.java, String::class.java) { _, d ->
        "note=${d.note()}"
      }
    val nullable =
      FunctionNodes.of("read", NullableDraft::class.java, String::class.java) { _, d ->
        "note=${d.note()}"
      }

    // Act
    val error = assertFailsWith<GraphValidationException> { chain(draft, strict) }
    val events = runWorkflow(chain(draft, nullable))

    // Assert
    assertContains(error.message.orEmpty(), "Schema mismatch on edge draft -> read")
    assertEquals("note=null", events.outputOf("read"))
  }

  @Test
  fun knownLimit_nullableKotlinOutputIntoAJavaIntegerPort_failsWhenBuilt() {
    // Arrange
    val length = node<String, Int?>("length") { _, text -> text.length }
    val next =
      FunctionNodes.of("next", Int::class.javaObjectType, Int::class.javaObjectType) { _, n ->
        n + 1
      }

    // Act
    val error = assertFailsWith<GraphValidationException> { chain(length, next) }

    // Assert
    assertContains(error.message.orEmpty(), "Schema mismatch on edge length -> next")
  }

  @Test
  fun javaRecordOutput_fitsItsKotlinTwinInput() {
    // Arrange
    val write =
      FunctionNodes.of("write", String::class.java, NullableDraft::class.java) { _, _ ->
        NullableDraft(null)
      }
    val read = node<Draft, String>("read") { _, draft -> "note=${draft.note}" }

    // Act
    val events = runWorkflow(chain(write, read))

    // Assert: the Java output always writes note, which the Kotlin input requires.
    assertEquals("note=null", events.outputOf("read"))
  }

  @Test
  fun typesWritingKeysTheyDoNotRead_fitTheirOwnInputs() {
    // Act: Invoice writes a marked total, Tally one allowGetters names, InvoiceLine a nested total.
    val billed =
      runWorkflow(
        sameTypeWorkflow(Invoice::class.java, Invoice("a1", 2)) { "${it.id()}=${it.total}" }
      )
    val counted =
      runWorkflow(
        sameTypeWorkflow(Tally::class.java, Tally("t1", 3, 30)) { "${it.id()}=${it.total()}" }
      )
    val labeled =
      runWorkflow(
        sameTypeWorkflow(InvoiceLine::class.java, InvoiceLine("l1", Invoice("a1", 2))) {
          it.label()
        }
      )

    // Assert: Tally does not read its total back.
    assertEquals("a1=20", billed.outputOf("read"))
    assertEquals("t1=0", counted.outputOf("read"))
    assertEquals("l1", labeled.outputOf("read"))
  }

  @Test
  fun keyTheTargetOnlyWritesWithAnotherType_failsWhenBuilt() {
    // Arrange: Invoice writes total as an integer it does not read, and Quote writes it as text.
    val quote =
      FunctionNodes.of("quote", String::class.java, Quote::class.java) { _, _ ->
        Quote("a1", 2, "x")
      }
    val invoice =
      FunctionNodes.of("invoice", Invoice::class.java, String::class.java) { _, i -> i.id() }

    // Act
    val error = assertFailsWith<GraphValidationException> { chain(quote, invoice) }

    // Assert
    assertContains(error.message.orEmpty(), "Schema mismatch on edge quote -> invoice")
  }

  @Test
  fun recordReadingACreatorKeyItNeverWrites_failsItsOwnEdgeWhenBuilt() {
    // Act: Hidden reads b, which allowSetters keeps from being written, and Login a WRITE_ONLY
    // password; absent, either would read null.
    val hidden =
      assertFailsWith<GraphValidationException> {
        sameTypeWorkflow(Hidden::class.java, Hidden("x", "y")) { it.a() }
      }
    val login =
      assertFailsWith<GraphValidationException> {
        sameTypeWorkflow(Login::class.java, Login("ann", "pw", "admin")) { it.user() }
      }

    // Assert
    assertContains(hidden.message.orEmpty(), "does not fit input schema")
    assertContains(login.message.orEmpty(), "does not fit input schema")
  }

  @Test
  fun derivedGetter_fitsItsOwnTypesInput() {
    // Act: Priced writes total, which it does not read back.
    val events =
      runWorkflow(
        sameTypeWorkflow(Priced::class.java, Priced("a1", 2, 1.5)) { "${it.id()}=${it.total}" }
      )

    // Assert
    assertEquals(
      mapOf("id" to "a1", "quantity" to 2L, "price" to 1.5, "total" to 3.0),
      events.outputOf("write"),
    )
    assertEquals("a1=3.0", events.outputOf("read"))
  }

  @Test
  fun knownLimit_getterAndSetterNamedApart_buildIntoTheSameTypeAndReadNull() {
    // Arrange: Slip writes label through its getter, but its setter reads lable.
    val slip = Slip().apply { setLable("memo") }

    // Act
    val events = runWorkflow(sameTypeWorkflow(Slip::class.java, slip) { "${it.label}" })

    // Assert: the edge builds, as a type fits its own input, and the reader gets null.
    assertEquals(mapOf("label" to "memo"), events.outputOf("write"))
    assertEquals("null", events.outputOf("read"))
  }

  @Test
  fun keyAnotherTypeDoesNotRead_failsWhenBuilt() {
    // Arrange
    val signup =
      FunctionNodes.of("signup", String::class.java, Signup::class.java) { _, _ -> Signup("a@b.c") }
    val customer =
      FunctionNodes.of("customer", Customer::class.java, String::class.java) { _, c ->
        "${c.email}"
      }

    // Act
    val error = assertFailsWith<GraphValidationException> { chain(signup, customer) }

    // Assert
    assertContains(error.message.orEmpty(), "Customer does not read [customerEmail]")
  }

  /** Returns a workflow whose `write` outputs [value] as [type] and whose `read` reads it back. */
  private fun <T : Any> sameTypeWorkflow(type: Class<T>, value: T, read: (T) -> String): Workflow {
    val write = FunctionNodes.of("write", String::class.java, type) { _, _ -> value }
    val reader = FunctionNodes.of("read", type, String::class.java) { _, input -> read(input) }
    return chain(write, reader)
  }

  /** Returns a workflow that runs [first], then [second]. */
  private fun chain(first: Node, second: Node): Workflow =
    Workflow(name = "wf", edges = listOf(Edge(Start, first), Edge(first, second)))

  private fun List<Event>.outputOf(name: String): Any? =
    single { it.nodeInfo?.path?.endsWith("/$name@1") == true }.output

  /** Runs [workflow] once and returns its events. */
  private fun runWorkflow(workflow: Workflow): List<Event> = runBlocking {
    val runner = InMemoryRunner(App(appName = workflow.name, rootNode = workflow))
    runner
      .runAsync(userId = "u", sessionId = "s", newMessage = Content.fromText(Role.USER, "go"))
      .toList()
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
