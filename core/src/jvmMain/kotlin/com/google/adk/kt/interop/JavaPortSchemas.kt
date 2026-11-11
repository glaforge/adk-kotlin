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

package com.google.adk.kt.interop

import com.fasterxml.jackson.annotation.JsonFormat
import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.annotation.JsonInclude.Include
import com.fasterxml.jackson.annotation.JsonTypeInfo
import com.fasterxml.jackson.databind.BeanDescription
import com.fasterxml.jackson.databind.BeanProperty
import com.fasterxml.jackson.databind.JavaType
import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.deser.BeanDeserializerBase
import com.fasterxml.jackson.databind.deser.CreatorProperty
import com.fasterxml.jackson.databind.deser.SettableBeanProperty
import com.fasterxml.jackson.databind.deser.ValueInstantiator
import com.fasterxml.jackson.databind.deser.std.DelegatingDeserializer
import com.fasterxml.jackson.databind.deser.std.EnumDeserializer
import com.fasterxml.jackson.databind.introspect.AnnotatedMember
import com.fasterxml.jackson.databind.introspect.AnnotatedParameter
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition
import com.fasterxml.jackson.databind.ser.BeanPropertyWriter
import com.fasterxml.jackson.databind.ser.std.BeanSerializerBase
import com.fasterxml.jackson.databind.type.TypeFactory
import com.google.adk.kt.types.Schema
import com.google.adk.kt.types.Type
import java.lang.reflect.Executable
import java.lang.reflect.Field
import java.lang.reflect.Method
import java.math.BigDecimal
import java.math.BigInteger

/**
 * Infers the closed JSON schema of a Java port type: the keys [MAPPER] writes for an output, or
 * reads for an input, plus, as optional, those it writes but does not read; null for a type with no
 * fixed shape, such as an abstract output, which [MAPPER] writes as the value's own class, or one
 * that contains itself. A property takes null if it is marked nullable, has a reference type such
 * as `AtomicReference`, or has no fixed shape, unless an output's inclusion omits null, though
 * NON_NULL still writes an empty reference as null. An input requires an unaliased creator property
 * if it is marked required, or if it is neither marked nullable nor of a reference type and
 * [MAPPER] writes it under no `@JsonInclude` rule or never writes it. An input read through a
 * delegating creator has its delegate's schema.
 */
internal fun inferJavaPortSchema(type: JavaType, forOutput: Boolean): Schema? {
  val inference = JavaPortSchemas(forOutput)
  return inference.describe(type).takeUnless { inference.recursive }
}

// Jackson writes a char[] as a string, like a byte[] in base64.
private val STRINGS =
  listOf(String::class, CharSequence::class, Char::class, ByteArray::class, CharArray::class).map {
    it.javaObjectType
  }
private val INTEGERS =
  listOf(Int::class, Long::class, Short::class, Byte::class, BigInteger::class).map {
    it.javaObjectType
  }
private val NUMBERS =
  listOf(Float::class, Double::class, BigDecimal::class, Number::class).map { it.javaObjectType }
private val CONFIG = MAPPER.serializationConfig
private val ANNOTATIONS = CONFIG.annotationIntrospector

private class JavaPortSchemas(private val forOutput: Boolean) {
  /** The records and POJOs being described, to find a type that contains itself. */
  private val enclosing = mutableSetOf<JavaType>()

  var recursive = false
    private set

  fun describe(type: JavaType): Schema? {
    val raw = type.rawClass.kotlin.javaObjectType
    return when {
      raw in STRINGS -> Schema(type = Type.STRING)
      raw == Boolean::class.javaObjectType -> Schema(type = Type.BOOLEAN)
      raw in INTEGERS -> Schema(type = Type.INTEGER)
      raw in NUMBERS -> Schema(type = Type.NUMBER)
      raw.isEnum -> describeEnum(type)
      type.isReferenceType -> describe(type.contentType)?.copy(nullable = true)
      type.isArrayType || type.isCollectionLikeType ->
        Schema(type = Type.ARRAY, items = describe(type.contentType))
      type.isMapLikeType -> Schema(type = Type.OBJECT)
      else -> describeObject(type)
    }
  }

  /**
   * Returns a string enum of the values [MAPPER] writes, or null if one is not text or an input
   * uses a custom or `@JsonCreator` deserializer.
   */
  private fun describeEnum(type: JavaType): Schema? {
    if (!forOutput && !usesDefaultEnumDeserializer(type)) return null
    val values =
      runCatching { type.rawClass.enumConstants.map { MAPPER.valueToTree<JsonNode>(it) } }
        .getOrNull()
    if (values == null || !values.all { it.isTextual }) return null
    return Schema(type = Type.STRING, enum = values.map { it.textValue() })
  }

  /** Returns the closed schema of a record or POJO, or null if its keys are not fixed. */
  private fun describeObject(type: JavaType): Schema? {
    // A polymorphic type also has its subtypes' properties, and an abstract output its value's.
    if (isPolymorphic(type) || !hasFixedKeys(type) || (forOutput && type.isAbstract)) return null
    val delegate = if (forOutput) null else delegateType(type)
    val beanProperties = if (delegate != null) emptyList() else beanProperties(type) ?: return null
    if (!enclosing.add(type)) {
      recursive = true
      return null
    }
    try {
      if (delegate != null) return describe(delegate)
      val description = CONFIG.introspect(type)
      // Writing and reading may see different accessors; a `@Nullable` on either counts.
      val readView = MAPPER.deserializationConfig.introspect(type)
      val properties = mutableMapOf<String, Schema>()
      val required = mutableListOf<String>()
      for (property in beanProperties) {
        var propertyType = property.type
        var nullable =
          !propertyType.isPrimitive &&
            (propertyType.isReferenceType ||
              hasNullableAnnotation(description, property) ||
              hasNullableAnnotation(readView, property))
        val include = if (forOutput) inclusion(description, property) else Include.ALWAYS
        val omitted = isOmitted(include, propertyType, nullable)
        if (omitted && include != Include.CUSTOM) {
          // Of the inclusions that omit null, only NON_NULL writes an empty reference as null.
          nullable = include == Include.NON_NULL && propertyType.isReferenceType
        }
        if (hasElementTypeId(property)) {
          propertyType = propertyType.withContentType(TypeFactory.unknownType())
        }
        if (propertyType.isReferenceType) propertyType = propertyType.contentType
        val schema = if (hasOwnForm(property)) null else describe(propertyType)
        // A property of no fixed shape takes any value.
        val propertySchema =
          when {
            schema == null -> Schema()
            nullable -> schema.copy(nullable = true)
            else -> schema
          }
        properties[property.name] = propertySchema
        // Any of an aliased property's names may carry it, so none of them is required.
        val aliases = if (forOutput) emptyList() else property.findAliases(CONFIG)
        for (alias in aliases) properties[alias.simpleName] = propertySchema
        val isRequired =
          if (forOutput) {
            !omitted
          } else {
            aliases.isEmpty() &&
              property is CreatorProperty &&
              (property.isRequired || (!nullable && !mayOmit(description, property)))
          }
        if (isRequired) required += property.name
      }
      // Jackson skips a key the type writes but does not read, so the type fits its own input.
      if (!forOutput) {
        inferJavaPortSchema(type, forOutput = true)?.properties?.forEach { (key, written) ->
          properties.putIfAbsent(key, written)
        }
      }
      return Schema(
        type = Type.OBJECT,
        properties = properties,
        required = required.ifEmpty { null },
        additionalProperties = false,
      )
    } finally {
      enclosing.remove(type)
    }
  }

  /** Returns the properties an output writes or an input reads, or null if [type] is no bean. */
  private fun beanProperties(type: JavaType): List<BeanProperty>? {
    val handler =
      runCatching {
          if (forOutput) {
            MAPPER.serializerProviderInstance.findValueSerializer(type)
          } else {
            deserializationContext().findRootValueDeserializer(type)
          }
        }
        .getOrNull()
    if (handler is BeanSerializerBase) return handler.properties().asSequence().toList()
    val deserializer = handler as? BeanDeserializerBase ?: return null
    val creator = deserializer.valueInstantiator
    // A scalar or array creator, or a delegate of its own codec, reads another JSON form too.
    if (creator.canCreateUsingDelegate() || nonObjectForms(creator).isNotEmpty()) return null
    if (!creator.canCreateUsingDefault() && !creator.canCreateFromObjectWith()) return null
    val declared = CONFIG.introspect(type).findProperties().map { it.name }
    // Jackson 2.18 leaves a factory's CreatorProperty out of properties(), so keep it first.
    val creatorArguments = creator.getFromObjectArguments(MAPPER.deserializationConfig).orEmpty()
    // Jackson keeps an ignored creator parameter, to pass it null.
    return (creatorArguments.asSequence() + deserializer.properties().asSequence())
      .distinctBy { it.name }
      .filterNot { it.isIgnorable }
      .sortedBy { declared.indexOf(it.name) }
      .toList()
  }

  /** Whether a property's own codec, converter, type id, object id or shape may change its form. */
  private fun hasOwnForm(property: BeanProperty): Boolean {
    if (
      (property as? BeanPropertyWriter)?.typeSerializer != null ||
        (property as? SettableBeanProperty)?.valueTypeDeserializer != null
    ) {
      return true
    }
    val member = property.member ?: return false
    val ownCodec =
      if (forOutput) {
        ANNOTATIONS.findSerializer(member) != null ||
          ANNOTATIONS.findContentSerializer(member) != null ||
          ANNOTATIONS.findSerializationConverter(member) != null
      } else {
        ANNOTATIONS.findDeserializer(member) != null ||
          ANNOTATIONS.findContentDeserializer(member) != null ||
          ANNOTATIONS.findDeserializationConverter(member) != null
      }
    return ownCodec ||
      ANNOTATIONS.findObjectIdInfo(member) != null ||
      ANNOTATIONS.findFormat(member)?.hasShape() == true
  }
}

/** Whether [MAPPER] reads [type] with Jackson's standard enum reader (no `@JsonCreator`). */
private fun usesDefaultEnumDeserializer(type: JavaType): Boolean {
  var deserializer: JsonDeserializer<*>? =
    try {
      deserializationContext().findRootValueDeserializer(type)
    } catch (_: Exception) {
      null
    }
  while (deserializer is DelegatingDeserializer) {
    deserializer = deserializer.delegatee
  }
  return deserializer is EnumDeserializer
}

/** Returns the type Jackson reads all of [type] as, if its delegating creator alone reads it. */
internal fun delegateType(type: JavaType): JavaType? {
  val deserializer =
    runCatching { deserializationContext().findRootValueDeserializer(type) }.getOrNull()
  val creator = (deserializer as? BeanDeserializerBase)?.valueInstantiator ?: return null
  if (!creator.canCreateUsingDelegate()) return null
  val delegate = creator.getDelegateType(MAPPER.deserializationConfig)
  // A delegate's own deserializer may read any form; a BigInteger delegate is a scalar creator too.
  return delegate.takeIf {
    it.getValueHandler<Any>() == null && (nonObjectForms(creator) - it.rawClass).isEmpty()
  }
}

/**
 * Returns the Java type of each JSON form but an object that [creator] reads; a List for arrays.
 */
private fun nonObjectForms(creator: ValueInstantiator): Set<Class<*>> =
  setOfNotNull(
    String::class.java.takeIf { creator.canCreateFromString() },
    Int::class.java.takeIf { creator.canCreateFromInt() },
    Long::class.java.takeIf { creator.canCreateFromLong() },
    BigInteger::class.java.takeIf { creator.canCreateFromBigInteger() },
    Double::class.java.takeIf { creator.canCreateFromDouble() },
    BigDecimal::class.java.takeIf { creator.canCreateFromBigDecimal() },
    Boolean::class.java.takeIf { creator.canCreateFromBoolean() },
    List::class.java.takeIf { creator.canCreateUsingArrayDelegate() },
  )

/** Whether [MAPPER] may leave out a property whose inclusion is [include]. */
private fun isOmitted(include: Include, type: JavaType, nullable: Boolean): Boolean {
  val raw = type.rawClass
  val emptiable =
    nullable ||
      type.isContainerType ||
      raw == Any::class.java ||
      CharSequence::class.java.isAssignableFrom(raw) ||
      Iterable::class.java.isAssignableFrom(raw) ||
      JsonNode::class.java.isAssignableFrom(raw)
  return when (include) {
    Include.NON_NULL,
    Include.NON_ABSENT -> nullable
    Include.NON_EMPTY -> emptiable
    Include.NON_DEFAULT -> emptiable || raw.kotlin.javaPrimitiveType != null
    Include.CUSTOM -> true
    else -> false
  }
}

/** Returns how [MAPPER] includes [property] on write: its own, else its class's or mapper's. */
private fun inclusion(description: BeanDescription, property: BeanProperty): Include {
  val include =
    description.findPropertyInclusion(CONFIG.getDefaultPropertyInclusion(description.beanClass))
  val own =
    property.member?.let { ANNOTATIONS.findPropertyInclusion(it) } ?: JsonInclude.Value.empty()
  val value = include.withOverrides(own).valueInclusion
  // A class-level NON_DEFAULT compares each value with a default instance, so may omit any value.
  val classDefault =
    include.valueInclusion == Include.NON_DEFAULT && description.findDefaultConstructor() != null
  return if (value == Include.NON_DEFAULT && classDefault) Include.CUSTOM else value
}

/**
 * Whether a value may lack [property]: [MAPPER] writes it under a `@JsonInclude` rule, or through a
 * serializer whose keys it cannot see. A property the bean serializer never writes, such as one
 * `@JsonIgnoreProperties(allowSetters = true)` names, still counts, as its reader would get null.
 */
private fun mayOmit(description: BeanDescription, property: BeanProperty): Boolean {
  val serializer =
    runCatching { MAPPER.serializerProviderInstance.findValueSerializer(description.type) }
      .getOrNull() as? BeanSerializerBase ?: return true
  val written =
    serializer.properties().asSequence().firstOrNull { it.name == property.name } ?: return false
  val include = inclusion(description, written)
  return include != Include.ALWAYS && include != Include.USE_DEFAULTS
}

/**
 * Whether [type]'s keys are its property names: no any-getter or any-setter, object id, unwrapped
 * or external-type-id property, or shape other than OBJECT.
 */
private fun hasFixedKeys(type: JavaType): Boolean =
  try {
    val description = CONFIG.introspect(type)
    val format = description.findExpectedFormat()
    description.findAnyGetter() == null &&
      description.findAnySetterAccessor() == null &&
      // findAnySetterAccessor() checks only methods and fields, not @JsonCreator parameters.
      (description.constructors + description.factoryMethods).none { creator ->
        (0 until creator.parameterCount).any {
          ANNOTATIONS.hasAnySetter(creator.getParameter(it)) == true
        }
      } &&
      description.objectIdInfo == null &&
      (!format.hasShape() || format.shape == JsonFormat.Shape.OBJECT) &&
      description.findProperties().flatMap(::members).none {
        ANNOTATIONS.findUnwrappingNameTransformer(it) != null ||
          ANNOTATIONS.findPolymorphicTypeInfo(CONFIG, it)?.inclusionType ==
            JsonTypeInfo.As.EXTERNAL_PROPERTY
      }
  } catch (_: RuntimeException) {
    // Jackson rejects a malformed or second any-getter or any-setter.
    false
  }

/** Whether the `@JsonTypeInfo` of a container property puts a type id on each element. */
private fun hasElementTypeId(property: BeanProperty): Boolean {
  val member = property.member ?: return false
  val type = property.type
  return (type.isContainerType || type.isReferenceType) &&
    ANNOTATIONS.findPropertyContentTypeResolver(CONFIG, member, type) != null
}

/** Whether [property] has a `@Nullable` of any package on a member, including type annotations. */
private fun hasNullableAnnotation(description: BeanDescription, property: BeanProperty): Boolean {
  val definitions = description.findProperties().filter { it.name == property.name }
  return (listOfNotNull(property.member) + definitions.flatMap(::members))
    .flatMap { member ->
      member.allAnnotations?.annotations()?.toList().orEmpty() + typeAnnotations(member)
    }
    .any { it.annotationClass.java.simpleName == "Nullable" }
}

/** Returns the field, creator parameter, getter and setter of [definition] that it has. */
private fun members(definition: BeanPropertyDefinition): List<AnnotatedMember> =
  listOfNotNull(
    definition.field,
    definition.constructorParameter,
    // Jackson rejects overloaded getters or setters it cannot choose between.
    runCatching { definition.getter }.getOrNull(),
    runCatching { definition.setter }.getOrNull(),
  )

/**
 * Returns the annotations on the type of a Jackson field, getter, setter or parameter, where a
 * type-use `@Nullable` such as JSpecify's sits.
 */
private fun typeAnnotations(member: AnnotatedMember): List<Annotation> {
  val element = member.member
  val type =
    when {
      // An inner class's constructor can list fewer annotated types than parameters.
      member is AnnotatedParameter ->
        (member.owner.member as? Executable)?.annotatedParameterTypes?.getOrNull(member.index)
      element is Method && element.parameterCount == 1 -> element.annotatedParameterTypes[0]
      element is Method -> element.annotatedReturnType
      element is Field -> element.annotatedType
      else -> null
    }
  return type?.annotations?.toList().orEmpty()
}
