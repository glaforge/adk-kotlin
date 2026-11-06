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

@file:OptIn(ExperimentalLiveApi::class, ExperimentalWorkflowApi::class)

package com.google.adk.kt.workflow

import com.google.adk.kt.agents.AgentMode
import com.google.adk.kt.agents.FinishTaskTool
import com.google.adk.kt.agents.LiveRequestQueue
import com.google.adk.kt.agents.LiveRunConfig
import com.google.adk.kt.agents.LlmAgent
import com.google.adk.kt.agents.ResumabilityConfig
import com.google.adk.kt.agents.RunConfig
import com.google.adk.kt.agents.taskWaitsInAnotherInvocation
import com.google.adk.kt.annotations.ExperimentalLiveApi
import com.google.adk.kt.annotations.ExperimentalWorkflowApi
import com.google.adk.kt.apps.App
import com.google.adk.kt.artifacts.ArtifactService
import com.google.adk.kt.artifacts.InMemoryArtifactService
import com.google.adk.kt.callbacks.AfterModelCallback
import com.google.adk.kt.events.Event
import com.google.adk.kt.models.LiveConnection
import com.google.adk.kt.models.LlmRequest
import com.google.adk.kt.models.LlmResponse
import com.google.adk.kt.models.Model
import com.google.adk.kt.models.RealtimeInput
import com.google.adk.kt.models.SingleCollectorLiveConnection
import com.google.adk.kt.processors.STREAM_FINAL_ANSWER_KEY
import com.google.adk.kt.runners.InMemoryRunner
import com.google.adk.kt.sessions.InMemorySessionService
import com.google.adk.kt.sessions.SessionKey
import com.google.adk.kt.sessions.SessionService
import com.google.adk.kt.testing.DummyTool
import com.google.adk.kt.testing.SaveHookArtifactService
import com.google.adk.kt.testing.modelFunctionCall
import com.google.adk.kt.testing.modelMessage
import com.google.adk.kt.testing.userMessage
import com.google.adk.kt.types.Blob
import com.google.adk.kt.types.Content
import com.google.adk.kt.types.FunctionCall
import com.google.adk.kt.types.FunctionResponse
import com.google.adk.kt.types.LiveServerGoAway
import com.google.adk.kt.types.Part
import com.google.adk.kt.types.Role
import com.google.adk.kt.types.SessionResumptionConfig
import com.google.adk.kt.types.Transcription
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout

/**
 * A live-only model whose connections each answer their inputs with the turns of their own script,
 * in connect order, completing each turn only if [completesTurns]. Connects and closes go to [log],
 * and a send of the text [stallOn] never completes.
 */
private class LiveNodeModel(
  override val name: String,
  private val scripts: List<List<Content>>,
  private val log: MutableList<String> = mutableListOf(),
  private val stallOn: String? = null,
  private val completesTurns: Boolean = true,
) : Model {
  val connections = mutableListOf<LiveNodeConnection>()
  val requests = mutableListOf<LlmRequest>()
  /** Completes once this model first connects. */
  val connected = CompletableDeferred<Unit>()

  override suspend fun connect(request: LlmRequest): LiveConnection {
    log += "$name connect"
    requests += request
    val turns = checkNotNull(scripts.getOrNull(connections.size)) { "$name connected unscripted" }
    return LiveNodeConnection(name, turns, log, stallOn, completesTurns).also {
      connections += it
      connected.complete(Unit)
    }
  }

  override fun generateContent(request: LlmRequest, stream: Boolean): Flow<LlmResponse> = flow {
    error("$name runs only live")
  }
}

/**
 * Answers each input, including history that ends with a user turn, with its next scripted turn,
 * and ends once closed.
 */
private class LiveNodeConnection(
  private val name: String,
  private val turns: List<Content>,
  private val log: MutableList<String>,
  private val stallOn: String?,
  private val completesTurns: Boolean,
) : SingleCollectorLiveConnection() {
  val received = mutableListOf<Content>()
  var closed = false
    private set

  private val replies = Channel<Content>(Channel.UNLIMITED)
  private var next = 0

  fun receivedTexts(): List<String> = received.flatMap { it.parts }.mapNotNull { it.text }

  fun receivedResponses(): List<FunctionResponse> =
    received.flatMap { it.parts }.mapNotNull { it.functionResponse }

  override fun responses(): Flow<LlmResponse> = flow {
    val turn = replies.receiveCatching().getOrNull() ?: return@flow
    when {
      turn === GO_AWAY -> emit(LlmResponse(goAway = LiveServerGoAway(timeLeft = null)))
      turn.role == SPOKEN ->
        emit(LlmResponse(outputTranscription = Transcription(turn.text()), partial = true))
      turn.role == Role.USER -> emit(LlmResponse(inputTranscription = Transcription(turn.text())))
      else -> emit(LlmResponse(content = turn, turnComplete = completesTurns))
    }
  }

  override suspend fun sendHistory(history: List<Content>) {
    received += history
    if (history.lastOrNull()?.role == Role.USER) answer()
  }

  override suspend fun sendContent(content: Content, partial: Boolean) {
    // Holds the sender with this input taken off the queue but not yet sent.
    if (content.text() == stallOn) awaitCancellation()
    received += content
    answer()
  }

  override suspend fun sendRealtime(input: RealtimeInput) {
    answer()
  }

  override suspend fun closeSession() {
    log += "$name close"
    closed = true
    replies.cancel()
  }

  private fun answer() {
    // A server sends what it heard with the turn after it, and a go-away right after a turn.
    do {
      val turn = turns.getOrNull(next++) ?: return
      val unused = replies.trySend(turn)
    } while (turn.role == Role.USER || turns.getOrNull(next) === GO_AWAY)
  }
}

/** A script entry that sends a go-away without a resumption handle, so the agent reconnects. */
private val GO_AWAY = modelMessage("(server going away)")

/** The role of a script entry the model speaks; see [spoke]. */
private const val SPOKEN = "spoken"

/** A script entry for a partial transcription of the model saying [text]. */
private fun spoke(text: String) = Content(role = SPOKEN, parts = listOf(Part(text = text)))

/** A script entry for the model hearing the user say [text]. */
private fun heard(text: String) = userMessage(text)

private fun finishTask(vararg args: Pair<String, Any?>) =
  modelFunctionCall("finish_task", mapOf(*args))

/** A script that acknowledges each of [heard], then calls `finish_task` with [result]. */
private fun ackThenFinish(vararg heard: String, result: String): List<Content> =
  heard.map { modelMessage("Acknowledged: $it") } + finishTask("result" to result)

/** The non-empty text of each event. */
private fun List<Event>.replies(): List<String> =
  map { it.contentText() }.filter { it.isNotEmpty() }

/** The events that reference a saved live recording. */
private fun List<Event>.recordings(): List<Event> = filter { event ->
  event.content?.parts?.any { it.fileData != null } == true
}

/** Whether this event carries inline audio. */
private fun Event.hasAudio(): Boolean = content?.parts?.any { it.inlineData != null } == true

/** A model turn that speaks a short audio chunk. */
private fun audio() =
  Content(
    role = Role.MODEL,
    parts = listOf(Part(inlineData = Blob(mimeType = "audio/pcm;rate=24000", data = ByteArray(8)))),
  )

/** The function calls and answers in [author]'s events, in order, as "call x" and "answer x". */
private fun List<Event>.functionSteps(author: String): List<String> =
  filter { it.author == author }
    .flatMap { event ->
      event.functionCalls().map { "call ${it.name}" } +
        event.functionResponses().map { "answer ${it.name}" }
    }

/** A task agent that books trips, run live on [model]. */
private fun booker(model: LiveNodeModel) =
  LlmAgent(name = "booker", model = model, description = "Books trips.", mode = AgentMode.TASK)

/** A chat agent on [model] that delegates to [tasks]. */
private fun planner(model: LiveNodeModel, vararg tasks: LlmAgent) =
  LlmAgent(name = "planner", model = model, subAgents = tasks.toList(), mode = AgentMode.CHAT)

/**
 * Runs [workflow] live as an app's root on [queue] with [runConfig], [sessionService] and
 * [artifactService], resumable if [resumable], handing each event to [onEvent] as the caller
 * receives it. A run that never ends fails.
 */
private suspend fun runLiveWorkflow(
  workflow: Workflow,
  queue: LiveRequestQueue,
  runConfig: RunConfig? = null,
  resumable: Boolean = false,
  sessionService: SessionService = InMemorySessionService(),
  artifactService: ArtifactService = InMemoryArtifactService(),
  onEvent: (Event) -> Unit = {},
): List<Event> {
  val resumability = ResumabilityConfig(isResumable = true).takeIf { resumable }
  val app = App(appName = "app", rootNode = workflow, resumabilityConfig = resumability)
  val runner =
    InMemoryRunner(app = app, sessionService = sessionService, artifactService = artifactService)
      .apply { allowsLiveNodeRoot = true }
  return withTimeout(30.seconds) {
    runner.runLive("user", "live", queue, runConfig).onEach(onEvent).toList()
  }
}

/**
 * A node that starts [task] with runNode on its own input, the task's output standing as its own.
 */
private fun started(task: LlmAgent): Node =
  node<Any?, Any?>("start_${task.name}", rerunOnResume = true) { context, input ->
    context.runNode(task, nodeInput = input, useAsOutput = true)
  }

/** Covers agent nodes of a live workflow run: which run live, and how they share the input. */
class WorkflowLiveTest {

  @Test
  fun taskNode_startedByRunNode_runsLiveAndHandsItsFinishArgumentsOn() = runBlocking {
    // Arrange: the task asks once, then finishes on the user's second message.
    val model =
      LiveNodeModel(
        "writer",
        listOf(listOf(modelMessage("Which topic?"), finishTask("result" to "memo"))),
      )
    val writer = started(LlmAgent(name = "writer", model = model, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))
    queue.sendContent(userMessage("about live"))

    // Act: the queue stays open, so only the task's finish ends the node.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, writer), Edge(writer, CaptureInput("capture")))),
        queue,
      )

    assertEquals(
      listOf(mapOf("result" to "memo"), mapOf("received" to mapOf("result" to "memo"))),
      events.mapNotNull { it.output },
    )
    assertEquals(listOf("write", "about live"), model.connections.single().receivedTexts())
    assertTrue(model.connections.single().closed)
  }

  @Test
  fun taskNode_startedByRunNode_answersOnlyAFailedFinishTaskThroughTheQueue() = runBlocking {
    // Arrange: the first finish_task lacks `result`, so the model gets an error and retries.
    val model =
      LiveNodeModel("writer", listOf(listOf(finishTask(), finishTask("result" to "memo"))))
    val writer = started(LlmAgent(name = "writer", model = model, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))

    val events = runLiveWorkflow(Workflow("wf", listOf(Edge(Start, writer))), queue)

    // Assert: the model got only the error, and the success answer is not left in the queue.
    val answers = model.connections.single().receivedResponses()
    assertEquals(listOf("finish_task"), answers.map { it.name })
    assertContains(answers.single().response["error"].toString(), "validation errors")
    assertEquals(mapOf("result" to "memo"), events.mapNotNull { it.output }.single())
    queue.close()
    assertNull(queue.receiveRequest())
  }

  @Test
  fun taskNode_startedByRunNode_reconnectInsideItsRound_hearsTheUsersEarlierTurns() = runBlocking {
    // Arrange: the server sends a go-away right after the task's question, so the task reconnects.
    val log = mutableListOf<String>()
    val model =
      LiveNodeModel(
        "writer",
        listOf(
          listOf(modelMessage("Which topic?"), GO_AWAY),
          listOf(finishTask("result" to "memo")),
        ),
        log = log,
      )
    val writer = started(LlmAgent(name = "writer", model = model, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))

    // Act: the caller answers the question, which only the reconnected task can answer.
    val events =
      runLiveWorkflow(Workflow("wf", listOf(Edge(Start, writer))), queue) { event ->
        if (event.contentText() == "Which topic?") queue.sendContent(userMessage("about live"))
      }

    // Assert: the new session's history keeps the task's own user turn, as its scope does.
    assertEquals(mapOf("result" to "memo"), events.mapNotNull { it.output }.single())
    assertEquals(listOf("writer connect", "writer close", "writer connect", "writer close"), log)
    assertEquals(
      listOf("write", "Which topic?", "about live"),
      model.connections[1].receivedTexts(),
    )
  }

  @Test
  fun taskNode_startedByRunNode_storesItsStreamsFinalAnswersInItsOwnScope() = runBlocking {
    val model =
      LiveNodeModel(
        "writer",
        listOf(listOf(modelFunctionCall("monitor", emptyMap()), finishTask("result" to "memo"))),
      )
    val monitor = DummyTool("monitor") { _, _ -> flow<String> { awaitCancellation() } }
    val writer =
      LlmAgent(name = "writer", model = model, tools = listOf(monitor), mode = AgentMode.TASK)
    val sessions = InMemorySessionService()
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))

    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, started(writer)))),
        queue,
        sessionService = sessions,
      )

    // Assert: the stopped stream's answer is in the task's scope, where its call is.
    val stored = checkNotNull(sessions.getSession(SessionKey("app", "user", "live"))).events
    val call = stored.single { event -> event.functionCalls().any { it.name == "monitor" } }
    val finalAnswer = stored.single { it.customMetadata?.get(STREAM_FINAL_ANSWER_KEY) == true }
    assertNotNull(call.isolationScope)
    assertEquals(call.isolationScope, finalAnswer.isolationScope)
  }

  @Test
  fun taskNode_startedByRunNode_failingAfterTheUserSpoke_failsAsTheTask() = runBlocking {
    // Arrange: the task hears the user, then its connection goes away and cannot reopen.
    val model = LiveNodeModel("writer", listOf(listOf(heard("hello"), GO_AWAY)))
    val writer = started(LlmAgent(name = "writer", model = model, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))
    val errors = mutableListOf<Event>()

    val failure =
      assertFailsWith<IllegalStateException> {
        runLiveWorkflow(Workflow("wf", listOf(Edge(Start, writer))), queue) { event ->
          if (event.errorCode != null) errors += event
        }
      }

    assertContains(failure.message.orEmpty(), "connected unscripted")
    assertEquals(listOf("writer"), errors.map { it.author })
  }

  @Test
  fun taskNode_startedByRunNode_failingBeforeItsFirstEvent_failsAsTheTask() = runBlocking {
    val writer =
      started(
        LlmAgent(
          name = "writer",
          model = LiveNodeModel("writer", emptyList()),
          mode = AgentMode.TASK,
        )
      )
    val errors = mutableListOf<Event>()

    val failure =
      assertFailsWith<IllegalStateException> {
        runLiveWorkflow(Workflow("wf", listOf(Edge(Start, writer))), LiveRequestQueue()) { event ->
          if (event.errorCode != null) errors += event
        }
      }

    assertContains(failure.message.orEmpty(), "connected unscripted")
    assertEquals(listOf("writer"), errors.map { it.author })
  }

  @Test
  fun taskNodes_startedByRunNode_inputSentOnTheFirstTasksOutputReachesTheSecond() = runBlocking {
    // Arrange: the second task opens on the first task's output, then reads the caller's input.
    val firstModel = LiveNodeModel("first", listOf(ackThenFinish("first start", result = "first")))
    val secondModel =
      LiveNodeModel(
        "second",
        listOf(ackThenFinish("opening turn", "second start", result = "second")),
      )
    val first = started(LlmAgent(name = "first", model = firstModel, mode = AgentMode.TASK))
    val second = started(LlmAgent(name = "second", model = secondModel, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("first start"))
    queue.sendContent(userMessage("first end"))

    // Act: the caller sends the next messages as soon as it sees the first task finish.
    val events =
      runLiveWorkflow(Workflow("wf", listOf(Edge(Start, first), Edge(first, second))), queue) {
        event ->
        if (event.output == mapOf("result" to "first")) {
          queue.sendContent(userMessage("second start"))
          queue.sendContent(userMessage("second end"))
        }
      }

    assertEquals(
      listOf("first start", "first end"),
      firstModel.connections.single().receivedTexts(),
    )
    assertEquals(
      listOf("""{"result":"first"}""", "second start", "second end"),
      secondModel.connections.single().receivedTexts(),
    )
    assertEquals(mapOf("result" to "second"), events.mapNotNull { it.output }.last())
  }

  @Test
  fun taskNodes_startedByRunNode_withACallersHandle_onlyTheFirstSessionResumesIt() = runBlocking {
    // Arrange: the first task finishes on the user's input, the second on its opening turn.
    val firstModel = LiveNodeModel("first", listOf(listOf(finishTask("result" to "a"))))
    val secondModel = LiveNodeModel("second", listOf(listOf(finishTask("result" to "b"))))
    val first = started(LlmAgent(name = "first", model = firstModel, mode = AgentMode.TASK))
    val second = started(LlmAgent(name = "second", model = secondModel, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("go"))
    val handle = SessionResumptionConfig(handle = "h-1")

    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, first), Edge(first, second))),
        queue,
        runConfig = RunConfig(live = LiveRunConfig(sessionResumption = handle)),
      )

    // Assert: the second task starts a new session, so it is sent its opening turn and finishes.
    val sessions = listOf(firstModel.requests.single(), secondModel.requests.single())
    assertEquals(
      listOf("h-1", null),
      sessions.map { it.liveConnectConfig.sessionResumption?.handle },
    )
    assertEquals(
      listOf(mapOf("result" to "a"), mapOf("result" to "b")),
      events.mapNotNull { it.output },
    )
  }

  @Test
  fun taskNode_startedByRunNode_streamCalledWithFinishTask_isRecordedAsStopped() = runBlocking {
    val stored = runStreamWithClosingCall(FunctionCall("finish_task", mapOf("result" to "memo")))

    assertContains(lastMonitorAnswer(stored), "stopped streaming")
    // The record follows the finish_task answer, and a later reader still finds the task finished.
    val scope = checkNotNull(stored.single { FinishTaskTool.isTerminalResponse(it) }.isolationScope)
    val delegation = FunctionCall(name = "writer", id = scope)
    assertFalse(taskWaitsInAnotherInvocation(stored, delegation, invocationId = "later"))
  }

  @Test
  fun taskNode_startedByRunNode_streamCalledWithATransfer_isRecordedAsStopped() = runBlocking {
    val transfer = FunctionCall("transfer_to_agent", mapOf("agent_name" to "helper"))

    val stored = runStreamWithClosingCall(transfer)

    assertContains(lastMonitorAnswer(stored), "stopped streaming")
  }

  /**
   * Runs a live task that starts the streaming tool `monitor` in the same response as
   * [closingCall], which ends its run, and returns the stored session events.
   */
  private suspend fun runStreamWithClosingCall(closingCall: FunctionCall): List<Event> {
    val turn =
      modelMessage(
        Part(functionCall = FunctionCall("monitor", emptyMap())),
        Part(functionCall = closingCall),
      )
    val helperModel = LiveNodeModel("helper", listOf(listOf(modelMessage("helped"))))
    val writer =
      LlmAgent(
        name = "writer",
        model = LiveNodeModel("writer", listOf(listOf(turn))),
        tools = listOf(DummyTool("monitor") { _, _ -> flow<String> { awaitCancellation() } }),
        subAgents = listOf(LlmAgent(name = "helper", model = helperModel, description = "Helps.")),
        mode = AgentMode.TASK,
      )
    val sessions = InMemorySessionService()
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))

    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, started(writer)))),
        queue,
        sessionService = sessions,
      ) { event ->
        if (event.contentText() == "helped") queue.close()
      }

    return checkNotNull(sessions.getSession(SessionKey("app", "user", "live"))).events
  }

  /** The status of the last answer [events] give the `monitor` call. */
  private fun lastMonitorAnswer(events: List<Event>): String =
    events
      .flatMap { it.functionResponses() }
      .last { it.name == "monitor" }
      .response["status"]
      .toString()

  @Test
  fun taskNode_startedByRunNode_connectionLostWithAStreamRunning_recordsTheStreamAsStopped() =
    runBlocking {
      // Arrange: the task starts a stream, then its connection goes away and cannot reopen.
      val turn = modelMessage(Part(functionCall = FunctionCall("monitor", emptyMap())))
      val writer =
        LlmAgent(
          name = "writer",
          model = LiveNodeModel("writer", listOf(listOf(turn, GO_AWAY))),
          tools = listOf(DummyTool("monitor") { _, _ -> flow<String> { awaitCancellation() } }),
          mode = AgentMode.TASK,
        )
      val sessions = InMemorySessionService()
      val queue = LiveRequestQueue()
      queue.sendContent(userMessage("write"))

      val failure =
        assertFailsWith<IllegalStateException> {
          val workflow = Workflow("wf", listOf(Edge(Start, started(writer))))
          runLiveWorkflow(workflow, queue, sessionService = sessions)
        }

      assertContains(failure.message.orEmpty(), "connected unscripted")
      val stored = checkNotNull(sessions.getSession(SessionKey("app", "user", "live"))).events
      assertContains(lastMonitorAnswer(stored), "stopped streaming")
    }

  @Test
  fun taskNode_startedByRunNode_callbackTransferOnAPartialResponse_storesTheHandoff() =
    runBlocking {
      val helperModel = LiveNodeModel("helper", listOf(listOf(modelMessage("helped"))))
      val handOff = AfterModelCallback { context, response ->
        context.actions.transferToAgent = "helper"
        response
      }
      val writer =
        LlmAgent(
          name = "writer",
          model = LiveNodeModel("writer", listOf(listOf(spoke("Let me")))),
          subAgents =
            listOf(LlmAgent(name = "helper", model = helperModel, description = "Helps.")),
          afterModelCallbacks = listOf(handOff),
          mode = AgentMode.TASK,
        )
      val sessions = InMemorySessionService()
      val queue = LiveRequestQueue()
      queue.sendContent(userMessage("write"))

      val unused =
        runLiveWorkflow(
          Workflow("wf", listOf(Edge(Start, started(writer)))),
          queue,
          sessionService = sessions,
        ) { event ->
          if (event.contentText() == "helped") queue.close()
        }

      // Assert: the handoff is stored, as a resumed run needs it to see that the task ended.
      val stored = checkNotNull(sessions.getSession(SessionKey("app", "user", "live"))).events
      assertTrue(stored.any { it.author == "writer" && it.actions.transferToAgent == "helper" })
    }

  @Test
  fun taskNodes_startedByRunNode_afterACaughtFailure_theNextOneStillConnects() = runBlocking {
    // Arrange: the first task cannot connect, and its caller goes on to a second task.
    val failing =
      LlmAgent(
        name = "failing",
        model = LiveNodeModel("failing", emptyList()),
        mode = AgentMode.TASK,
      )
    val writerModel = LiveNodeModel("writer", listOf(listOf(finishTask("result" to "memo"))))
    val writer = LlmAgent(name = "writer", model = writerModel, mode = AgentMode.TASK)
    var failure: Throwable? = null
    val starter =
      node<Any?, Any?>("starter", rerunOnResume = true) { context, _ ->
        failure = runCatching { context.runNode(failing) }.exceptionOrNull()
        context.runNode(writer, nodeInput = "write")
      }

    val events = runLiveWorkflow(Workflow("wf", listOf(Edge(Start, starter))), LiveRequestQueue())

    // Assert: the failed task gave up the run, so the second one, on the same caller, connected.
    assertNotNull(failure)
    assertEquals(1, writerModel.connections.size)
    assertEquals(mapOf("result" to "memo"), events.mapNotNull { it.output }.first())
  }

  @Test
  fun taskNodes_startedByRunNode_aroundAPlainNode_eachReadsOnlyItsOwnInput() = runBlocking {
    // Arrange: each task acknowledges every input but its last, and finishes on the last.
    val log = mutableListOf<String>()
    val firstModel =
      LiveNodeModel("first", listOf(ackThenFinish("first start", result = "first")), log = log)
    val secondModel =
      LiveNodeModel(
        "second",
        listOf(ackThenFinish("plain", "second start", result = "second")),
        log = log,
      )
    var plainInput: Any? = null
    val plain =
      node<Any?, String>("plain") { _, input ->
        plainInput = input
        "plain"
      }
    val first = started(LlmAgent(name = "first", model = firstModel, mode = AgentMode.TASK))
    val second = started(LlmAgent(name = "second", model = secondModel, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("first start"))
    queue.sendContent(userMessage("first end"))

    // Act: the second task's messages are sent only once the plain node has run.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, first), Edge(first, plain), Edge(plain, second))),
        queue,
      ) { event ->
        if (event.output == "plain") {
          queue.sendContent(userMessage("second start"))
          queue.sendContent(userMessage("second end"))
        }
      }

    // Assert: the plain node's output is the second task's opening turn.
    assertEquals(
      listOf(mapOf("result" to "first"), "plain", mapOf("result" to "second")),
      events.mapNotNull { it.output },
    )
    assertEquals(mapOf("result" to "first"), plainInput)
    assertEquals(
      listOf("first start", "first end"),
      firstModel.connections.single().receivedTexts(),
    )
    assertEquals(
      listOf("plain", "second start", "second end"),
      secondModel.connections.single().receivedTexts(),
    )
    assertEquals(listOf("first connect", "first close", "second connect", "second close"), log)
    assertEquals(
      listOf("Acknowledged: first start", "Acknowledged: plain", "Acknowledged: second start"),
      events.replies(),
    )
  }

  @Test
  fun taskNodes_startedByRunNode_withSaveLiveBlob_eachRecordsOnlyItsOwnAudio() = runBlocking {
    // Arrange: the first task finishes before its turn completes, leaving its audio unsaved.
    val firstModel =
      LiveNodeModel(
        "first",
        listOf(listOf(audio(), finishTask("result" to "a"))),
        completesTurns = false,
      )
    val secondModel = LiveNodeModel("second", listOf(listOf(audio(), finishTask("result" to "b"))))
    val firstTask =
      LlmAgent(name = "first", model = firstModel, mode = AgentMode.TASK, outputKey = "first_out")
    val first = started(firstTask)
    val second = started(LlmAgent(name = "second", model = secondModel, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("speak"))

    // Act: the caller answers the first task's speech by voice and the second's by text.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, first), Edge(first, second))),
        queue,
        runConfig = RunConfig(live = LiveRunConfig(saveLiveBlob = true)),
      ) { event ->
        if (event.hasAudio()) {
          when (event.author) {
            "first" ->
              queue.sendRealtime(RealtimeInput.Audio(Blob("audio/pcm", data = ByteArray(8))))
            "second" -> queue.sendContent(userMessage("go on"))
          }
        }
      }

    // Assert: the user's and the first task's audio are saved apart from the second task's.
    assertEquals(listOf("user", "first", "second"), events.recordings().map { it.author })
    // The first task's finish stays its last event, so the task still reads as finished, and it
    // carries the task's output write.
    val firstScope = events.first { it.author == "first" }.isolationScope
    val last = events.last { it.isolationScope == firstScope }
    assertEquals(listOf("finish_task"), last.functionResponses().map { it.name })
    assertEquals(listOf(last), events.filter { "first_out" in it.actions.stateDelta })
  }

  @Test
  fun taskNode_startedByRunNode_storeHangsOnTheModelsRecording_keepsTheUsersRecording() =
    runBlocking {
      // Arrange: both sides' audio is left unsaved at the task's end, and the model's save hangs.
      val model =
        LiveNodeModel(
          "writer",
          listOf(listOf(audio(), finishTask("result" to "memo"))),
          completesTurns = false,
        )
      val writer = LlmAgent(name = "writer", model = model, mode = AgentMode.TASK)
      // The user's recording saves first; the model's, second, never finishes.
      val hangsOnTheModelsAudio = SaveHookArtifactService {
        if (it == 1) withContext(NonCancellable) { delay(60.seconds) }
      }
      val queue = LiveRequestQueue()
      queue.sendContent(userMessage("write"))

      // Act: the caller answers the task's speech by voice, and the task then finishes.
      val events =
        runLiveWorkflow(
          Workflow("wf", listOf(Edge(Start, started(writer)))),
          queue,
          runConfig = RunConfig(live = LiveRunConfig(saveLiveBlob = true)),
          artifactService = hangsOnTheModelsAudio,
        ) { event ->
          if (event.hasAudio()) {
            queue.sendRealtime(RealtimeInput.Audio(Blob("audio/pcm", data = ByteArray(8))))
          }
        }

      assertEquals(mapOf("result" to "memo"), events.mapNotNull { it.output }.single())
      assertEquals(listOf("user"), events.recordings().map { it.author })
    }

  @Test
  fun taskNode_startedByRunNode_keepsItsLiveModelsAudioOutOfTheSession() = runBlocking {
    val model = LiveNodeModel("writer", listOf(listOf(audio(), finishTask("result" to "memo"))))
    val writer = LlmAgent(name = "writer", model = model, mode = AgentMode.TASK)
    val sessions = InMemorySessionService()
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("write"))

    // Act: the caller answers the task's speech, and the task then finishes.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, started(writer)))),
        queue,
        sessionService = sessions,
      ) { event ->
        if (event.hasAudio()) queue.sendContent(userMessage("done"))
      }

    // Assert: the caller hears the speech, but the session keeps it out, as for a live agent.
    assertTrue(events.any { it.hasAudio() })
    val stored = checkNotNull(sessions.getSession(SessionKey("app", "user", "live"))).events
    assertEquals(emptyList(), stored.filter { it.hasAudio() })
  }

  @Test
  fun taskNode_startedByRunNode_transferLeavingUserAudioUnsaved_isStillEndedByTheTask() =
    runBlocking {
      // Arrange: the caller only speaks, and the task transfers before its turn completes.
      val helperModel = LiveNodeModel("helper", listOf(listOf(modelMessage("helped"))))
      val helper = LlmAgent(name = "helper", model = helperModel, description = "Helps.")
      val routerModel =
        LiveNodeModel(
          "router",
          listOf(listOf(modelFunctionCall("transfer_to_agent", mapOf("agent_name" to "helper")))),
          completesTurns = false,
        )
      val router =
        LlmAgent(
          name = "router",
          model = routerModel,
          subAgents = listOf(helper),
          mode = AgentMode.TASK,
        )
      val queue = LiveRequestQueue()
      queue.sendRealtime(RealtimeInput.Audio(Blob("audio/pcm", data = ByteArray(8))))

      val events =
        runLiveWorkflow(
          Workflow("wf", listOf(Edge(Start, started(router)))),
          queue,
          runConfig = RunConfig(live = LiveRunConfig(saveLiveBlob = true)),
          resumable = true,
        ) { event ->
          if (event.contentText() == "helped") queue.close()
        }

      // Assert: the user's audio is saved under the user, and the task still ends its own run.
      assertEquals(listOf("user"), events.recordings().map { it.author })
      assertEquals(1, events.count { it.author == "router" && it.actions.endOfAgent })
    }

  @Test
  fun taskNode_startedByRunNode_liveTransfer_endsTheTaskAndRunsTheTarget() = runBlocking {
    // Arrange: the live task hears the user, then hands them to a chat sub-agent, which answers.
    val log = mutableListOf<String>()
    val helperModel = LiveNodeModel("helper", listOf(listOf(modelMessage("helped"))), log = log)
    val helper = LlmAgent(name = "helper", model = helperModel, description = "Helps.")
    val routerModel =
      LiveNodeModel(
        "router",
        listOf(
          listOf(
            heard("I need help"),
            modelFunctionCall("transfer_to_agent", mapOf("agent_name" to "helper")),
          )
        ),
        log = log,
      )
    val router =
      LlmAgent(
        name = "router",
        model = routerModel,
        subAgents = listOf(helper),
        mode = AgentMode.TASK,
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("help me"))

    // Act: the user hangs up once the helper has answered.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, started(router)))),
        queue,
        resumable = true,
      ) { event ->
        if (event.contentText() == "helped") queue.close()
      }

    // Assert: the transfer closes the task's connection and marks the task done for a resume.
    assertEquals(listOf("router connect", "router close", "helper connect", "helper close"), log)
    assertEquals(emptyList(), routerModel.connections.single().receivedResponses())
    assertEquals(listOf("helped"), events.filter { it.author == "helper" }.replies())
    assertEquals(1, events.count { it.author == "router" && it.actions.endOfAgent })
    // What the task heard is the user's own turn, so the target hears it too.
    assertContains(helperModel.connections.single().receivedTexts(), "I need help")
  }

  @Test
  fun taskNodes_startedByRunNode_firstFinishesBeforeSendingATakenInput_dropsIt() = runBlocking {
    // Arrange: the first task finishes on "first start" while its sender holds "first end" unsent.
    val log = mutableListOf<String>()
    val firstModel =
      LiveNodeModel(
        "first",
        listOf(listOf(finishTask("result" to "first"))),
        log = log,
        stallOn = "first end",
      )
    val secondModel =
      LiveNodeModel(
        "second",
        listOf(ackThenFinish("""{"result":"first"}""", result = "second")),
        log = log,
      )
    val first = started(LlmAgent(name = "first", model = firstModel, mode = AgentMode.TASK))
    val second = started(LlmAgent(name = "second", model = secondModel, mode = AgentMode.TASK))
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("first start"))
    queue.sendContent(userMessage("first end"))
    queue.sendContent(userMessage("second end"))

    val events =
      runLiveWorkflow(Workflow("wf", listOf(Edge(Start, first), Edge(first, second))), queue)

    // Assert: neither task receives the held input, and the second reads what came after it.
    assertEquals(
      listOf(mapOf("result" to "first"), mapOf("result" to "second")),
      events.mapNotNull { it.output },
    )
    assertEquals(listOf("first start"), firstModel.connections.single().receivedTexts())
    assertEquals(
      listOf("""{"result":"first"}""", "second end"),
      secondModel.connections.single().receivedTexts(),
    )
    assertEquals(listOf("first connect", "first close", "second connect", "second close"), log)
  }

  @Test
  fun taskNodes_startedByRunNode_laterTaskStartsAfterAnEarlierOneIsCancelled() = runBlocking {
    // Arrange: the first task never finishes; the second finishes on its opening turn.
    val log = mutableListOf<String>()
    val waiterModel = LiveNodeModel("waiter", listOf(emptyList()), log = log)
    val writerModel =
      LiveNodeModel("writer", listOf(listOf(finishTask("result" to "memo"))), log = log)
    val waiter = LlmAgent(name = "waiter", model = waiterModel, mode = AgentMode.TASK)
    val writer = LlmAgent(name = "writer", model = writerModel, mode = AgentMode.TASK)
    val starter =
      node<Any?, Any?>("starter", rerunOnResume = true) { context, _ ->
        coroutineScope {
          val waiting = launch { context.runNode(waiter) }
          waiterModel.connected.await()
          // The writer starts while the cancelled waiter may still be unwinding.
          waiting.cancel()
          context.runNode(writer, nodeInput = "write")
        }
      }

    val events = runLiveWorkflow(Workflow("wf", listOf(Edge(Start, starter))), LiveRequestQueue())

    // Assert: the cancelled task gave up the run, so the next one connected and finished.
    assertEquals(
      setOf("waiter connect", "waiter close", "writer connect", "writer close"),
      log.toSet(),
    )
    assertContains(events.mapNotNull { it.output }, mapOf("result" to "memo"))
  }

  @Test
  fun taskNodes_startedByRunNodeAtOnce_secondFailsBeforeItConnects() = runBlocking {
    // Arrange: neither task can finish without input, so the first keeps the run.
    val leftModel = LiveNodeModel("left", listOf(emptyList()))
    val rightModel = LiveNodeModel("right", listOf(emptyList()))
    val left = LlmAgent(name = "left", model = leftModel, mode = AgentMode.TASK)
    val right = LlmAgent(name = "right", model = rightModel, mode = AgentMode.TASK)
    val errors = mutableListOf<Event>()

    val failure =
      assertFailsWith<IllegalStateException> {
        runLiveWorkflow(
          Workflow("wf", listOf(Edge(Start, started(left)), Edge(Start, started(right)))),
          LiveRequestQueue(),
        ) { event ->
          if (event.errorCode != null) errors += event
        }
      }

    // Assert: both tasks are named, the caller gets an error event, and only one task connected.
    val message = failure.message.orEmpty()
    assertContains(message, "left")
    assertContains(message, "right")
    assertEquals(listOf(failure.message), errors.map { it.errorMessage })
    val connections = leftModel.connections + rightModel.connections
    assertEquals(1, connections.size)
    assertTrue(connections.single().closed)
  }

  @Test
  fun chatNode_liveRun_talksUntilTheQueueCloses() = runBlocking {
    val model = LiveNodeModel("greeter", listOf(listOf(modelMessage("Hi!"), modelMessage("Bye!"))))
    val greeter = LlmAgent(name = "greeter", model = model, mode = AgentMode.CHAT)
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("hello"))

    // Act: the user answers the first reply, then hangs up after the second.
    val events =
      runLiveWorkflow(Workflow("wf", listOf(Edge(Start, greeter))), queue) { event ->
        when (event.contentText()) {
          "Hi!" -> queue.sendContent(userMessage("goodbye"))
          "Bye!" -> queue.close()
        }
      }

    assertEquals(listOf("Hi!", "Bye!"), events.filter { it.author == "greeter" }.replies())
    val connection = model.connections.single()
    assertEquals(listOf("hello", "goodbye"), connection.receivedTexts())
    assertTrue(connection.closed)
    assertEquals(emptyList(), events.mapNotNull { it.output })
  }

  @Test
  fun chatNode_liveTaskDelegation_closesItsConnectionWhileTheTaskRuns() = runBlocking {
    // Arrange: the chat delegates the booking; the task asks for a date and finishes on the answer.
    val log = mutableListOf<String>()
    val taskModel =
      LiveNodeModel(
        "booker",
        listOf(listOf(modelMessage("Which date?"), finishTask("result" to "booked Friday"))),
        log = log,
      )
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(
          listOf(modelFunctionCall("booker", mapOf("request" to "book a trip"))),
          listOf(modelMessage("Booked.")),
        ),
        log = log,
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("plan a trip"))

    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(taskModel))))),
        queue,
      ) { event ->
        when (event.contentText()) {
          "Which date?" -> queue.sendContent(userMessage("Friday"))
          "Booked." -> queue.close()
        }
      }

    // Assert: the task is the queue's only reader, and the chat resumes on a new connection.
    assertEquals(
      listOf(
        "planner connect",
        "planner close",
        "booker connect",
        "booker close",
        "planner connect",
        "planner close",
      ),
      log,
    )
    assertEquals("Friday", taskModel.connections.single().receivedTexts().last())
    // The chat's new connection does not hear the user's reply to its task.
    assertEquals(listOf("plan a trip"), chatModel.connections[1].receivedTexts())
    val answer = chatModel.connections[1].receivedResponses().single()
    assertEquals("booker", answer.name)
    assertEquals(mapOf("result" to "booked Friday"), answer.response)
    assertEquals(
      "Booked.",
      events.last { it.author == "planner" && it.content != null }.contentText(),
    )
  }

  @Test
  fun chatNode_startedByRunNode_liveTransferBesideATaskDelegation_handsOverOnceTheTaskAnswers() =
    runBlocking {
      // Arrange: in one turn, the chat delegates the booking and transfers to support.
      val log = mutableListOf<String>()
      val taskModel = LiveNodeModel("booker", listOf(listOf(finishTask("result" to "booked"))), log)
      val turn =
        modelMessage(
          Part(functionCall = FunctionCall("booker", mapOf("request" to "book a trip"))),
          Part(functionCall = FunctionCall("transfer_to_agent", mapOf("agent_name" to "support"))),
        )
      val chatModel = LiveNodeModel("planner", listOf(listOf(turn)), log)
      val supportModel = LiveNodeModel("support", listOf(listOf(modelMessage("Hi, support."))), log)
      val support = LlmAgent(name = "support", model = supportModel, description = "Helps.")
      val queue = LiveRequestQueue()
      queue.sendContent(userMessage("plan a trip"))

      val events =
        runLiveWorkflow(
          Workflow(
            "wf",
            listOf(Edge(Start, started(planner(chatModel, booker(taskModel), support)))),
          ),
          queue,
        ) { event ->
          if (event.contentText() == "Hi, support.") queue.close()
        }

      // Assert: the task runs first; then the chat hands over without reconnecting, and support
      // talks.
      assertEquals(
        listOf(
          "planner connect",
          "planner close",
          "booker connect",
          "booker close",
          "support connect",
          "support close",
        ),
        log,
      )
      val unused =
        events.flatMap { it.functionResponses() }.single { it.name == "transfer_to_agent" }
      assertEquals(
        "Hi, support.",
        events.last { it.author == "support" && it.content != null }.contentText(),
      )
    }

  @Test
  fun chatNode_liveInputSentOnTheDelegation_reachesTheTask() = runBlocking {
    // Arrange: the task asks for a date and finishes on the answer.
    val taskModel =
      LiveNodeModel(
        "booker",
        listOf(listOf(modelMessage("Which date?"), finishTask("result" to "booked Friday"))),
      )
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(
          listOf(modelFunctionCall("booker", mapOf("request" to "book a trip"))),
          listOf(modelMessage("Booked.")),
        ),
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("plan a trip"))

    // Act: the caller answers as soon as it sees the chat delegate.
    var chatClosedOnDelegation = false
    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(taskModel))))),
        queue,
      ) { event ->
        if (event.functionCalls().any { it.name == "booker" }) {
          chatClosedOnDelegation = chatModel.connections[0].closed
          queue.sendContent(userMessage("Friday"))
        }
        if (event.contentText() == "Booked.") queue.close()
      }

    // Assert: the delegation reached the caller only once the chat had closed its connection.
    assertTrue(chatClosedOnDelegation)
    assertEquals(listOf("plan a trip"), chatModel.connections[0].receivedTexts())
    assertEquals("Friday", taskModel.connections.single().receivedTexts().last())
  }

  @Test
  fun chatNode_liveTurnDelegatingTwoTasks_runsThemOneAfterTheOther() = runBlocking {
    // Arrange: one chat turn delegates two tasks, and each task asks a question before finishing.
    val log = mutableListOf<String>()
    val bookerModel =
      LiveNodeModel(
        "booker",
        listOf(listOf(modelMessage("Which date?"), finishTask("result" to "booked"))),
        log = log,
      )
    val payerModel =
      LiveNodeModel(
        "payer",
        listOf(listOf(modelMessage("Which card?"), finishTask("result" to "paid"))),
        log = log,
      )
    val twoDelegations =
      modelMessage(
        Part(functionCall = FunctionCall("booker", mapOf("request" to "book"))),
        Part(functionCall = FunctionCall("payer", mapOf("request" to "pay"))),
      )
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(listOf(twoDelegations), listOf(modelMessage("Done."))),
        log = log,
      )
    val payer =
      LlmAgent(name = "payer", model = payerModel, description = "Pays.", mode = AgentMode.TASK)
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("book and pay"))

    // Act: the caller answers each question as it arrives.
    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(bookerModel), payer)))),
        queue,
      ) { event ->
        when (event.contentText()) {
          "Which date?" -> queue.sendContent(userMessage("Friday"))
          "Which card?" -> queue.sendContent(userMessage("Visa"))
          "Done." -> queue.close()
        }
      }

    // Assert: each task reads the queue in turn and hears only its own answer.
    assertEquals(
      listOf(
        "planner connect",
        "planner close",
        "booker connect",
        "booker close",
        "payer connect",
        "payer close",
        "planner connect",
        "planner close",
      ),
      log,
    )
    assertEquals(
      listOf("""{"request":"book"}""", "Friday"),
      bookerModel.connections.single().receivedTexts(),
    )
    assertEquals(
      listOf("""{"request":"pay"}""", "Visa"),
      payerModel.connections.single().receivedTexts(),
    )
    assertEquals(
      listOf("booker", "payer"),
      chatModel.connections[1].receivedResponses().map { it.name },
    )
  }

  @Test
  fun chatNode_queueClosesDuringLiveTaskDelegation_leavesTheDelegationUnanswered() = runBlocking {
    // Arrange: the chat delegates the booking, and the task asks a question.
    val log = mutableListOf<String>()
    val taskModel = LiveNodeModel("booker", listOf(listOf(modelMessage("Which date?"))), log = log)
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(listOf(modelFunctionCall("booker", mapOf("request" to "book a trip")))),
        log = log,
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("plan a trip"))

    // Act: the user hangs up while the task waits for an answer.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(taskModel))))),
        queue,
      ) { event ->
        if (event.contentText() == "Which date?") queue.close()
      }

    // Assert: the task ends without an output, and the chat leaves the delegation unanswered.
    assertEquals(listOf("planner connect", "planner close", "booker connect", "booker close"), log)
    assertEquals(emptyList(), events.mapNotNull { it.output })
    assertEquals(emptyList(), events.flatMap { it.functionResponses() }.map { it.name })
  }

  @Test
  fun chatNode_liveTurnMixingToolAndTask_keepsTheToolAnswerOutOfTheQueue() = runBlocking {
    // Arrange: one chat turn calls a plain tool and delegates the booking, which asks a question.
    val taskModel =
      LiveNodeModel(
        "booker",
        listOf(listOf(modelMessage("Which date?"), finishTask("result" to "booked"))),
      )
    val mixedTurn =
      modelMessage(
        Part(functionCall = FunctionCall("lookup", emptyMap())),
        Part(functionCall = FunctionCall("booker", mapOf("request" to "book"))),
      )
    val chatModel =
      LiveNodeModel("planner", listOf(listOf(mixedTurn), listOf(modelMessage("Booked."))))
    val planner =
      LlmAgent(
        name = "planner",
        model = chatModel,
        subAgents = listOf(booker(taskModel)),
        tools = listOf(DummyTool("lookup", onRun = { _, _ -> mapOf("weather" to "sunny") })),
        mode = AgentMode.CHAT,
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("book"))

    // Act: the caller answers the task's question, then hangs up once the chat replies.
    val events =
      runLiveWorkflow(Workflow("wf", listOf(Edge(Start, planner))), queue) { event ->
        when (event.contentText()) {
          "Which date?" -> queue.sendContent(userMessage("Friday"))
          "Booked." -> queue.close()
        }
      }

    // Assert: the task got the answer, and only the chat's new connection got the tool's answer.
    assertEquals("Friday", taskModel.connections.single().receivedTexts().last())
    assertEquals(
      listOf("call lookup", "call booker", "answer lookup"),
      events.functionSteps("planner"),
    )
    assertEquals(emptyList(), taskModel.connections.single().receivedResponses())
    assertEquals(emptyList(), chatModel.connections[0].receivedResponses())
    assertEquals(
      listOf("lookup", "booker"),
      chatModel.connections[1].receivedResponses().map { it.name },
    )
  }

  @Test
  fun chatNode_liveTaskDelegationWithACallersHandle_onlyTheFirstSessionResumesIt() = runBlocking {
    val taskModel = LiveNodeModel("booker", listOf(listOf(finishTask("result" to "booked"))))
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(
          listOf(modelFunctionCall("booker", mapOf("request" to "book a trip"))),
          listOf(modelMessage("Booked.")),
        ),
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("plan a trip"))
    val handle = SessionResumptionConfig(handle = "h-1")

    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(taskModel))))),
        queue,
        runConfig = RunConfig(live = LiveRunConfig(sessionResumption = handle)),
      ) { event ->
        if (event.contentText() == "Booked.") queue.close()
      }

    // Assert: later sessions start fresh, so the chat's second one is sent the task's answer.
    val sessions = listOf(chatModel.requests[0], taskModel.requests.single(), chatModel.requests[1])
    assertEquals(
      listOf("h-1", null, null),
      sessions.map { it.liveConnectConfig.sessionResumption?.handle },
    )
    assertEquals("booker", chatModel.connections[1].receivedResponses().single().name)
  }

  @Test
  fun chatNodes_liveInParallel_secondFailsBeforeItConnects() = runBlocking {
    val leftModel = LiveNodeModel("left", listOf(emptyList()))
    val rightModel = LiveNodeModel("right", listOf(emptyList()))
    val left = LlmAgent(name = "left", model = leftModel, mode = AgentMode.CHAT)
    val right = LlmAgent(name = "right", model = rightModel, mode = AgentMode.CHAT)

    val failure =
      assertFailsWith<IllegalStateException> {
        runLiveWorkflow(
          Workflow("wf", listOf(Edge(Start, left), Edge(Start, right))),
          LiveRequestQueue(),
        )
      }

    assertContains(failure.message.orEmpty(), "cannot start while live node")
    assertEquals(1, (leftModel.connections + rightModel.connections).size)
  }

  @Test
  fun chatNode_liveDelegatedTaskCutOffMidSpeech_savesItsAudioAndStaysFinished() = runBlocking {
    // Arrange: the task speaks, then finishes on the user's reply before its turn completes.
    val taskModel =
      LiveNodeModel(
        "booker",
        listOf(listOf(audio(), finishTask("result" to "booked"))),
        completesTurns = false,
      )
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(
          listOf(modelFunctionCall("booker", mapOf("request" to "book"))),
          listOf(modelMessage("Booked.")),
        ),
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("book"))

    // Act: the caller answers the task by voice, then hangs up once the chat replies.
    val events =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(taskModel))))),
        queue,
        runConfig = RunConfig(live = LiveRunConfig(saveLiveBlob = true)),
      ) { event ->
        if (event.author == "booker" && event.hasAudio()) {
          queue.sendRealtime(RealtimeInput.Audio(Blob("audio/pcm", data = ByteArray(8))))
        }
        if (event.contentText() == "Booked.") queue.close()
      }

    // Assert: the task keeps its audio, and its finish stays the last event in its scope.
    assertEquals(listOf("user", "booker"), events.recordings().map { it.author })
    val taskScope = events.first { it.author == "booker" }.isolationScope
    val last = events.last { it.isolationScope == taskScope }
    assertEquals(listOf("finish_task"), last.functionResponses().map { it.name })
    assertEquals(listOf("Booked."), events.filter { it.author == "planner" }.replies())
  }

  @Test
  fun chatNode_liveTurnMixingAStreamAndATask_recordsTheStreamStopped() = runBlocking {
    val mixedTurn =
      modelMessage(
        Part(functionCall = FunctionCall("monitor", emptyMap())),
        Part(functionCall = FunctionCall("booker", mapOf("request" to "book"))),
      )
    val chatModel =
      LiveNodeModel("planner", listOf(listOf(mixedTurn), listOf(modelMessage("Booked."))))
    val taskModel = LiveNodeModel("booker", listOf(listOf(finishTask("result" to "booked"))))
    val planner =
      LlmAgent(
        name = "planner",
        model = chatModel,
        subAgents = listOf(booker(taskModel)),
        tools = listOf(DummyTool("monitor") { _, _ -> flow<String> { awaitCancellation() } }),
        mode = AgentMode.CHAT,
      )
    val sessions = InMemorySessionService()
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("book"))

    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner))),
        queue,
        sessionService = sessions,
      ) { event ->
        if (event.contentText() == "Booked.") queue.close()
      }

    val stored = checkNotNull(sessions.getSession(SessionKey("app", "user", "live"))).events
    assertContains(lastMonitorAnswer(stored), "stopped streaming")
  }

  @Test
  fun chatNode_queueClosesAfterTheTaskAnswers_doesNotReconnect() = runBlocking {
    val log = mutableListOf<String>()
    val taskModel =
      LiveNodeModel("booker", listOf(listOf(finishTask("result" to "booked"))), log = log)
    val chatModel =
      LiveNodeModel(
        "planner",
        listOf(
          listOf(modelFunctionCall("booker", mapOf("request" to "book a trip"))),
          listOf(modelMessage("Booked.")),
        ),
        log = log,
      )
    val queue = LiveRequestQueue()
    queue.sendContent(userMessage("plan a trip"))

    // Act: the user hangs up once the task has answered.
    val unused =
      runLiveWorkflow(
        Workflow("wf", listOf(Edge(Start, planner(chatModel, booker(taskModel))))),
        queue,
      ) { event ->
        if (event.author == "booker" && event.output != null) queue.close()
      }

    assertEquals(listOf("planner connect", "planner close", "booker connect", "booker close"), log)
  }
}
