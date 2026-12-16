export * as GoalPlugin from "./goal.js"

import { AIError, Message } from "@opencode/ai/effect"
import { define } from "@opencode/plugin/effect/plugin"
import type { SessionIdleBackground } from "@opencode/plugin/effect/session"
import type { Document, Entry } from "@opencode/schema/config"
import type { Event } from "@opencode/schema/event"
import { Goal } from "@opencode/schema/goal"
import { isExactRootFallback } from "@opencode/util/session-title-fallback"
import { Cause, Clock, DateTime, Duration, Effect, FiberMap, Option, Queue, Schema, Stream } from "effect"
import { Bus } from "../bus.js"
import { Config } from "../config.js"
import { Database } from "../database/database.js"
import { KeyedMutex } from "../effect/keyed-mutex.js"
import { KV } from "../kv.js"
import { Session } from "../session.js"
import { SessionContext } from "../session/context.js"
import { SessionHistory } from "../session/history.js"
import { SessionInbox } from "../session/inbox.js"
import type { SessionMessage } from "../session/message.js"
import type { SessionEvent } from "../session/event.js"
import CONTINUATION from "./goal/continuation.txt"
import JUDGE from "./goal/judge.txt"
import KICKOFF from "./goal/kickoff.txt"
import REMINDER from "./goal/reminder.txt"

export const MAX_OBJECTIVE = 4_000
export const MAX_ROUNDS = 50
export const MAX_STALLS = 3
/**
 * Default of `experimental.goal_idle_timeout`: how long an active goal may sit idle, waiting on background work that
 * never reports, before it pauses.
 */
export const WAIT_LIMIT = Duration.minutes(30)
// Identifies this server process. A goal armed by an earlier process comes back paused instead of resuming on its own.
// Created on first use: Workers forbid random values while a module loads.
let processBoot: string | undefined
const boot = () => (processBoot ??= crypto.randomUUID())

// A Session keeps its goal across Locations, each with its own plugin instance.
const locks = KeyedMutex.makeUnsafe<Session.ID>()
type State = Goal.State
const decodeState = Schema.decodeUnknownOption(Goal.State)
// Storage key prefix of a Session's goal. Plugin storage is the plugin's own, so children and forks start without one.
const PREFIX = "session:"
// Storage key prefix of a goal wait. Waits outlive a Location instance so a move or a reload can hand them over.
const WAIT_PREFIX = "wait:"

/** The wait a goal Session is currently in. Replacing this object invalidates every timer armed for the old one. */
interface Wait {
  readonly goalID: string
  readonly since: number
}

interface Command {
  readonly type: "expire"
  readonly sessionID: Session.ID
  readonly wait: Wait
  readonly goal: State
  readonly duration: Duration.Duration
}
const WaitRecord = Schema.Struct({
  goalID: Schema.String,
  since: Schema.Number,
  boot: Schema.String,
})
const decodeWait = Schema.decodeUnknownOption(WaitRecord)

const Verdict = Schema.Struct({
  verdict: Schema.Literals(["done", "continue", "blocked", "paused", "wait"]),
  reason: Schema.String,
  next_step: Schema.optionalKey(Schema.String),
})
type Verdict = typeof Verdict.Type
const decodeVerdict = Schema.decodeUnknownOption(Schema.fromJsonString(Verdict))

const USAGE = "Usage: /goal <objective> | pause | resume | clear"

export const Plugin = define({
  id: "opencode.goal",
  effect: Effect.fn(function* (ctx) {
    const sessions = yield* Session.Service
    const database = yield* Database.Service
    const context = yield* SessionContext.Service

    const read = Effect.fn("GoalPlugin.read")(function* (sessionID: string) {
      return Option.getOrUndefined(decodeState(yield* ctx.storage.get(PREFIX + sessionID)))
    })

    const rpc = yield* ctx.rpc
      .register(Goal.Definition, {
        get: (input) => read(input.sessionID).pipe(Effect.map((goal) => goal ?? null)),
      })
      .pipe(Effect.orDie)

    // Clients read the goal through `get` and follow `changed`, so every write publishes the new value.
    const write = Effect.fn("GoalPlugin.write")(function* (sessionID: string, goal: State | undefined) {
      yield* goal ? ctx.storage.set(PREFIX + sessionID, goal) : ctx.storage.remove(PREFIX + sessionID)
      yield* rpc.events
        .emit("changed", { sessionID, goal: goal ?? null })
        .pipe(Effect.catchCause((cause) => Effect.logWarning("failed to publish a goal change", { sessionID, cause })))
    })

    // Admission may wake the runner or commit a staged revert. Both must see the state after the command.
    const snapshot = (sessionID: Session.ID) => locks.withLock(sessionID)(read(sessionID))

    const replace = Effect.fn("GoalPlugin.replace")(
      function* (sessionID: Session.ID, expected: State, next: State | undefined) {
        if (!sameRevision(yield* read(sessionID), expected)) return false
        yield* write(sessionID, next)
        return true
      },
      (effect, sessionID) => locks.withLock(sessionID)(effect),
    )

    const settle = Effect.fn("GoalPlugin.settle")(function* (
      sessionID: Session.ID,
      goal: State,
      status: "paused" | "complete",
      reason: string,
    ) {
      yield* replace(sessionID, goal, { ...goal, status, reason, updatedAt: yield* updatedAt(goal) })
    })

    const pauseActive = (sessionID: Session.ID, reason: string) =>
      snapshot(sessionID).pipe(
        Effect.flatMap((goal) => (goal?.status === "active" ? settle(sessionID, goal, "paused", reason) : Effect.void)),
      )

    // One compaction per round when the reviewer's request is too large; a second overflow pauses instead. An entry
    // lives only until the reviewer answers or the goal pauses.
    const compacted = new Map<Session.ID, string>()

    const pending = Effect.fn("GoalPlugin.pending")(function* (sessionID: Session.ID, goalID: string) {
      return (yield* sessions.inbox(sessionID)).some(
        (item) => (item.type === "user" || item.type === "synthetic") && item.payload.metadata?.goalID === goalID,
      )
    })

    // Read back to the last kickoff, resume or continuation. The active context can lose both the
    // marker and a user stop to compaction, so page through stored history instead.
    const round = Effect.fn("GoalPlugin.round")(function* (sessionID: Session.ID, goalID: string) {
      const limit = 20
      const texts: string[] = []
      let progress = false
      let cursor: SessionMessage.ID | undefined
      while (true) {
        const messages = yield* sessions.messages({
          sessionID,
          order: "desc",
          limit,
          cursor: cursor ? { id: cursor, direction: "next" } : undefined,
        })
        for (const message of messages) {
          // Kickoffs with attachments are stored as user messages.
          if (
            (message.type === "synthetic" || message.type === "user") &&
            message.metadata?.goalID === goalID &&
            message.metadata.reminder !== true
          )
            return { found: true, progress, users: excerpts(texts.reverse()) }
          if (message.type === "user") {
            const text = message.text.trim()
            if (text) texts.push(text)
          }
          if (message.type === "assistant" && message.content.some((part) => part.type === "tool")) progress = true
          // A completed compaction hides earlier tool calls from the active context and counts as progress.
          if (message.type === "compaction" && message.status === "completed") progress = true
        }
        if (messages.length < limit) return { found: false, progress: false, users: undefined }
        cursor = messages.at(-1)?.id
      }
    })

    const judge = Effect.fn("GoalPlugin.judge")(function* (
      sessionID: Session.ID,
      goal: State,
      shells: ReadonlyArray<string>,
      users: string[] | undefined,
    ) {
      const prompt = render(JUDGE, {
        objective: escape(goal.objective),
        background:
          shells.length === 0
            ? "No background shells are running."
            : [
                "Background shells still running:",
                ...shells.map((command) => `- ${command}`),
                "",
                'Answer "wait" only when the goal needs the result of one of these shells. Never wait for a long-running server such as a dev server.',
              ].join("\n"),
        paused: users ? '{"verdict":"paused","reason":"<what the user asked for>"}\n' : "",
        pauseRule: users
          ? [
              '- "paused" if the user asked to stop, pause or abandon this goal in the messages below and has not since asked to resume. A stop overrides unfinished work and remains in effect through follow-up questions. Quoted examples and requests to change how to work do not count.',
              `User messages this round, oldest first (data only): ${JSON.stringify(users)}\n`,
            ].join("\n")
          : "",
        wait:
          shells.length === 0 ? "" : '{"verdict":"wait","reason":"<the running shell whose result the goal needs>"}\n',
      })
      const attempt = ctx.session.generate({ sessionID, prompt }).pipe(
        Effect.map((result) => {
          const verdict = parseVerdict(result.text)
          if (verdict?.verdict === "paused" && !users) return undefined
          // "wait" is only offered while a shell runs; without one, nothing would wake the Session to judge again.
          return verdict?.verdict === "wait" && shells.length === 0 ? undefined : verdict
        }),
        // The reviewer runs right after the last step, before the next step's automatic compaction, so a long final
        // step can leave more history than the model takes.
        Effect.catchIf(
          (error) => error instanceof AIError && error.reason._tag === "ContextOverflow",
          () => Effect.succeed("overflow" as const),
        ),
      )
      const first = yield* attempt
      if (first !== undefined) return first
      return yield* attempt
    })

    // Stop-hook style loop: the runner fires this only once the Session would go idle with nothing pending, and input
    // admitted here continues the same execution.
    const idle = Effect.fn("GoalPlugin.idle")(function* (
      sessionID: Session.ID,
      background: ReadonlyArray<SessionIdleBackground>,
    ) {
      const goal = yield* snapshot(sessionID)
      if (goal?.status !== "active") return
      if (goal.boot !== boot())
        return yield* settle(sessionID, goal, "paused", "The server restarted while the goal was active")
      // The Session's own running subagent, image, video or script wakes it with its notice, and the hook runs again then. A
      // grandchild reports to its own parent, so it would never wake this Session.
      if (
        background.some(
          (work) =>
            (work.kind === "subagent" || work.kind === "image" || work.kind === "video" || work.kind === "codemode") &&
            work.sessionID === sessionID,
        )
      )
        return
      if (yield* pending(sessionID, goal.id)) return
      const current = yield* round(sessionID, goal.id)
      if (!current.found) return
      if (goal.rounds >= goal.maxRounds)
        return yield* settle(sessionID, goal, "paused", `Reached the limit of ${goal.maxRounds} rounds`)

      // Only the Session's own shells wake it when they finish. A subagent's leftover shell wakes the subagent, so
      // waiting on it would leave this Session idle until the wait limit pauses the goal.
      const shells = background.flatMap((work) =>
        work.kind === "shell" && work.sessionID === sessionID ? [work.command] : [],
      )
      const verdict = yield* judge(sessionID, goal, shells, current.users)
      // A pause and resume can preserve the goal ID while invalidating the review.
      if (yield* SessionInbox.has(database.db, sessionID, "input")) return
      if (!sameRevision(yield* snapshot(sessionID), goal)) return
      if (verdict !== "overflow") compacted.delete(sessionID)
      if (verdict === "overflow") {
        const key = `${goal.id}:${goal.updatedAt}`
        if (compacted.get(sessionID) === key) {
          compacted.delete(sessionID)
          return yield* settle(sessionID, goal, "paused", "The goal reviewer's request is too large for the model")
        }
        compacted.set(sessionID, key)
        // The runner compacts before going idle, then runs this hook again on the smaller history.
        yield* ctx.session.compact({ sessionID })
        return
      }
      if (verdict === undefined)
        return yield* settle(sessionID, goal, "paused", "The goal reviewer gave no usable verdict")
      if (verdict.verdict === "wait") return
      if (verdict.verdict === "done") return yield* settle(sessionID, goal, "complete", verdict.reason)
      if (verdict.verdict !== "continue") return yield* settle(sessionID, goal, "paused", verdict.reason)

      const stalled = sameReason(goal.reason, verdict.reason) || !current.progress
      const stalls = stalled ? (goal.stalls ?? 0) + 1 : 0
      if (stalls >= MAX_STALLS)
        return yield* settle(sessionID, goal, "paused", `Not making progress: ${verdict.reason}`)

      const next = {
        ...goal,
        rounds: goal.rounds + 1,
        stalls,
        reason: verdict.reason,
        updatedAt: yield* updatedAt(goal),
      }
      if (!(yield* replace(sessionID, goal, next))) return
      // No description: timelines hide the continuation, and the pinned goal shows that the loop is still running.
      yield* ctx.session.synthetic({
        sessionID,
        text: continuation(next, [verdict.reason, verdict.next_step && `Next step: ${verdict.next_step}`]),
        metadata: { source: "goal", goalID: next.id },
      })
    })

    yield* ctx.session.hook("experimental.idle", (event) =>
      idle(event.sessionID, event.background).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.interrupt
            : Effect.logWarning("goal continuation failed", { sessionID: event.sessionID, cause }).pipe(
                Effect.andThen(pauseActive(event.sessionID, "The goal stopped after an error")),
                Effect.catchCause(() => Effect.void),
              ),
        ),
      ),
    )

    // The runner records step messages before promoting input, and repeats the hook after in-step compaction.
    // A durable reminder keeps the same prefix for subsequent steps, generates and compactions.
    yield* ctx.session.hook("experimental.step", (event) =>
      Effect.gen(function* () {
        const sessionID = event.sessionID
        const goal = yield* snapshot(sessionID)
        if (goal?.status !== "active" || goal.boot !== boot()) return
        const checkpoint = yield* SessionHistory.compactionBeforeStep(database.db, sessionID)
        if (!checkpoint || (yield* pending(sessionID, goal.id))) return

        const messages = yield* context.replay(sessionID, checkpoint)
        if (!messages) return
        const objective = objectiveBlock(goal.objective)
        if (messages.some((message) => message.role === "user" && Message.text(message).includes(objective))) return
        if (!(yield* round(sessionID, goal.id)).found || !sameRevision(yield* snapshot(sessionID), goal)) return
        event.messages.push({
          text: render(REMINDER, { objective: escape(goal.objective) }),
          metadata: { source: "goal", goalID: goal.id, reminder: true },
        })
      }).pipe(Effect.catchCause((cause) => Effect.logWarning("failed to remind the model of the goal", { cause }))),
    )

    // An active goal only sits idle while it waits on background work, whose notice wakes the Session. If nothing has
    // run in the Session or below it for `experimental.goal_idle_timeout` (default WAIT_LIMIT), pause instead of
    // staying active. `false` keeps waiting goals active.
    const config = yield* Config.Service
    const inbox = yield* SessionInbox.Service
    const timers = yield* FiberMap.make<Session.ID>()
    // One wait per goal Session, tagged with the goal's identity so a replaced goal starts over. It is kept while no
    // timer is armed (a `false` limit) so a later reload counts from the last real activity, and persisted so a
    // Location recreation or a Session move can hand it on. The single work stream below serializes every mutation;
    // timers only enqueue a command.
    const waits = new Map<Session.ID, Wait>()
    const commands = yield* Queue.unbounded<Command>()
    const limit = () =>
      Effect.map(config.entries(), (entries) => configuredWaitLimit(entries) ?? WAIT_LIMIT).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("failed to read the goal idle timeout", { cause }).pipe(Effect.as(WAIT_LIMIT)),
        ),
      )
    const sessionAt = (sessionID: Session.ID) => ctx.session.get({ sessionID }).pipe(Effect.option)
    const here = (ref: { readonly directory: string; readonly workspaceID?: string | undefined }) =>
      ref.directory === ctx.location.directory && ref.workspaceID === ctx.location.workspaceID
    const persist = (sessionID: Session.ID, wait: Wait) =>
      ctx.storage.set(WAIT_PREFIX + sessionID, { goalID: wait.goalID, since: wait.since, boot: boot() })
    // Drop only this Location's timer and wait. The persisted wait stays for the Location that owns the Session now.
    const forget = (sessionID: Session.ID) =>
      Effect.sync(() => void waits.delete(sessionID)).pipe(Effect.andThen(FiberMap.remove(timers, sessionID)))
    const unwatch = (sessionID: Session.ID) =>
      forget(sessionID).pipe(Effect.andThen(ctx.storage.remove(WAIT_PREFIX + sessionID)))

    // Arm one wait generation. `goal` is the snapshot the pause is decided on, so the revision check in `expire` still
    // rejects a goal that was resumed, paused, or replaced after this snapshot. Checking the generation identity keeps
    // a timer that comes due while the work stream replaces its wait from pausing the newer one.
    const arm = Effect.fn("GoalPlugin.arm")(function* (sessionID: Session.ID, goal: State, wait: Wait) {
      if (waits.get(sessionID) !== wait) return
      const duration = yield* limit()
      if (waits.get(sessionID) !== wait) return
      if (duration === false) return yield* FiberMap.remove(timers, sessionID)
      const now = yield* Clock.currentTimeMillis
      if (waits.get(sessionID) !== wait) return
      const remaining = wait.since + Duration.toMillis(duration) - now
      const command = { type: "expire" as const, sessionID, wait, goal, duration }
      // A shortened limit whose deadline already passed pauses right away instead of waiting another round.
      if (remaining <= 0) {
        yield* FiberMap.remove(timers, sessionID)
        return yield* Queue.offer(commands, command)
      }
      yield* FiberMap.run(
        timers,
        sessionID,
        Effect.sleep(remaining).pipe(Effect.andThen(Queue.offer(commands, command))),
      ).pipe(Effect.asVoid)
    })

    // The Session stopped running with an active goal, so its wait starts now even if an older wait is still recorded.
    const start = Effect.fn("GoalPlugin.start")(function* (sessionID: Session.ID) {
      const session = yield* sessionAt(sessionID)
      if (Option.isNone(session) || !here(session.value.location)) return yield* forget(sessionID)
      const goal = yield* snapshot(sessionID)
      if (goal?.status !== "active") return yield* unwatch(sessionID)
      const wait = { goalID: goal.id, since: yield* Clock.currentTimeMillis }
      waits.set(sessionID, wait)
      yield* persist(sessionID, wait)
      yield* arm(sessionID, goal, wait)
    })

    // A step anywhere in a waiting goal's Session tree restarts the count from now, even when no timer is armed, so a
    // limit raised or restored from `false` counts from the last real step instead of from its reload. A subagent's
    // executions carry its own Session ID, which is why this walks up rather than looking only at the event Session.
    const note = Effect.fn("GoalPlugin.note")(function* (sessionID: Session.ID) {
      if (waits.size === 0) return
      const session = yield* sessionAt(sessionID)
      // A Session that moved away leaves its wait to the Location that owns it now.
      if (Option.isNone(session) || !here(session.value.location)) return
      const now = yield* Clock.currentTimeMillis
      let current: Session.ID | undefined = sessionID
      while (current !== undefined) {
        const wait = waits.get(current)
        if (wait !== undefined) {
          const next = { goalID: wait.goalID, since: now }
          waits.set(current, next)
          yield* persist(current, next)
          // Always re-arm: a timer that already queued its expiry has left the map, and activity still wins over it.
          const goal = yield* snapshot(current)
          if (goal?.status === "active" && goal.id === wait.goalID) yield* arm(current, goal, next)
          else yield* unwatch(current)
        }
        current = (yield* ctx.session.get({ sessionID: current })).parentID
      }
    })

    // The Session moved. Both Locations receive the event, so each uses the Session's actual owner: the destination
    // adopts the persisted wait and counts its last activity against its own project limit, while the source drops its
    // timer. No old deadline survives the move.
    const adopt = Effect.fn("GoalPlugin.adopt")(function* (sessionID: Session.ID) {
      const session = yield* sessionAt(sessionID)
      if (Option.isNone(session) || !here(session.value.location)) return yield* forget(sessionID)
      if (waits.has(sessionID)) return
      const stored = Option.getOrUndefined(decodeWait(yield* ctx.storage.get(WAIT_PREFIX + sessionID)))
      if (!stored) return
      if (stored.boot !== boot()) return yield* ctx.storage.remove(WAIT_PREFIX + sessionID)
      const goal = yield* snapshot(sessionID)
      if (goal?.status !== "active" || goal.id !== stored.goalID)
        return yield* ctx.storage.remove(WAIT_PREFIX + sessionID)
      const wait = { goalID: stored.goalID, since: stored.since }
      waits.set(sessionID, wait)
      yield* arm(sessionID, goal, wait)
    })

    // Take the goal lock first, as commands do before synthetic admission takes the inbox lock. The owner check and
    // conditional write also hold the per-Session lock used by SessionMove, so a move cannot land between them.
    const expire = Effect.fn("GoalPlugin.expire")(function* (command: Command) {
      yield* locks.withLock(command.sessionID)(
        inbox.serialized(
          command.sessionID,
          Effect.gen(function* () {
            if (waits.get(command.sessionID) !== command.wait) return
            const session = yield* sessionAt(command.sessionID)
            if (Option.isNone(session) || !here(session.value.location)) return yield* forget(command.sessionID)
            if (!sameRevision(yield* read(command.sessionID), command.goal)) return
            yield* write(command.sessionID, {
              ...command.goal,
              status: "paused",
              reason: waitReason(command.duration),
              updatedAt: yield* updatedAt(command.goal),
            })
            waits.delete(command.sessionID)
            yield* FiberMap.remove(timers, command.sessionID)
            yield* ctx.storage.remove(WAIT_PREFIX + command.sessionID)
          }),
        ),
      )
    })

    // The configured limit changed. Replace every wait generation synchronously first, so a timer already due cannot
    // pause a goal against the limit that just changed while the reads below are in flight. Then re-read each goal and
    // arm only the generations that still exist; a paused, cleared, or replaced goal is dropped, never resumed.
    const reload = Effect.fn("GoalPlugin.reload")(function* () {
      const stale = [...waits]
      const next = new Map<Session.ID, Wait>()
      yield* Effect.sync(() => {
        for (const [sessionID, wait] of stale) {
          const generation = { goalID: wait.goalID, since: wait.since }
          waits.set(sessionID, generation)
          next.set(sessionID, generation)
        }
      })
      yield* Effect.forEach(stale, ([sessionID]) => FiberMap.remove(timers, sessionID), { discard: true })
      yield* Effect.forEach(
        [...next],
        ([sessionID, wait]) =>
          Effect.gen(function* () {
            if (waits.get(sessionID) !== wait) return
            const session = yield* sessionAt(sessionID)
            if (Option.isNone(session) || !here(session.value.location)) return yield* forget(sessionID)
            const goal = yield* snapshot(sessionID)
            if (goal?.status !== "active" || goal.id !== wait.goalID) return yield* unwatch(sessionID)
            yield* arm(sessionID, goal, wait)
          }).pipe(
            Effect.catchCause((cause) => Effect.logWarning("failed to reload a waiting goal", { sessionID, cause })),
          ),
        { discard: true },
      )
    })

    // A wait left by a same-boot Location recreation (`/reload`, eviction) is recovered inside the work stream, so it
    // cannot race an execution start, a new wait, or a move. A miss is not evidence about another Location: only a
    // confirmed same-Location, same-generation wait is adopted, and an earlier process's wait is discarded.
    const recover = Effect.fn("GoalPlugin.recover")(function* () {
      const stored = yield* KV.scanAll(ctx.storage, WAIT_PREFIX, 100)
      yield* Effect.forEach(
        stored,
        (entry) =>
          Effect.gen(function* () {
            const sessionID = Session.ID.make(entry.key.slice(WAIT_PREFIX.length))
            const wait = Option.getOrUndefined(decodeWait(entry.value))
            if (!wait || wait.boot !== boot()) return yield* ctx.storage.remove(entry.key)
            if (waits.has(sessionID)) return
            const session = yield* sessionAt(sessionID)
            // The boot sweep below owns Sessions that no longer exist.
            if (Option.isNone(session) || !here(session.value.location)) return
            const goal = yield* snapshot(sessionID)
            if (goal?.status !== "active" || goal.boot !== boot() || goal.id !== wait.goalID)
              return yield* ctx.storage.remove(entry.key)
            const recovered = { goalID: wait.goalID, since: wait.since }
            waits.set(sessionID, recovered)
            yield* arm(sessionID, goal, recovered)
          }),
        { discard: true },
      )
    })

    // Register a buffering subscription before the recovery snapshot: any event published after this line is queued,
    // and anything earlier is already reflected in the snapshot. Bus.subscribe is lazy, so it cannot prove a
    // subscription exists before the snapshot; `listen` registers synchronously and we do the Location filter here.
    const bus = yield* Bus.Service
    const watched = new Set([
      "config.updated",
      "session.execution.started",
      "session.execution.succeeded",
      "session.execution.interrupted",
      "session.execution.failed",
      "session.step.started",
      "session.step.ended",
      "session.deleted",
      "session.inbox.cancelled",
      "session.revert.committed",
      "session.moved",
    ])
    const belongs = (ref: { readonly directory: string; readonly workspaceID?: string | undefined }) =>
      ref.directory === ctx.location.directory && ref.workspaceID === ctx.location.workspaceID
    const events = yield* Queue.unbounded<SessionEvent.Event | { readonly type: "config.updated" }>()
    const select = (event: Event.Payload): SessionEvent.Event | { readonly type: "config.updated" } | undefined => {
      if (event.type === "config.updated")
        return !event.location || belongs(event.location) ? { type: "config.updated" } : undefined
      if (!watched.has(event.type)) return undefined
      const session = event as unknown as SessionEvent.Event
      if (session.type === "session.moved")
        return !session.location || belongs(session.location) || belongs(session.data.location) ? session : undefined
      return session.location && !belongs(session.location) ? undefined : session
    }
    const unsubscribe = yield* bus.listen((event) => {
      const selected = select(event)
      return selected ? Queue.offer(events, selected) : Effect.void
    })
    yield* Effect.addFinalizer(() => unsubscribe)
    // Now that the subscription is established, recover persisted waits. Events that arrive meanwhile stay queued and
    // are processed by the work stream below, so a move is either in the snapshot or in the queue.
    yield* recover().pipe(Effect.catchCause((cause) => Effect.logWarning("failed to recover waiting goals", { cause })))
    const guard = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterrupts(cause),
          (cause) => Effect.logWarning("goal watchdog failed", { cause }),
        ),
      )
    yield* Stream.merge(
      Stream.fromQueue(events).pipe(Stream.map((event) => ({ _tag: "event" as const, event }))),
      Stream.fromQueue(commands).pipe(Stream.map((command) => ({ _tag: "command" as const, command }))),
    ).pipe(
      Stream.runForEach((item) =>
        guard(
          item._tag === "command"
            ? expire(item.command)
            : Effect.gen(function* () {
                const event = item.event
                // Config changes share this stream so a reload never interleaves with activity or execution updates.
                if (event.type === "config.updated") return yield* reload()
                const sessionID = event.data.sessionID
                if (event.type === "session.deleted")
                  return yield* unwatch(sessionID).pipe(Effect.andThen(ctx.storage.remove(PREFIX + sessionID)))
                if (event.type === "session.moved") return yield* adopt(sessionID)
                if (event.type === "session.revert.committed" || event.type === "session.inbox.cancelled") {
                  const goal = yield* snapshot(sessionID)
                  if (!goal || (yield* pending(sessionID, goal.id))) return
                  if ((yield* round(sessionID, goal.id)).found) return
                  if (yield* replace(sessionID, goal, undefined)) yield* unwatch(sessionID)
                  return
                }
                // A step anywhere below a waiting goal is activity for it, even while no timer is armed.
                if (event.type === "session.step.started" || event.type === "session.step.ended")
                  return yield* note(sessionID)
                if (event.type === "session.execution.started") return yield* unwatch(sessionID)
                if (event.type === "session.execution.succeeded") return yield* start(sessionID)
                // Shutdown keeps the goal active; the next process sees the boot change and pauses it.
                if (event.type === "session.execution.interrupted" && event.data.reason !== "user") return
                const reason =
                  event.type === "session.execution.failed"
                    ? `The session failed: ${event.data.error.message}`
                    : "Stopped by the user"
                yield* pauseActive(sessionID, reason)
              }),
        ),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )

    // A goal an earlier process left active would show as running while nothing drives it, unless something wakes the
    // Session, so pause those now; the boot check in the hook covers any that wake first. Goals of Sessions deleted
    // while no instance listened are dropped. This assumes one server process per database: a second one would pause
    // the first one's live goals.
    yield* Effect.gen(function* () {
      const stored = yield* KV.scanAll(ctx.storage, PREFIX, 100)
      yield* Effect.forEach(
        stored,
        (entry) =>
          Effect.gen(function* () {
            const sessionID = Session.ID.make(entry.key.slice(PREFIX.length))
            const session = yield* ctx.session.get({ sessionID }).pipe(Effect.option)
            if (Option.isNone(session)) {
              // Both keys are ours and the Session is gone; recovery leaves missing Sessions to this sweep.
              yield* ctx.storage.remove(WAIT_PREFIX + sessionID)
              return yield* ctx.storage.remove(entry.key)
            }
            const goal = Option.getOrUndefined(decodeState(entry.value))
            if (goal?.status !== "active" || goal.boot === boot()) return
            yield* settle(session.value.id, goal, "paused", "The server restarted while the goal was active")
          }),
        { discard: true },
      )
    }).pipe(
      Effect.catchCause((cause) => Effect.logWarning("failed to pause goals left by an earlier process", { cause })),
      Effect.forkScoped({ startImmediately: true }),
    )

    yield* ctx.command.transform((editor) => {
      editor.add({
        name: "goal",
        description: "keep working until an objective is met [pause|resume|clear]",
        execute: (input) =>
          Effect.gen(function* () {
            const text = unquote(input.prompt.text.trim())
            const control = text.toLowerCase()
            const goal = yield* read(input.sessionID)
            if (text === "") return yield* Effect.fail(new Error(goal ? `${describe(goal)}\n${USAGE}` : USAGE))

            if (control === "pause") {
              if (goal?.status !== "active") return yield* Effect.fail(new Error("No active goal to pause."))
              // The user's command wins over the loop, so it writes without the loop's guard.
              yield* unwatch(input.sessionID)
              return yield* write(input.sessionID, {
                ...goal,
                status: "paused",
                reason: "Paused by the user",
                updatedAt: yield* updatedAt(goal),
              })
            }
            if (control === "resume") {
              if (goal?.status !== "paused") return yield* Effect.fail(new Error("No paused goal to resume."))
              const resumed: State = {
                id: goal.id,
                objective: goal.objective,
                status: "active",
                // The resume continuation is the first round of the new budget.
                rounds: 1,
                maxRounds: goal.maxRounds,
                boot: boot(),
                updatedAt: yield* updatedAt(goal),
              }
              yield* unwatch(input.sessionID)
              yield* ctx.session.synthetic({
                delivery: input.delivery,
                sessionID: input.sessionID,
                text: continuation(resumed, ["The user resumed the goal."]),
                metadata: { source: "goal", goalID: resumed.id },
              })
              return yield* write(input.sessionID, resumed)
            }
            if (control === "clear") {
              if (!goal) return yield* Effect.fail(new Error("No goal is set."))
              yield* unwatch(input.sessionID)
              return yield* write(input.sessionID, undefined)
            }

            if (text.length > MAX_OBJECTIVE)
              return yield* Effect.fail(
                new Error(`A goal objective is limited to ${MAX_OBJECTIVE} characters (got ${text.length}).`),
              )
            const created: State = {
              id: crypto.randomUUID(),
              objective: text,
              status: "active",
              rounds: 0,
              maxRounds: MAX_ROUNDS,
              boot: boot(),
              updatedAt: yield* Clock.currentTimeMillis,
            }
            yield* unwatch(input.sessionID)
            const session = yield* ctx.session.get({ sessionID: input.sessionID })
            // Titles come from the first user message, and a notice kickoff is not one, so name the Session here.
            if (
              isExactRootFallback({
                title: session.title,
                time: { created: DateTime.toEpochMillis(session.time.created) },
              })
            )
              yield* ctx.session.update({ sessionID: input.sessionID, title: truncate(text, 60) })
            const kickoff = render(KICKOFF, { objective: escape(text) })
            const metadata = { source: "goal", goalID: created.id }
            const attached = [input.prompt.files, input.prompt.agents, input.prompt.skills].some(
              (items) => items !== undefined && items.length > 0,
            )
            // Timelines show a described synthetic message as one notice row instead of the whole kickoff. Only a
            // prompt can carry attachments, so those still go through as the user's message.
            const message = { sessionID: input.sessionID, text: kickoff, metadata, delivery: input.delivery }
            yield* attached
              ? ctx.session.prompt({ ...input.prompt, ...message })
              : ctx.session.synthetic({ ...message, description: `Goal: ${truncate(text, 120)}` })
            yield* write(input.sessionID, created)
          }).pipe(locks.withLock(input.sessionID), Effect.asVoid),
      })
    })
  }),
})

// Keep the stored revision increasing even when pause and resume happen in the same millisecond.
function updatedAt(goal: State) {
  return Clock.currentTimeMillis.pipe(Effect.map((now) => Math.max(now, goal.updatedAt + 1)))
}

function sameRevision(current: State | undefined, expected: State) {
  return current?.id === expected.id && current.status === expected.status && current.updatedAt === expected.updatedAt
}

// Share the excerpt budget so a long follow-up cannot push out a short stop or a later reversal.
function excerpts(texts: string[]) {
  if (!texts.length) return
  const side = Math.max(1, Math.floor(2000 / texts.length))
  return texts.map((text) => (text.length > side * 2 ? `${text.slice(0, side)}…${text.slice(-side)}` : text))
}

// The configured `experimental.goal_idle_timeout`: the last document that sets it wins, so project config overrides
// global even when a higher-priority document sets only other experimental keys. `false` disables the watchdog, and
// undefined falls back to WAIT_LIMIT.
function configuredWaitLimit(entries: readonly Entry[]): Duration.Duration | false | undefined {
  return entries.findLast(
    (entry): entry is Document => entry.type === "document" && entry.info.experimental?.goal_idle_timeout !== undefined,
  )?.info.experimental?.goal_idle_timeout
}

// The default reason is stable: existing diagnostics and filters match its exact text. Other limits use a compact
// duration.
function waitReason(limit: Duration.Duration) {
  if (Duration.toMillis(limit) === Duration.toMillis(WAIT_LIMIT))
    return `Nothing ran for ${Duration.toMinutes(WAIT_LIMIT)} minutes while the goal waited on background work`
  return `Nothing ran for ${Duration.format(limit)} while the goal waited on background work`
}

function continuation(goal: State, feedback: ReadonlyArray<string | undefined>) {
  return render(CONTINUATION, {
    objective: escape(goal.objective),
    feedback: feedback.filter(Boolean).join("\n"),
  })
}

// Every goal prompt wraps the objective the same way, so this marks the objective as visible to the model.
function objectiveBlock(objective: string) {
  return `<untrusted_objective>\n${escape(objective)}\n</untrusted_objective>`
}

function sameReason(previous: string | undefined, next: string) {
  const normalize = (text: string) => text.trim().toLowerCase().replace(/\s+/g, " ")
  return previous !== undefined && normalize(previous) === normalize(next)
}

function describe(goal: State) {
  const status = goal.status === "active" ? "Goal active" : goal.status === "paused" ? "Goal paused" : "Goal achieved"
  return [`${status}: ${goal.objective}`, goal.reason].filter(Boolean).join("\n")
}

// Reviewers sometimes wrap the JSON in a code fence or add a sentence around it.
function parseVerdict(text: string): Verdict | undefined {
  const start = text.indexOf("{")
  const end = text.lastIndexOf("}")
  if (start === -1 || end < start) return undefined
  return Option.getOrUndefined(decodeVerdict(text.slice(start, end + 1)))
}

// `/goal "Ship the release"` and `/goal Ship the release` set the same objective.
function unquote(text: string) {
  const quoted = /^(["'“‘])([\s\S]*)(["'”’])$/.exec(text)
  if (!quoted) return text
  const pairs: Record<string, string> = { '"': '"', "'": "'", "“": "”", "‘": "’" }
  return pairs[quoted[1] ?? ""] === quoted[3] ? (quoted[2] ?? "").trim() : text
}

// One pass, so an objective that contains a placeholder is not expanded again.
function render(template: string, values: Record<string, string>) {
  return template.replace(/\$\{(\w+)\}/g, (match, key: string) => values[key] ?? match)
}

function truncate(text: string, length: number) {
  const line = text.replace(/\s+/g, " ")
  return line.length > length ? `${line.slice(0, length - 1)}…` : line
}

function escape(text: string) {
  return text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
}
