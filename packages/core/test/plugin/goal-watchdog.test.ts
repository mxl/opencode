import { describe, expect } from "bun:test"
import { DateTime, Deferred, Duration, Effect, Exit, Fiber, Layer, Option, Semaphore, Schema, Scope } from "effect"
import { TestClock } from "effect/testing"
import type { Plugin } from "@opencode/plugin/effect"
import type { CommandDefinition } from "@opencode/plugin/effect/command"
import { Document, Info } from "@opencode/schema/config"
import { Event } from "@opencode/schema/event"
import { Goal } from "@opencode/schema/goal"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Location } from "@opencode/core/location"
import { Project } from "@opencode/schema/project"
import { Bus } from "@opencode/core/bus"
import { Config } from "@opencode/core/config"
import { AbsolutePath } from "@opencode/core/schema"
import { GoalPlugin } from "@opencode/core/plugin/goal"
import { Session } from "@opencode/core/session"
import { SessionContext } from "@opencode/core/session/context"
import { SessionInbox } from "@opencode/core/session/inbox"
import type { SessionEvent } from "@opencode/core/session/event"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { tempLocationLayer } from "../fixture/location"
import { offlineModels } from "../fixture/models"
import { testEffect } from "../lib/effect"
import { host } from "./host"

const it = testEffect(
  AppNodeBuilder.build(LayerNode.group([Session.node, Database.node, SessionContext.node]), [
    Location.node.replace(tempLocationLayer),
    offlineModels,
  ]),
)
const sessionID = Session.ID.make("ses_goal_watchdog")
// A subagent working for the goal Session, and the subagent's own subagent.
const child = Session.ID.make("ses_goal_watchdog_child")
const grandchild = Session.ID.make("ses_goal_watchdog_grandchild")
const unrelated = Session.ID.make("ses_goal_watchdog_unrelated")
const second = Session.ID.make("ses_goal_watchdog_second")

const work = Location.Ref.make({ directory: AbsolutePath.make("/work") })
const other = Location.Ref.make({ directory: AbsolutePath.make("/other") })

type Execution = SessionEvent.Execution.Started | SessionEvent.Execution.Succeeded
type Watched =
  | Execution
  | SessionEvent.Step.Started
  | { readonly type: "config.updated" }
  | {
      readonly type: "session.moved"
      readonly location?: Location.Ref
      readonly data: { sessionID: Session.ID; location: Location.Ref }
    }

type StepAt = SessionEvent.Step.Started & { readonly location: Location.Ref }

const execution = (sessionID: Session.ID, type: Execution["type"]): Execution => ({
  id: Event.ID.create(),
  created: 0,
  durable: { aggregateID: sessionID, seq: Event.Seq.make(0), version: Event.Version.make(1) },
  type,
  data: { sessionID },
})

// SAFETY: the plugin reads only the type and Session ID of a step event.
const step = (sessionID: Session.ID) =>
  ({ type: "session.step.started", data: { sessionID } }) as unknown as SessionEvent.Step.Started

const configDocument = (experimental: unknown) =>
  new Document({ type: "document", info: Schema.decodeUnknownSync(Info)({ experimental }) })

interface InstanceOptions {
  readonly location?: Location.Ref
  readonly experimental?: unknown
  readonly seed?: Goal.State
}

/**
 * A goal plugin instance at one Location. Instances share the KV store, Sessions and goal storage like the server's
 * Locations do, and each receives only the events the Bus would route to it.
 */
const spawn = Effect.fnUntraced(function* (world: World, options: InstanceOptions = {}) {
  const location = options.location ?? work
  const listeners = new Set<(event: Event.Payload) => Effect.Effect<void>>()
  const dispatch = (payload: Event.Payload) =>
    Effect.forEach(listeners, (listener) => listener(payload), { discard: true })
  world.feeds.push(dispatch)
  const changed: unknown[] = []
  const commands: CommandDefinition[] = []
  const handlers: { get?: (input: { sessionID: string }) => Effect.Effect<Goal.State | null> } = {}
  const config = yield* Layer.buildWithScope(
    Config.testLayer(options.experimental === undefined ? [] : [configDocument(options.experimental)]),
    yield* Effect.scope,
  )
  const update = (experimental: unknown) =>
    Effect.gen(function* () {
      const service = yield* Config.Test
      yield* service.setEntries([configDocument(experimental)])
      yield* dispatch({ type: "config.updated" } as Event.Payload)
      yield* Effect.yieldNow
      yield* Effect.yieldNow
    }).pipe(Effect.provide(config))
  const session: Partial<Plugin.Context["session"]> = {
    // SAFETY: these tests drive the plugin through events and commands, not its session hooks.
    hook: (() => Effect.void) as never,
    get: (input) =>
      Effect.gen(function* () {
        const gate = world.readGates.get(input.sessionID)
        if (gate) {
          if (world.gateEntered) yield* Deferred.succeed(world.gateEntered, undefined)
          yield* Deferred.await(gate)
        }
        return world.sessions.get(input.sessionID) as Session.Info
      }),
    update: () => Effect.void,
    synthetic: () => Effect.void as never,
  }
  const context = host({
    location: new Location.Info({
      directory: location.directory,
      workspaceID: location.workspaceID,
      project: {
        id: Project.ID.global,
        directory: location.directory,
        canonical: location.directory,
      },
    }),
    session,
    storage: {
      get: (key) =>
        Effect.gen(function* () {
          const gate = world.gate
          if (gate && key.startsWith("session:")) yield* Deferred.await(gate)
          return world.stored.get(key)
        }),
      set: (key, value) =>
        Effect.gen(function* () {
          if (world.writeGate && key.startsWith("session:")) yield* Deferred.await(world.writeGate)
          if (key.startsWith("session:")) world.log.push("goal-write")
          world.stored.set(key, value)
        }),
      remove: (key) => Effect.sync(() => void world.stored.delete(key)),
      scan: (options) =>
        Effect.sync(() => ({
          entries: [...world.stored]
            .filter(([key]) => key.startsWith(options.prefix))
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([key, value]) => ({ key, value })),
        })),
    },
    rpc: Object.assign(
      () => {
        throw new Error("unused rpc.client")
      },
      {
        // SAFETY: the goal plugin registers one RPC, whose `get` handler and `changed` events these tests observe.
        register: ((_definition: unknown, registered: typeof handlers) =>
          Effect.sync(() => {
            handlers.get = registered.get
            return {
              dispose: Effect.void,
              events: { emit: (_name: string, data: unknown) => Effect.sync(() => void changed.push(data)) },
            }
          })) as never,
      },
    ),
    command: {
      list: () => Effect.die("unused command.list"),
      transform: (callback) =>
        Effect.sync(() => callback({ add: (definition) => void commands.push(definition) })) as never,
      reload: () => Effect.die("unused command.reload"),
    },
  })
  const bus = Bus.Service.of({
    listen: (listener: (event: Event.Payload) => Effect.Effect<void>) =>
      Effect.sync(() => {
        listeners.add(listener)
        return Effect.sync(() => void listeners.delete(listener))
      }),
  } as never)
  const scope = yield* Effect.scope
  yield* Effect.forkIn(
    GoalPlugin.Plugin.effect(context).pipe(
      Effect.provide(config),
      Effect.provideService(SessionInbox.Service, world.inbox as never),
      Effect.provideService(Bus.Service, bus),
    ),
    scope,
  )
  // Let the forked work stream and recovery start.
  yield* Effect.forEach(Array.from({ length: 20 }), () => Effect.yieldNow, { discard: true })
  const send = (payload: Watched) =>
    dispatch(payload as unknown as Event.Payload).pipe(
      Effect.andThen(Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, { discard: true })),
    )
  return {
    location,
    update,
    goal: (id = sessionID) =>
      Option.getOrUndefined(Schema.decodeUnknownOption(Goal.State)(world.stored.get(`session:${id}`))),
    changed,
    get: () => handlers.get?.({ sessionID }) ?? Effect.die("the goal RPC was not registered"),
    command: (text: string, id = sessionID) =>
      Effect.forEach(commands, (definition) =>
        definition.execute({ sessionID: id, prompt: { text }, delivery: "steer" }).pipe(Effect.orDie),
      ),
    emit: (sessionID: Session.ID, type: Execution["type"]) => send(execution(sessionID, type)),
    step: (sessionID: Session.ID) => send(step(sessionID)),
    stepAt: (sessionID: Session.ID, at: Location.Ref) => send({ ...step(sessionID), location: at } as StepAt),
  }
})

interface Inbox {
  readonly serialized: <A, E, R>(sessionID: Session.ID, effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>
}

interface World {
  readonly stored: Map<string, Schema.Json>
  readonly sessions: Map<string, Session.Info>
  readonly inbox: Inbox
  readonly feeds: ((event: Event.Payload) => Effect.Effect<void>)[]
  readonly log: string[]
  readonly move: (
    sessionID: Session.ID,
    location: Location.Ref,
    gates?: { readonly acquired?: Deferred.Deferred<void>; readonly hold?: Deferred.Deferred<void> },
  ) => Effect.Effect<void>
  readonly broadcast: (event: Watched) => Effect.Effect<void>
  gate: Deferred.Deferred<void> | undefined
  readonly readGates: Map<Session.ID, Deferred.Deferred<void>>
  gateEntered: Deferred.Deferred<void> | undefined
  writeGate: Deferred.Deferred<void> | undefined
}

const world = Effect.fnUntraced(function* (seed?: Goal.State) {
  const sessions = new Map<string, Session.Info>()
  const info = (id: Session.ID, location: Location.Ref, parentID?: Session.ID) =>
    // SAFETY: the plugin reads only the id, parent, title and creation time of a Session.
    ({
      id,
      parentID,
      title: "Release",
      location,
      time: { created: DateTime.makeUnsafe(0) },
    }) as unknown as Session.Info
  sessions.set(sessionID, info(sessionID, work))
  sessions.set(child, info(child, work, sessionID))
  sessions.set(grandchild, info(grandchild, work, child))
  sessions.set(unrelated, info(unrelated, work))
  sessions.set(second, info(second, work))
  const stored = new Map<string, Schema.Json>(seed ? [[`session:${sessionID}`, seed]] : [])
  const semaphores = new Map<Session.ID, Semaphore.Semaphore>()
  const serialized = <A, E, R>(id: Session.ID, effect: Effect.Effect<A, E, R>) => {
    const existing = semaphores.get(id)
    const semaphore = existing ?? Semaphore.makeUnsafe(1)
    if (!existing) semaphores.set(id, semaphore)
    return semaphore.withPermit(effect)
  }
  const feeds: ((event: Event.Payload) => Effect.Effect<void>)[] = []
  const log: string[] = []
  const broadcast = (event: Watched) =>
    Effect.forEach(feeds, (feed) => feed(event as unknown as Event.Payload), { discard: true }).pipe(
      Effect.andThen(Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, { discard: true })),
    )
  const state: World = {
    stored,
    sessions,
    feeds,
    log,
    inbox: { serialized },
    broadcast,
    move: (id, location, gates = {}) =>
      serialized(
        id,
        Effect.gen(function* () {
          if (gates.acquired) yield* Deferred.succeed(gates.acquired, undefined)
          if (gates.hold) yield* Deferred.await(gates.hold)
          const source = sessions.get(id)!.location
          sessions.set(id, { ...sessions.get(id)!, location })
          log.push("move")
          yield* broadcast({ type: "session.moved", location: source, data: { sessionID: id, location } })
        }),
      ),
    gate: undefined,
    readGates: new Map(),
    gateEntered: undefined,
    writeGate: undefined,
  }
  return state
})

describe("goal plugin waiting", () => {
  it.effect("advances the goal revision on pause and resume within one clock tick", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const plugin = yield* spawn(current)
      yield* plugin.command("Ship the release")
      const original = yield* plugin.get()
      yield* plugin.command("pause")
      const paused = yield* plugin.get()
      yield* plugin.command("resume")
      const resumed = yield* plugin.get()
      expect(paused!.updatedAt).toBeGreaterThan(original!.updatedAt)
      expect(resumed!.updatedAt).toBeGreaterThan(paused!.updatedAt)
      expect(resumed).toEqual(plugin.goal() ?? null)
    }),
  )

  it.effect("pauses a goal an earlier server process left active when the plugin starts", () =>
    Effect.gen(function* () {
      const current = yield* world({
        id: "goal-earlier",
        objective: "Ship the release",
        status: "active",
        rounds: 1,
        maxRounds: 50,
        boot: "an-earlier-process",
        updatedAt: 0,
      })
      const plugin = yield* spawn(current)

      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "The server restarted while the goal was active",
      })
    }),
  )

  it.effect("a wait left by an earlier process does not survive a restart", () =>
    Effect.gen(function* () {
      const current = yield* world({
        id: "goal-earlier",
        objective: "Ship the release",
        status: "active",
        rounds: 1,
        maxRounds: 50,
        boot: "an-earlier-process",
        updatedAt: 0,
      })
      current.stored.set(`wait:${sessionID}`, { goalID: "goal-earlier", since: 0, boot: "an-earlier-process" })
      const plugin = yield* spawn(current)

      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "The server restarted while the goal was active",
      })
      expect(current.stored.has(`wait:${sessionID}`)).toBe(false)
    }),
  )

  it.effect("pauses a goal that sits idle past the limit, and not while the Session keeps running", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      expect(plugin.goal()).toMatchObject({ status: "active" })

      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))
      // The background work reports: the Session runs again, which cancels the wait.
      yield* plugin.emit(sessionID, "session.execution.started")
      yield* TestClock.adjust(Duration.minutes(5))
      expect(plugin.goal()).toMatchObject({ status: "active" })

      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(GoalPlugin.WAIT_LIMIT)
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 30 minutes while the goal waited on background work",
      })
    }),
  )

  it.effect("keeps waiting while a descendant Session keeps running steps", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")

      // A subagent below the goal Session works past the limit; each of its steps restarts the wait.
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))
      yield* plugin.step(child)
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))
      yield* plugin.step(grandchild)
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))
      expect(plugin.goal()).toMatchObject({ status: "active" })

      // Another Session's steps say nothing about this goal's work.
      yield* plugin.step(unrelated)
      yield* TestClock.adjust(Duration.minutes(2))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 30 minutes while the goal waited on background work",
      })
    }),
  )

  it.effect("a shortened limit pauses a waiting goal once its last activity has overrun", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(10))
      expect(plugin.goal()).toMatchObject({ status: "active" })

      // The project limit now says 5 minutes, so the 10 minutes since the last activity already timed out.
      yield* plugin.update({ goal_idle_timeout: "5 minutes" })
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 5m while the goal waited on background work",
      })
    }),
  )

  it.effect("a longer or disabled limit reschedules from the last activity instead of the reload", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(20))

      // Two hours is not two hours from now: the 20 minutes already waited count against it.
      yield* plugin.update({ goal_idle_timeout: "2 hours" })
      yield* TestClock.adjust(Duration.minutes(99))
      expect(plugin.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(1))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 2h while the goal waited on background work",
      })

      // Activity while disabled still counts, so re-enabling with a short limit waits from that last step.
      yield* plugin.command("resume")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* plugin.update({ goal_idle_timeout: false })
      yield* TestClock.adjust(Duration.hours(10))
      expect(plugin.goal()).toMatchObject({ status: "active" })
      yield* plugin.step(child)
      yield* plugin.update({ goal_idle_timeout: "5 minutes" })
      expect(plugin.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(5))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 5m while the goal waited on background work",
      })
    }),
  )

  it.effect("a project limit overrides the global one even with other experimental keys", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      // Global says two hours; the project document only sets an unrelated experimental key, so global still applies.
      yield* plugin.update({ goal_idle_timeout: "2 hours" })
      yield* TestClock.adjust(Duration.hours(1))
      expect(plugin.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.hours(1))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 2h while the goal waited on background work",
      })
    }),
  )

  it.effect("steps arriving after a reload restart the wait from that activity", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(25))
      yield* plugin.update({ goal_idle_timeout: "1 hour" })
      // The subagent's next step lands the moment after the reload.
      yield* plugin.step(child)
      yield* TestClock.adjust(Duration.minutes(50))
      expect(plugin.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(10))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 1h while the goal waited on background work",
      })
    }),
  )

  it.effect("a config change invalidates every old deadline before one can pause", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const plugin = yield* spawn(current)
      yield* plugin.command("Ship the release")
      yield* plugin.command("Ship the second goal", second)
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* plugin.emit(second, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))

      // Hold the reload's storage read open. Both old 30-minute timers come due while it runs, so their expire commands
      // queue behind the reload instead of pausing the goals first.
      const gate = yield* Deferred.make<void>()
      current.gate = gate
      yield* plugin.update({ goal_idle_timeout: "1 hour" })
      yield* TestClock.adjust(Duration.minutes(2))
      yield* Deferred.succeed(gate, undefined)
      yield* Effect.yieldNow
      yield* Effect.yieldNow
      current.gate = undefined

      // The new generations count from the last activity, so the old deadlines did not pause either goal.
      expect(plugin.goal()).toMatchObject({ status: "active" })
      expect(plugin.goal(second)).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(28))
      expect(plugin.goal()).toMatchObject({ status: "active" })
      expect(plugin.goal(second)).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(1))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 1h while the goal waited on background work",
      })
      expect(plugin.goal(second)).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 1h while the goal waited on background work",
      })
    }),
  )

  it.effect("never overwrites what the user did after the loop decided", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* plugin.command("pause")

      yield* TestClock.adjust(GoalPlugin.WAIT_LIMIT)
      expect(plugin.goal()).toMatchObject({ status: "paused", reason: "Paused by the user" })
    }),
  )

  it.effect("does not resume a goal the user paused when the limit changes", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* plugin.command("pause")
      yield* plugin.update({ goal_idle_timeout: "1 hour" })
      expect(plugin.goal()).toMatchObject({ status: "paused", reason: "Paused by the user" })
    }),
  )

  it.effect("a limit change rewrites nothing about the goal itself", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      const first = plugin.goal()
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* plugin.update({ goal_idle_timeout: "1 hour" })
      expect(plugin.goal()).toEqual(first)
    }),
  )

  it.effect("a new goal keeps its own wait, not the one the old goal left behind", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))
      yield* plugin.command("A different objective")
      // The new goal's kickoff runs and ends, starting its wait from here rather than inheriting the old one.
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(2))
      expect(plugin.goal()).toMatchObject({ objective: "A different objective", status: "active" })

      // Two minutes into the new goal's wait, a 10-minute limit still has 8 minutes left.
      yield* plugin.update({ goal_idle_timeout: "10 minutes" })
      expect(plugin.goal()).toMatchObject({ objective: "A different objective", status: "active" })
      yield* TestClock.adjust(Duration.minutes(8))
      expect(plugin.goal()).toMatchObject({
        objective: "A different objective",
        status: "paused",
        reason: "Nothing ran for 10m while the goal waited on background work",
      })
    }),
  )

  it.effect("an idle move hands the wait to the destination, which applies its own limit", () =>
    Effect.gen(function* () {
      const current = yield* world()
      // The destination project disables the watchdog.
      const source = yield* spawn(current)
      const destination = yield* spawn(current, { location: other, experimental: { goal_idle_timeout: false } })
      yield* source.command("Ship the release")
      yield* source.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(20))

      // The Session moves while idle. The Bus routes the move to both Locations.
      yield* current.move(sessionID, other)

      // The source's old 30-minute timer must not pause the goal now that its project disables the watchdog.
      yield* TestClock.adjust(Duration.hours(2))
      expect(source.goal()).toMatchObject({ status: "active" })
      expect(destination.goal()).toMatchObject({ status: "active" })

      // Enabling the destination counts from the wait's last activity, not from enabling it.
      yield* destination.update({ goal_idle_timeout: "3 hours" })
      yield* TestClock.adjust(Duration.minutes(39))
      expect(destination.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(1))
      expect(destination.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 3h while the goal waited on background work",
      })
    }),
  )

  it.effect("a move to a shorter limit pauses from the last activity, not the move", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const source = yield* spawn(current)
      yield* spawn(current, { location: other, experimental: { goal_idle_timeout: "5 minutes" } })
      yield* source.command("Ship the release")
      yield* source.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(10))

      yield* current.move(sessionID, other)
      yield* TestClock.adjust(Duration.minutes(1))
      expect(source.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 5m while the goal waited on background work",
      })
    }),
  )

  it.effect("a move that commits first makes the source expiry observe the destination", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const source = yield* spawn(current)
      yield* spawn(current, { location: other, experimental: { goal_idle_timeout: false } })
      yield* source.command("Ship the release")
      yield* source.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))

      // Hold the move inside the per-Session lock before it commits its location.
      const acquired = yield* Deferred.make<void>()
      const hold = yield* Deferred.make<void>()
      const move = yield* Effect.forkScoped(current.move(sessionID, other, { acquired, hold }))
      yield* Deferred.await(acquired)
      // The old deadline is due now. The expiry waits for the move instead of reading the source owner.
      yield* TestClock.adjust(Duration.minutes(1))
      yield* Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, { discard: true })
      expect(source.goal()).toMatchObject({ status: "active" })
      yield* Deferred.succeed(hold, undefined)
      yield* Fiber.join(move)
      yield* Effect.forEach(Array.from({ length: 20 }), () => Effect.yieldNow, { discard: true })

      // The destination disables the watchdog, so the source deadline must not pause the moved goal.
      yield* TestClock.adjust(Duration.hours(1))
      expect(source.goal()).toMatchObject({ status: "active" })
    }),
  )

  it.effect("a move cannot land between the expiry owner check and its pause write", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const source = yield* spawn(current)
      yield* spawn(current, { location: other, experimental: { goal_idle_timeout: false } })
      yield* source.command("Ship the release")
      yield* source.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))
      current.log.length = 0

      // Park the expiry in its owner read while it holds the per-Session lock. A move must wait for the lock.
      const read = yield* Deferred.make<void>()
      current.readGates.set(sessionID, read)
      yield* TestClock.adjust(Duration.minutes(1))
      yield* Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, { discard: true })
      const move = yield* Effect.forkScoped(current.move(sessionID, other))
      yield* Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, { discard: true })
      expect(current.sessions.get(sessionID)?.location).toEqual(work)
      expect(source.goal()).toMatchObject({ status: "active" })

      yield* Deferred.succeed(read, undefined)
      current.readGates.delete(sessionID)
      yield* Fiber.join(move)
      yield* Effect.forEach(Array.from({ length: 20 }), () => Effect.yieldNow, { discard: true })

      // The pause was written while the Session still belonged to the source, then the move ran.
      expect(source.goal()).toMatchObject({ status: "paused" })
      expect(current.log).toEqual(["goal-write", "move"])
    }),
  )

  it.effect("recovery does not revive a wait once an execution starts", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const first = yield* Scope.make()
      const start = yield* spawn(current).pipe(Effect.provideService(Scope.Scope, first))
      yield* start.command("Ship the release")
      yield* start.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(20))
      yield* Scope.close(first, Exit.void)

      // The stale wait is recovered and then immediately superseded by a new execution start.
      const recreated = yield* spawn(current)
      yield* recreated.emit(sessionID, "session.execution.started")
      yield* recreated.step(sessionID)
      yield* TestClock.adjust(Duration.hours(1))
      expect(recreated.goal()).toMatchObject({ status: "active" })
      expect(current.stored.has(`wait:${sessionID}`)).toBe(false)

      // The execution's own end starts a fresh wait rather than restoring the old deadline.
      yield* recreated.emit(sessionID, "session.execution.succeeded")
      expect(current.stored.has(`wait:${sessionID}`)).toBe(true)
    }),
  )

  it.effect("ignores activity routed to another Location", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      yield* plugin.command("Ship the release")
      yield* plugin.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.subtract(GoalPlugin.WAIT_LIMIT, Duration.minutes(1)))

      // A step stamped for another Location must not reset this Location's wait.
      yield* plugin.stepAt(sessionID, other)
      yield* TestClock.adjust(Duration.minutes(1))
      expect(plugin.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 30 minutes while the goal waited on background work",
      })
    }),
  )

  it.effect("a move during activation is buffered and adopted after recovery", () =>
    Effect.gen(function* () {
      const current = yield* world()
      // Target goal waiting at /work, then its Location is evicted.
      const first = yield* Scope.make()
      const source = yield* spawn(current).pipe(Effect.provideService(Scope.Scope, first))
      yield* source.command("Ship the release")
      yield* source.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(20))
      yield* Scope.close(first, Exit.void)

      // A second waiting goal at /other sorts after the target: recovery skips the target, then parks on this Session.
      current.sessions.set(second, { ...current.sessions.get(second)!, location: other })
      const helperScope = yield* Scope.make()
      const helper = yield* spawn(current, { location: other }).pipe(Effect.provideService(Scope.Scope, helperScope))
      yield* helper.command("Ship the second", second)
      yield* helper.emit(second, "session.execution.succeeded")
      yield* Scope.close(helperScope, Exit.void)

      // The destination's listener is established before its recovery snapshot, which is parked on `second`.
      const entered = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      current.gateEntered = entered
      current.readGates.set(second, release)
      const destination = yield* spawn(current, { location: other })
      yield* Deferred.await(entered)

      // The move commits while activation is parked, after recovery already skipped the target. It survives only if
      // the buffering subscription was established first.
      yield* current.move(sessionID, other)
      yield* Deferred.succeed(release, undefined)
      current.readGates.delete(second)
      current.gateEntered = undefined
      yield* Effect.forEach(Array.from({ length: 20 }), () => Effect.yieldNow, { discard: true })

      // The buffered move adopted the target, so its original last activity still counts.
      yield* TestClock.adjust(Duration.minutes(9))
      expect(destination.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(1))
      expect(destination.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 30 minutes while the goal waited on background work",
      })
    }),
  )

  it.effect("a recreated Location recovers the wait from the last activity", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const first = yield* Scope.make()
      const start = yield* spawn(current).pipe(Effect.provideService(Scope.Scope, first))
      yield* start.command("Ship the release")
      yield* start.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(20))
      expect(start.goal()).toMatchObject({ status: "active" })
      // Closing the instance's scope models eviction: its timers stop, its persisted wait stays.
      yield* Scope.close(first, Exit.void)

      // A new instance at the same Location in the same process picks the wait up from its last activity.
      const recreated = yield* spawn(current)
      yield* TestClock.adjust(Duration.minutes(9))
      expect(recreated.goal()).toMatchObject({ status: "active" })
      yield* TestClock.adjust(Duration.minutes(1))
      expect(recreated.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 30 minutes while the goal waited on background work",
      })
    }),
  )

  it.effect("a recreated Location recovers a disabled wait and never resumes a paused goal", () =>
    Effect.gen(function* () {
      const current = yield* world()
      const first = yield* Scope.make()
      const start = yield* spawn(current, { experimental: { goal_idle_timeout: false } }).pipe(
        Effect.provideService(Scope.Scope, first),
      )
      yield* start.command("Ship the release")
      yield* start.emit(sessionID, "session.execution.succeeded")
      yield* TestClock.adjust(Duration.minutes(20))
      yield* Scope.close(first, Exit.void)

      // Disabled across the recreation: the wait is remembered but no timer is armed.
      const second = yield* Scope.make()
      const recreated = yield* spawn(current, { experimental: { goal_idle_timeout: false } }).pipe(
        Effect.provideService(Scope.Scope, second),
      )
      yield* TestClock.adjust(Duration.hours(10))
      expect(recreated.goal()).toMatchObject({ status: "active" })

      // Enabling counts from the original last activity, so the long wait already overran it.
      yield* recreated.update({ goal_idle_timeout: "5 minutes" })
      expect(recreated.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 5m while the goal waited on background work",
      })

      // A paused goal stays paused when the Location is recreated again with a long limit.
      yield* Scope.close(second, Exit.void)
      const paused = yield* spawn(current, { experimental: { goal_idle_timeout: "2 hours" } })
      yield* TestClock.adjust(Duration.hours(1))
      expect(paused.goal()).toMatchObject({
        status: "paused",
        reason: "Nothing ran for 5m while the goal waited on background work",
      })
    }),
  )

  it.effect("serves the goal over RPC and publishes every change", () =>
    Effect.gen(function* () {
      const plugin = yield* spawn(yield* world())
      expect(yield* plugin.get()).toBeNull()

      yield* plugin.command("Ship the release")
      yield* plugin.command("pause")
      expect(yield* plugin.get()).toMatchObject({ objective: "Ship the release", status: "paused" })
      yield* plugin.command("clear")

      expect(yield* plugin.get()).toBeNull()
      expect(plugin.changed).toMatchObject([
        { sessionID, goal: { objective: "Ship the release", status: "active" } },
        { sessionID, goal: { status: "paused", reason: "Paused by the user" } },
        { sessionID, goal: null },
      ])
    }),
  )
})
