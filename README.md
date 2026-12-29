# Restate × Effect

Write durable [Restate](https://restate.dev/) services, virtual objects, and workflows in [Effect](https://effect.website/).

In the [signup workflow](example/app.ts#L189), a user registers before the welcome email goes out. If the server restarts after Restate records the registration, the workflow resumes without inserting the user again. If the name is taken, the caller can handle `NameTaken` with `Effect.catchTag` across the network.

[Run the example](#run-the-example) · [Replay and retries](#writing-replay-safe-handlers) · [Changelog](CHANGELOG.md)

## Install

```sh
npm install @t0ster/restate-effect effect@^4.1.0 @restatedev/restate-sdk@^1.18.0 @restatedev/restate-sdk-clients@^1.18.0
```

Use Restate Server **1.8 or newer**. Earlier versions lose typed errors when returning stored results. For the Node HTTP/2 host shown in the example, also install `@effect/platform-node`.

## A typed service

Define the request, result, and expected error in `contract.ts`. Both sides import this file.

```ts
import { Effect, Schema } from "effect"
import { Restate } from "@t0ster/restate-effect"

export class NameTaken extends Schema.Error<NameTaken>("NameTaken")({
  _tag: Schema.tag("NameTaken"),
  name: Schema.String
}) {}

export const Greeter = Restate.service("Greeter", {
  greet: Restate.handler({
    input: Schema.String,
    success: Schema.String,
    error: NameTaken
  })
})
```

Implement the handler in `service.ts`. Restate encodes declared errors with the contract’s schema.

```ts
import { Effect } from "effect"
import { Greeter, NameTaken } from "./contract.ts"

export const GreeterLive = Greeter.toLayer({
  greet: name => name === "admin"
    ? Effect.fail(new NameTaken({ name }))
    : Effect.succeed(`Hello, ${name}`)
})
```

Serve `GreeterLive` with `Restate.layerHttp` on an Effect HTTP/2 server. See [server.ts](example/server.ts) for the wiring. Supply handler dependencies to the implementation Layer at startup.

Call the registered service from `client.ts`. The client decodes the error back into a `NameTaken` instance.

```ts
import { Effect } from "effect"
import { Restate } from "@t0ster/restate-effect"
import { Greeter } from "./contract.ts"

const greeting = await Effect.runPromise(
  Restate.client(Greeter).greet("admin").pipe(
    Effect.catchTag("NameTaken", e => Effect.succeed(`${e.name} is taken`)),
    Effect.provide(Restate.layerIngress({ url: "http://127.0.0.1:8080" }))
  )
)

console.log(greeting) // admin is taken
```

Inside a handler, the same client makes durable calls automatically. Omit `layerIngress` there.

## Run the example

The [photo-sharing app](example/app.ts) uses simulated user registration and email delivery. You can run it without setting up a database or email account.

Start [Restate Server](https://docs.restate.dev/develop/local_dev) on its default ports. Run these commands from the repository root with [Bun](https://bun.sh/) 1.3 or newer.

```sh
bun install --frozen-lockfile
bun run build
bun example/server.ts
```

In a second terminal, register the endpoint and run the [client](example/client.ts).

```sh
curl -fsS http://127.0.0.1:9070/deployments -H 'content-type: application/json' \
  -d '{"uri":"http://127.0.0.1:9080"}'
bun example/client.ts
```

The client deliberately exercises failures. Look for `Name taken: admin`, then `bug: RestateClientError: Signup/run failed`. The first is a declared error. The second shows how an unexpected defect looks to the caller. The demo continues and prints `ada's albums` at the end.

The example binds to loopback. For containers or remote deployments, use an address Restate can reach and configure endpoint authentication.

## Choosing a contract

| Contract | Use it for | Example |
| --- | --- | --- |
| `Restate.service` | Stateless handlers | Publish photos |
| `Restate.object` | State and exclusive writes per key | Manage a user’s albums |
| `Restate.workflow` | One run per key, with shared handlers to query progress | Track a signup |

For objects and workflows, use `Restate.client(contract).key(id)`. Inside handlers, read the key with `yield* Restate.key` and access state through `Restate.state`.

## Writing replay-safe handlers

Restate replays the handler after a suspension or retry. It reuses journaled results, so the handler must issue durable operations in the same order on replay.

| Task | Use |
| --- | --- |
| External I/O or randomness | `Restate.run(name, effect, { success, error })` |
| Read the clock or wait | `Restate.now` and `Restate.sleep` |
| Run durable operations concurrently | `Restate.all`, `Restate.raceAll`, `Restate.fork` and `Restate.join` |
| Send without waiting for a result | `yield* client.method(input, { discard: true })` returns an invocation ID for `Restate.cancel` |
| Wait for another handler | `Restate.awakeable(schema)` returns an `id` and a `promise`. Complete it with `Restate.resolveAwakeable(id, schema, value)`. |

**Use idempotency keys for external writes.** A crash between the write and the journal entry can repeat the write. Keep Restate operations outside `Restate.run` steps.

<details>
<summary>Retries, declared errors, and defects</summary>

A declared handler error ends the invocation. Within a step, `retry.while` selects which declared failures to retry. For example, allow up to three attempts for a rate-limited request.

```ts
// request is an Effect<string, RateLimited>
yield* Restate.run("request", request, {
  success: Schema.String,
  error: RateLimited,
  retry: { maxAttempts: 3, while: () => true, delay: error => error.retryAfter }
})
```

- Set service defaults with `toLayer(handlers, { runRetry: { maxAttempts: 3, initialInterval: "2 seconds" } })`. Use `handlers: { name: { runRetry } }` for one handler. A step overrides only the fields it sets. `while` and `delay` are step-only options.
- Returning `undefined` from `delay` uses the configured backoff (`initialInterval`, `exponentiationFactor`, `maxInterval`). Custom delays have no automatic jitter. You can add randomness inside `delay` because it runs within the failed attempt. Delayed retries log warnings.
- Bound retries with `maxAttempts` or `maxDuration`. An unbounded zero delay can retry forever. Restate checks duration when an attempt fails, so a delayed attempt can start after the limit.
- Exhausting retries returns the last declared failure. A thrown exception in `while` or `delay` is a defect. Exhausting retries on a defect fails the handler with a defect.
- Configure invocation retries with `retryPolicy` on `toLayer`. By default Restate retries defects and then pauses the invocation for an operator. With `onDefect: "fail"`, the invocation fails immediately and `Restate.onError` runs.

See [retry examples](test/retries.ts).

</details>

<details>
<summary>Concurrency, timeouts, and interruption</summary>

Use `Restate.raceAll([operation, Restate.map(() => null)(Restate.sleep("30 seconds"))])` for a durable timeout.

Concurrent `Effect.all` and `Effect.forkChild` over durable operations fail at runtime. `Effect.timeout` and `Effect.race` use wall-clock time and can interrupt a pending operation during replay.

After interruption, Effect finalizers run, but the durable operation can still be pending. Awaiting another durable operation before it settles causes a defect. You can still issue state writes, `Restate.resolveAwakeable`, `Restate.cancel`, and one-way sends via `Restate.fork(client.method(input, { discard: true }))`.

</details>

<details>
<summary>Cleanup across retries and cancellation</summary>

Effect finalizers such as `Effect.ensuring`, `onExit`, and `acquireRelease` run at the end of each attempt, including suspensions. Durable calls in those finalizers can cause a journal mismatch (570) when replay takes a different path.

| API | When cleanup runs |
| --- | --- |
| `Restate.ensuring(self, cleanup)` | When the wrapped work succeeds, fails for good, is interrupted, or is cancelled |
| `Restate.onError(cause => cleanup)` | On final failure or cancellation of the wrapped work |
| `Restate.addFinalizer(exit => cleanup)` | When the invocation ends for good, with its final `Exit` |

With the default `onDefect: "pause"`, `ensuring` defers cleanup after a defect. If the attempt ends, the next attempt replays the work and registers cleanup again. If the handler catches the defect, cleanup runs at invocation end. Pass `{ key }` as the third argument to run a deferred cleanup before the next `ensuring` with the same key starts its work.

Cleanup runs uninterruptibly and may use durable operations. If cleanup dies, the handler fails with a defect. Deferred cleanup retains the services from registration, but the handler’s scope has closed. Avoid resources owned by that scope. A killed invocation runs no cleanup.

See [cleanup examples](test/cleanup.ts).

</details>

## SDK access

`import * as Restate from "@t0ster/restate-effect/Restate"` exposes the same API as the named import. For unwrapped SDK features such as signals, workflow durable promises, and rejecting awakeables, use `const { ctx } = yield* Restate.Invocation` inside a handler.

## Development

```sh
bun install --frozen-lockfile
bun run check
bun run lint
bun run build
bun run test:e2e
```

End-to-end tests require Node 24+ and Docker with host networking. They exercise both Node and Bun.

[Changelog](CHANGELOG.md) · [MIT license](LICENSE)
