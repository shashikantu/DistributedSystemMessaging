---
name: run-ecommerce-platform
description: Build, launch, smoke-test and drive the EcommercePlatform .NET solution (Ecom.OrderApi web API, Ecom.Inventory worker), its SQL Server outbox database and its RabbitMQ + Azure Service Bus emulator brokers. Use when asked to run, start, build, test, smoke, or debug the ecommerce platform, the order API, the inventory worker, the outbox or database migrations, or to inspect RabbitMQ exchanges/queues/bindings or Service Bus topics/subscriptions.
---

# Run the EcommercePlatform solution

A .NET 10 messaging playground. `Ecom.OrderApi` (Web API, producer) and
`Ecom.Inventory` (Worker, consumer) talk over a transport-neutral abstraction in
`Ecom.Messaging`. The transport adapter is implemented for **RabbitMQ**;
`Ecom.Messaging.ServiceBus` is still an empty project.

Messages leave the API through a **transactional outbox** in SQL Server, not by
publishing inline. `POST /orders` writes the order and the outbox row in one
`SqlTransaction`, and `OutboxRelay` — a hosted service in the API — drains
unsent rows to the broker afterwards. Delivery is therefore at-least-once, and
`Ecom.Inventory` deduplicates on `MessageId` through `IIdempotencyStore`.

Everything is driven by **`.claude/skills/run-ecommerce-platform/driver.mjs`**,
a zero-dependency Node script. It shells out to `dotnet` and `docker`, and
talks to RabbitMQ over its **management HTTP API** — so it can do a real
publish/bind/consume round trip independently of the C# adapter.

**All paths below are relative to `src/EcommercePlatform/` (the unit root).
Run every command from there.**

## Prerequisites

Already present on this machine — verified, not assumed:

| Tool | Version seen |
|---|---|
| .NET SDK | `10.0.303` |
| Docker | `29.1.2` |
| Node | `v24.16.0` (driver needs ≥18 for built-in `fetch`) |
| SQL Server | `15.0.2180.2` (2019 Developer Edition), default instance `MSSQLSERVER` |

No `npm install`. The driver imports only `node:` built-ins.

## Brokers

Compose files live **outside** this unit, at the repo root:

```
MessagingPlatforms/RabbitMq/compose.yaml           -> container "rabbitmq"
MessagingPlatforms/Azure Service Bus/compose.yaml  -> "sb-emulator" + "sb-sqledge"
```

| | Endpoint | Credentials |
|---|---|---|
| RabbitMQ AMQP | `localhost:5672` | `admin` / `admin` |
| RabbitMQ management UI | <http://localhost:15672> | `admin` / `admin` |
| Service Bus emulator AMQP | `localhost:5673` | see connection string below |

Service Bus emulator connection string:

```
Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Start / stop both stacks:

```bash
node .claude/skills/run-ecommerce-platform/driver.mjs up
node .claude/skills/run-ecommerce-platform/driver.mjs down
```

## Database

**Not** a container — the local SQL Server instance, database `Ecom`:

```
Server=SHASHIKANT;Database=Ecom;Integrated Security=True;TrustServerCertificate=True
```

Both apps read it from `ConnectionStrings:Ecom` in their `appsettings.json`.
Note this is unrelated to `sb-sqledge`, which exists only because the Service
Bus emulator depends on it.

Schema is owned by **`Ecom.Database`**, a DbUp migration runner. Nothing in the
apps creates or alters a table.

```bash
dotnet run --project Ecom.Database
```

It creates the database if absent, applies any `Scripts/*.sql` not yet recorded
in `dbo.SchemaVersions`, and is safe to re-run — a second run prints
`No new scripts need to be executed`.

| Table | Holds |
|---|---|
| `dbo.Orders`, `dbo.OrderLines` | the business rows |
| `dbo.Outbox` | pending and sent messages, clustered on `Sequence` for FIFO |
| `dbo.ProcessedMessages` | consumer dedupe, PK `(ConsumerName, MessageId)` |
| `dbo.SchemaVersions` | DbUp's own journal |

## Run (agent path) — this is the one to use

```bash
# everything: build + api + worker + rabbit round trip + service bus
node .claude/skills/run-ecommerce-platform/driver.mjs smoke
```

Exit code is `0` when all checks pass, `1` otherwise, so it works in CI.
Last verified run: **25 PASS, 0 FAIL, exit 0**.

Individual commands:

| Command | What it actually does |
|---|---|
| `doctor` | dotnet/docker versions, the three containers are up, TCP 5672 + 5673 open, mgmt API answers |
| `up` / `down` | `docker compose up -d` / `down` on both stacks, then waits for the mgmt API |
| `build` | `dotnet build EcommercePlatform.slnx`, prints only error lines on failure |
| `api` | launches `Ecom.OrderApi` on `http://127.0.0.1:5054`, asserts `/weatherforecast` returns a 5-item array and `/openapi/v1.json` returns 200, then kills it |
| `worker` | launches `Ecom.Inventory` and asserts it binds `inventory.order-placed` to `ecom.orders` on `order.placed`, with no unhandled exception, then kills it |
| `rabbit` | declares `smoke.orders` (topic) → `smoke.inventory`, publishes a real `MessageEnvelope<OrderPlaced>`, consumes it back, asserts the `MessageId` survived, **then publishes an unbound key and asserts it was silently dropped**, then cleans up |
| `topology` | text dump of live exchanges / queues / bindings — use this instead of the management UI |
| `sb` | emulator reachability + the topics/subscriptions/filters declared in `Config.json` |

`topology` is the fastest way to see what the brokers currently hold:

```bash
node .claude/skills/run-ecommerce-platform/driver.mjs topology
```

With both apps running it should show:

```
ecom.orders -> q:inventory.order-placed  key="order.placed"
ecom.orders.dlx -> q:ecom.orders.dead-letter  key=""
```

## Run (human path)

```bash
dotnet run --project Ecom.Database     # apply migrations first
dotnet run --project Ecom.OrderApi     # http://localhost:5054, Ctrl-C to stop
dotnet run --project Ecom.Inventory    # binds its queue and waits
```

`dotnet run` reads `Properties/launchSettings.json`, so it picks up the port
and `ASPNETCORE_ENVIRONMENT=Development` automatically. The driver does **not**
use `dotnet run` — see Gotchas.

Place an order end to end:

```bash
curl -X POST http://localhost:5054/orders -H "Content-Type: application/json" -d '{
  "customerId": "8f14e45f-ceea-467a-9575-1b1c1c1c1c1c",
  "lines": [{ "productId": "11111111-1111-1111-1111-111111111111", "quantity": 3, "unitPrice": 19.99 }]
}'
```

Returns `202` with `orderId`, `messageId`, `correlationId` and the server-computed
`total`. The API then logs `Accepted order …` and `Relayed order.placed …`, and the
worker logs `Reserving stock for order …` carrying the same correlation id.

To watch the dedupe path, set a sent row back to unsent — the same state a crash
between "broker accepted" and "row marked sent" would leave:

```sql
UPDATE dbo.Outbox SET SentAtUtc = NULL WHERE MessageId = '<id>';
```

The relay republishes the **same** `MessageId` on attempt 2, and the worker logs
`Skipping duplicate …` instead of reserving the stock twice.

RabbitMQ management UI: <http://localhost:15672> (`admin` / `admin`) — the
Exchanges and Queues tabs are worth watching while the round trip runs.

## Gotchas

Each of these cost real debugging time in this container.

- **A directly-launched app resolves `appsettings.json` from the working
  directory**, not from the binary's folder. Launching
  `Ecom.OrderApi/bin/Debug/net10.0/Ecom.OrderApi.exe` from the unit root dies
  with `ConnectionStrings:Ecom is missing from appsettings.json`. The driver's
  `launch()` sets `cwd` to `dirname(dll)` for exactly this reason.

- **The worker ignores `ASPNETCORE_ENVIRONMENT`.** `Host.CreateApplicationBuilder`
  reads `DOTNET_ENVIRONMENT`. The driver sets both.

- **RabbitMQ 4.x rejects non-durable queues.** `PUT /api/queues/%2F/<name>`
  with `{"durable": false}` returns **HTTP 400**:
  ``Feature `transient_nonexcl_queues` is deprecated.`` Always declare queues
  with `durable: true`. Exchanges are unaffected — `durable:false` +
  `auto_delete:true` works fine for them.

- **A topic exchange drops unroutable messages silently.** Both apps run
  `RabbitMqTopologyInitializer` at startup so the queue exists before the first
  publish. Without that, delivery would depend on process start order.

- **DbUp reads scripts out of the assembly, not off disk.** A `.sql` file whose
  Build Action is not **Embedded resource** is invisible: the run reports
  `Upgrade successful` having applied nothing. `Ecom.Database.csproj` globs them
  with `<EmbeddedResource Include="Scripts\*.sql" />` so new scripts are picked
  up automatically.

- **`.slnx` rejects two projects with the same name in one solution folder.**
  `Project name 'Ecom.Inventory' already exists in the 'Root' solution folder`.
  The old empty `Inventory/` and `OrderApi/` placeholder projects were deleted
  for this reason.

- **`dotnet run` is the wrong launcher for a script.** It spawns the app as a
  *grandchild* process, so killing the `dotnet run` PID on Windows leaves the
  app holding port 5054. The driver builds first and runs the DLL directly
  (`dotnet Ecom.OrderApi/bin/Debug/net10.0/Ecom.OrderApi.dll`), which is a
  single process that `taskkill /T /F` reliably ends.

- **Running the DLL directly ignores `launchSettings.json`.** That file is a
  `dotnet run` feature only. A directly-launched DLL defaults to the
  **Production** environment, and `Program.cs` gates `app.MapOpenApi()` behind
  `if (app.Environment.IsDevelopment())` — so `/openapi/v1.json` **404s**
  until you set `ASPNETCORE_ENVIRONMENT=Development`. The driver sets it and
  asserts the 200. You must also pass `--urls` explicitly.

- **`UseHttpsRedirection()` does not 307 here.** With only an HTTP port bound
  the middleware logs `warn: ...HttpsRedirectionMiddleware[3] Failed to
  determine the https port for redirect.` and passes the request through, so
  plain HTTP returns **200**, not a redirect. Don't write a test expecting 307.

- **The Service Bus emulator's entities are fixed at container start.** Topics,
  subscriptions and filters come from
  `MessagingPlatforms/Azure Service Bus/Config.json`. The emulator does **not**
  support creating entities at runtime — an `AdministrationClient` call will
  fail. Edit `Config.json`, then `docker compose down && up -d`.

- **The Service Bus emulator is on 5673, not 5672.** RabbitMQ already owns
  5672, so the compose file maps host `5673` → container `5672`. Using 5672 in
  a Service Bus connection string silently talks to RabbitMQ and fails oddly.

- **The emulator needs `sb-sqledge`.** It is a hard dependency — the emulator
  container starts but never becomes usable without the SQL Edge container.
  `doctor` checks all three containers for this reason.

- **`http://admin:admin@localhost:15672` does not auto-login.** Chrome strips
  the credentials and RabbitMQ 4.x serves its own login *form*, so a headless
  screenshot captures the login page, not the queue list. Use the `topology`
  command rather than trying to screenshot the UI.

- **Don't call `process.exit()` in the driver.** On Node 24 / Windows it trips
  `Assertion failed: !(handle->flags & UV_HANDLE_CLOSING), file src\win\async.c`
  while a spawned child's stdio pipes are still closing. The driver sets
  `process.exitCode` and lets the loop drain.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `ConnectionStrings:Ecom is missing from appsettings.json` | Launched from the wrong working directory — see the first gotcha. Run from the app's output folder, or use `dotnet run --project`. |
| `error NU1301 ... nuget.telerik.com ... 401 (Unauthorized)` | A machine-level private feed the CLI has no credentials for. Visual Studio is unaffected. Restore with `dotnet restore -s https://api.nuget.org/v3/index.json`. |
| Migration prints `Upgrade successful` but no tables exist | The `.sql` files are not **Embedded resource** — see the DbUp gotcha. |
| Migration re-runs a script you edited | It won't. DbUp journals by script name in `dbo.SchemaVersions`; scripts are append-only. Add `0004_…` rather than editing an applied file. |
| Rows pile up in `dbo.Outbox` with `SentAtUtc` NULL and a rising `AttemptCount` | The relay is failing to publish. Check the API log for `Outbox relay pass failed`; usually RabbitMQ is down or the routing key matches no binding (the publisher uses `mandatory: true`, so unroutable throws). |
| A message is consumed but nothing happens | It was already in `dbo.ProcessedMessages` for that consumer. Look for `Skipping duplicate` in the worker log. |
| `error CS0234: The type or namespace name 'Contracts' does not exist in the namespace 'Ecom'` | `Ecom.Messaging.csproj` is missing its `<ProjectReference>` to `Contracts/Ecom.Contracts.csproj`. |
| A type in `Ecom.Messaging` is invisible from an adapter project | Top-level C# types default to `internal`. The interfaces must be explicitly `public` to be implemented from another assembly. |
| `FAIL management API reachable` | RabbitMQ is down: `driver.mjs up`. If it stays down, `docker logs rabbitmq`. |
| `FAIL declared queue` with HTTP 400 | Non-durable queue — see the RabbitMQ 4.x gotcha above. |
| `GET /openapi/v1.json -> HTTP 404` | `ASPNETCORE_ENVIRONMENT` is not `Development`. |
| `build succeeded` but `api` says *built dll missing* | Run `build` before `api`; `smoke` does this for you. |
| Port 5054 already in use after an aborted run | `powershell -NoProfile -Command "(Get-NetTCPConnection -LocalPort 5054 -State Listen).OwningProcess"` then `taskkill /PID <pid> /T /F`. |
| `Get-Process dotnet` shows several processes after a build | Expected — they are MSBuild **node-reuse workers** (`MSBuild.dll /noautoresponse /nolog`), not stray apps. Check `Get-CimInstance Win32_Process -Filter "Name='dotnet.exe'"` before killing anything. |

## Project layout

```
Contracts/            Ecom.Contracts     MessageEnvelope<T>, OrderPlaced, OrderLine
Messaging/            Ecom.Messaging     IMessagePublisher, IMessageConsumer,
                                         IOutboxStore, IIdempotencyStore, OutboxMessage,
                                         OutboxRelay, OutboxEnvelopeSerializer, MessagingJson
MessaginRabbitMQ/     Ecom.Messaging.RabbitMQ     publisher, consumer, topology, options
MessagingSqlServer/   Ecom.Messaging.SqlServer    SqlOutboxStore, SqlIdempotencyStore
MessagingServiceBus/  Ecom.Messaging.ServiceBus   (empty — adapter goes here)
Ecom.Database/        Ecom.Database      DbUp runner + Scripts/*.sql
Ecom.OrderApi/        Web API, producer  POST /orders, hosts OutboxRelay
Ecom.Inventory/       Worker, consumer   OrderPlacedConsumer
```

Folder names do not all match project names: `MessaginRabbitMQ/` holds
`Ecom.Messaging.RabbitMQ` (the missing "g" is a pre-existing typo), and
`Contracts/` and `Messaging/` use short forms while the apps carry the full
`Ecom.` prefix.

`Ecom.OrderApi` still has the scaffold `WeatherForecastController` — deliberately,
because the driver's `api` check asserts against it. Remove it only together with
that check.

The messaging flow is wired end to end for RabbitMQ, and `smoke` covers the
hosts, the queue binding and a broker round trip. It does **not** yet drive
`POST /orders` through to a consumed message — that path is verified by hand
with the curl above. `Ecom.Messaging.ServiceBus` is still empty, so the claim
that the abstraction is genuinely transport-neutral is untested.
