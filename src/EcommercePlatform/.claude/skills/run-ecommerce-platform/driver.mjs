#!/usr/bin/env node
// driver.mjs - build, launch and drive the EcommercePlatform solution.
//
// Zero npm dependencies on purpose: it shells out to `dotnet` and `docker`,
// and talks to RabbitMQ over its management HTTP API (so a real publish ->
// bind -> consume round trip works before any C# adapter exists).
//
// Run from the unit root (src/EcommercePlatform):
//   node .claude/skills/run-ecommerce-platform/driver.mjs <command>
//
// Commands:
//   doctor            environment + broker reachability checks
//   up                start the RabbitMQ and Service Bus compose stacks
//   down              stop both compose stacks
//   build             dotnet build the solution
//   api               launch Ecom.OrderApi, smoke its HTTP surface, stop it
//   worker            launch Ecom.Inventory, assert it binds its queue, stop it
//   rabbit            full publish/bind/consume round trip + negative routing test
//   topology          dump live exchanges / queues / bindings as text
//   sb                Service Bus emulator reachability + declared entities
//   smoke             build + api + worker + rabbit + sb  (the one to run in CI)

import { spawn } from 'node:child_process';
import { createConnection } from 'node:net';
import { readFileSync, existsSync } from 'node:fs';
import { resolve, dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const SKILL_DIR = dirname(fileURLToPath(import.meta.url));
const UNIT = resolve(SKILL_DIR, '../../..');            // src/EcommercePlatform
const REPO = resolve(UNIT, '../..');                    // repo root
const PLATFORMS = join(REPO, 'MessagingPlatforms');

const SLN = join(UNIT, 'EcommercePlatform.slnx');
const API_DLL = join(UNIT, 'Ecom.OrderApi/bin/Debug/net10.0/Ecom.OrderApi.dll');
const WORKER_DLL = join(UNIT, 'Ecom.Inventory/bin/Debug/net10.0/Ecom.Inventory.dll');

const API_URL = 'http://127.0.0.1:5054';
const RABBIT_MGMT = 'http://127.0.0.1:15672';
const RABBIT_AUTH = 'Basic ' + Buffer.from('admin:admin').toString('base64');
const SB_AMQP_PORT = 5673;

const IS_WIN = process.platform === 'win32';
const ok = (m) => console.log(`  \x1b[32mPASS\x1b[0m ${m}`);
const bad = (m) => console.log(`  \x1b[31mFAIL\x1b[0m ${m}`);
const info = (m) => console.log(`  ---- ${m}`);
const head = (m) => console.log(`\n\x1b[1m== ${m}\x1b[0m`);

let FAILURES = 0;
const check = (cond, m) => (cond ? ok(m) : (FAILURES++, bad(m)), cond);

// ---------------------------------------------------------------- process ---

function sh(cmd, args, opts = {}) {
  return new Promise((res) => {
    const p = spawn(cmd, args, { cwd: UNIT, ...opts });
    let out = '', err = '';
    p.stdout?.on('data', (d) => (out += d));
    p.stderr?.on('data', (d) => (err += d));
    p.on('close', (code) => res({ code, out, err }));
    p.on('error', (e) => res({ code: -1, out, err: String(e) }));
  });
}

// Launch a long-running app and buffer its output. We run the built DLL
// directly rather than `dotnet run`: `dotnet run` spawns the app as a
// grandchild, so killing it on Windows leaves the app holding the port.
function launch(dll, extraArgs = []) {
  // ASPNETCORE_ENVIRONMENT must be set here: Properties/launchSettings.json is
  // read only by `dotnet run`, so a DLL launched directly defaults to
  // Production - and Program.cs gates MapOpenApi() behind IsDevelopment().
  //
  // cwd must be the DLL's own folder, not UNIT. Both hosts resolve their content
  // root from the working directory, so launching from anywhere else means
  // appsettings.json is never found and startup dies on the missing
  // ConnectionStrings:Ecom. DOTNET_ENVIRONMENT is the worker's equivalent of
  // ASPNETCORE_ENVIRONMENT - Host.CreateApplicationBuilder ignores the latter.
  const p = spawn('dotnet', [dll, ...extraArgs], {
    cwd: dirname(dll),
    env: {
      ...process.env,
      ASPNETCORE_ENVIRONMENT: 'Development',
      DOTNET_ENVIRONMENT: 'Development',
    },
  });
  const buf = { text: '', proc: p };
  p.stdout.on('data', (d) => (buf.text += d));
  p.stderr.on('data', (d) => (buf.text += d));
  return buf;
}

async function stop(buf) {
  if (!buf?.proc || buf.proc.killed) return;
  if (IS_WIN) await sh('taskkill', ['/pid', String(buf.proc.pid), '/T', '/F']);
  else buf.proc.kill('SIGTERM');
  await sleep(400);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(fn, timeoutMs = 30000, everyMs = 400) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    try { if (await fn()) return true; } catch { /* keep polling */ }
    await sleep(everyMs);
  }
  return false;
}

function tcpOpen(port, host = '127.0.0.1', timeoutMs = 2000) {
  return new Promise((res) => {
    const s = createConnection({ port, host });
    const done = (v) => { s.destroy(); res(v); };
    s.setTimeout(timeoutMs);
    s.on('connect', () => done(true));
    s.on('timeout', () => done(false));
    s.on('error', () => done(false));
  });
}

// ------------------------------------------------------------- rabbit api ---

async function rabbit(method, path, body) {
  // Never throw: a stopped broker must surface as a clean FAIL line, not an
  // uncaught ECONNREFUSED that kills the run before later checks report.
  let r;
  try {
    r = await fetch(`${RABBIT_MGMT}${path}`, {
      method,
      headers: { Authorization: RABBIT_AUTH, 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (e) {
    return { status: 0, json: null, text: `connection failed: ${e.cause?.code ?? e.message}` };
  }
  const text = await r.text();
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch { /* not json */ }
  return { status: r.status, json, text };
}

// -------------------------------------------------------------- commands ---

async function doctor() {
  head('Toolchain');
  const dn = await sh('dotnet', ['--version']);
  check(dn.code === 0, `dotnet SDK ${dn.out.trim()}`);
  const dk = await sh('docker', ['--version']);
  check(dk.code === 0, dk.out.trim() || 'docker missing');

  head('Containers');
  const ps = await sh('docker', ['ps', '--format', '{{.Names}}']);
  const names = ps.out.split('\n').map((s) => s.trim()).filter(Boolean);
  check(names.includes('rabbitmq'), 'container rabbitmq is up');
  check(names.includes('sb-emulator'), 'container sb-emulator is up');
  check(names.includes('sb-sqledge'), 'container sb-sqledge is up (SB emulator needs it)');

  head('Broker reachability');
  check(await tcpOpen(5672), 'RabbitMQ AMQP  127.0.0.1:5672');
  const mgmt = await rabbit('GET', '/api/overview');
  check(mgmt.status === 200, `RabbitMQ mgmt  ${RABBIT_MGMT} (admin/admin) -> HTTP ${mgmt.status}`);
  if (mgmt.json) info(`RabbitMQ ${mgmt.json.rabbitmq_version ?? '?'} / mgmt ${mgmt.json.management_version ?? '?'}`);
  check(await tcpOpen(SB_AMQP_PORT), `Service Bus emulator AMQP 127.0.0.1:${SB_AMQP_PORT}`);
  return FAILURES === 0;
}

async function up() {
  head('Starting compose stacks');
  for (const dir of ['RabbitMq', 'Azure Service Bus']) {
    const r = await sh('docker', ['compose', 'up', '-d'], { cwd: join(PLATFORMS, dir) });
    check(r.code === 0, `docker compose up -d  (MessagingPlatforms/${dir})`);
    if (r.code !== 0) info(r.err.trim().split('\n').slice(-3).join('\n       '));
  }
  info('waiting for RabbitMQ management to answer...');
  const live = await waitFor(async () => (await rabbit('GET', '/api/overview')).status === 200, 60000);
  check(live, 'RabbitMQ management API responding');
}

async function down() {
  head('Stopping compose stacks');
  for (const dir of ['RabbitMq', 'Azure Service Bus']) {
    const r = await sh('docker', ['compose', 'down'], { cwd: join(PLATFORMS, dir) });
    check(r.code === 0, `docker compose down  (MessagingPlatforms/${dir})`);
  }
}

async function build() {
  head('Build');
  const r = await sh('dotnet', ['build', SLN, '--nologo', '-v', 'q']);
  check(r.code === 0, 'dotnet build EcommercePlatform.slnx');
  if (r.code !== 0) console.log(r.out.split('\n').filter((l) => l.includes('error')).slice(0, 12).join('\n'));
  return r.code === 0;
}

async function api() {
  head('Ecom.OrderApi (HTTP)');
  if (!existsSync(API_DLL)) { check(false, `built dll missing - run "build" first: ${API_DLL}`); return; }

  // Bind explicitly: the launchSettings "http" profile is only read by
  // `dotnet run`, not by running the dll directly.
  const app = launch(API_DLL, [`--urls`, API_URL]);
  try {
    const live = await waitFor(async () => {
      const r = await fetch(`${API_URL}/weatherforecast`, { redirect: 'manual' }).catch(() => null);
      return r !== null;
    }, 40000);
    if (!check(live, `OrderApi listening on ${API_URL}`)) { info(app.text.slice(-600)); return; }

    // Program.cs calls UseHttpsRedirection(), but with only an HTTP port bound
    // the middleware logs "Failed to determine the https port for redirect"
    // and passes the request through - it does NOT 307. Verified, not assumed.
    const raw = await fetch(`${API_URL}/weatherforecast`, { redirect: 'manual' });
    info(`GET /weatherforecast -> HTTP ${raw.status}`);
    if (check(raw.status === 200, 'GET /weatherforecast returns 200 over plain HTTP')) {
      const body = await raw.json();
      check(Array.isArray(body) && body.length > 0, `payload is a non-empty array (${body.length} items)`);
      info(`sample: ${JSON.stringify(body[0])}`);
    }

    const openapi = await fetch(`${API_URL}/openapi/v1.json`).catch(() => null);
    check(openapi?.status === 200,
      `GET /openapi/v1.json -> HTTP ${openapi ? openapi.status : 'no response'} (404 here means ASPNETCORE_ENVIRONMENT was not Development)`);
  } finally {
    await stop(app);
    ok('OrderApi stopped');
  }
}

async function worker() {
  head('Ecom.Inventory (worker)');
  if (!existsSync(WORKER_DLL)) { check(false, `built dll missing - run "build" first: ${WORKER_DLL}`); return; }

  const w = launch(WORKER_DLL);
  try {
    // The template heartbeat is gone. Ecom.Inventory now subscribes to the
    // order.placed queue at startup, so the subscription is what proves it is up -
    // and it proves more than a timer did, because reaching this line means the
    // RabbitMQ connection opened and the topology declared successfully.
    const bound = await waitFor(
      async () => /Consuming inventory\.order-placed/.test(w.text), 30000);
    check(bound, 'consumer bound to queue "inventory.order-placed"');

    check(/bound to ecom\.orders on \[order\.placed\]/.test(w.text),
      'queue is bound to exchange "ecom.orders" on key "order.placed"');

    check(/Inventory consumer listening on inventory\.order-placed/.test(w.text),
      'OrderPlacedConsumer reported it is listening');

    const line = w.text.split('\n').find((l) => l.includes('Consuming inventory.order-placed'));
    if (line) info(`sample log: ${line.trim()}`);
    check(!/Unhandled exception|FATAL/i.test(w.text), 'no unhandled exception in worker output');
  } finally {
    await stop(w);
    ok('worker stopped');
  }
}

async function rabbitRoundTrip() {
  head('RabbitMQ round trip (management API)');
  const V = '%2F';                       // vhost "/" url-encoded
  const EX = 'smoke.orders';
  const Q = 'smoke.inventory';
  const KEY = 'order.placed';

  const overview = await rabbit('GET', '/api/overview');
  if (!check(overview.status === 200, 'management API reachable')) return;

  // 1. topology: topic exchange -> queue, bound on the routing key
  check((await rabbit('PUT', `/api/exchanges/${V}/${EX}`,
    { type: 'topic', durable: false, auto_delete: true })).status < 300, `declared topic exchange "${EX}"`);
  // durable:true is NOT optional on RabbitMQ 4.x - transient non-exclusive
  // queues are a deprecated feature and the broker rejects them with HTTP 400.
  check((await rabbit('PUT', `/api/queues/${V}/${Q}`,
    { durable: true, auto_delete: false })).status < 300, `declared queue "${Q}"`);
  check((await rabbit('POST', `/api/bindings/${V}/e/${EX}/q/${Q}`,
    { routing_key: KEY })).status < 300, `bound ${EX} -> ${Q} on "${KEY}"`);

  // 2. publish a message shaped like a real MessageEnvelope<OrderPlaced>
  const messageId = crypto.randomUUID();
  const envelope = {
    MessageId: messageId,
    CorrelationId: crypto.randomUUID(),
    CausationId: messageId,
    MessageType: KEY,
    OccurredAtUtc: new Date().toISOString(),
    Payload: {
      OrderId: crypto.randomUUID(),
      CustomerId: crypto.randomUUID(),
      Lines: [{ ProductId: crypto.randomUUID(), Quantity: 2 }],
      Total: 41.98,
    },
  };
  const pub = await rabbit('POST', `/api/exchanges/${V}/${EX}/publish`, {
    properties: { message_id: messageId, type: KEY, content_type: 'application/json' },
    routing_key: KEY,
    payload: JSON.stringify(envelope),
    payload_encoding: 'string',
  });
  check(pub.status === 200 && pub.json?.routed === true,
    `published "${KEY}" and broker reports routed=${pub.json?.routed}`);

  // 3. consume it back and prove it is the same message
  const got = await rabbit('POST', `/api/queues/${V}/${Q}/get`,
    { count: 5, ackmode: 'ack_requeue_false', encoding: 'auto' });
  const msgs = got.json ?? [];
  if (check(msgs.length === 1, `consumed exactly 1 message (got ${msgs.length})`)) {
    let back = null;
    try { back = JSON.parse(msgs[0].payload); } catch { /* leave null */ }
    check(back?.MessageId === messageId, 'MessageId survived the round trip (this is what dedupe keys on)');
    check(back?.Payload?.Total === 41.98, 'payload decimal survived JSON round trip');
    info(`routing_key on the way out: "${msgs[0].routing_key}"`);
  }

  // 4. negative test: a key the binding does NOT match must not be routed
  const miss = await rabbit('POST', `/api/exchanges/${V}/${EX}/publish`, {
    properties: {}, routing_key: 'order.cancelled',
    payload: '{"ignored":true}', payload_encoding: 'string',
  });
  check(miss.status === 200 && miss.json?.routed === false,
    'unbound key "order.cancelled" reports routed=false (message dropped, no error)');
  const after = await rabbit('POST', `/api/queues/${V}/${Q}/get`,
    { count: 5, ackmode: 'ack_requeue_false', encoding: 'auto' });
  check((after.json ?? []).length === 0, 'queue is empty - unmatched message never arrived');

  // 5. clean up (the exchange is auto_delete, so it goes with the binding)
  await rabbit('DELETE', `/api/queues/${V}/${Q}`);
  ok('cleaned up smoke topology');
}

// Text dump of live broker topology. This is the agent-friendly substitute for
// squinting at the management UI - and unlike the UI it needs no login.
async function topology() {
  head('RabbitMQ live topology (vhost "/")');
  const [exs, qs, bs] = await Promise.all([
    rabbit('GET', '/api/exchanges/%2F'),
    rabbit('GET', '/api/queues/%2F'),
    rabbit('GET', '/api/bindings/%2F'),
  ]);
  if (!check(exs.status === 200, 'management API reachable')) return;

  info('exchanges:');
  for (const e of exs.json ?? []) {
    if (!e.name) { info('  (AMQP default exchange, "")'); continue; }
    info(`  ${e.name}  [${e.type}]${e.durable ? ' durable' : ''}${e.auto_delete ? ' auto-delete' : ''}`);
  }

  info('queues:');
  if ((qs.json ?? []).length === 0) info('  (none)');
  for (const q of qs.json ?? []) {
    info(`  ${q.name}  ready=${q.messages_ready ?? 0} unacked=${q.messages_unacknowledged ?? 0} consumers=${q.consumers ?? 0}`);
  }

  info('bindings (source -> destination on routing key):');
  const real = (bs.json ?? []).filter((b) => b.source);
  if (real.length === 0) info('  (none - only default-exchange bindings)');
  for (const b of real) {
    info(`  ${b.source} -> ${b.destination_type[0]}:${b.destination}  key="${b.routing_key}"`);
  }
}

async function sb() {
  head('Azure Service Bus emulator');
  check(await tcpOpen(SB_AMQP_PORT), `AMQP reachable on 127.0.0.1:${SB_AMQP_PORT} (host 5673 -> container 5672)`);

  const ps = await sh('docker', ['ps', '--filter', 'name=sb-emulator', '--format', '{{.Status}}']);
  check(/Up /.test(ps.out), `sb-emulator status: ${ps.out.trim() || 'not running'}`);

  const cfgPath = join(PLATFORMS, 'Azure Service Bus', 'Config.json');
  if (!check(existsSync(cfgPath), 'Config.json present')) return;
  const cfg = JSON.parse(readFileSync(cfgPath, 'utf8'));
  for (const ns of cfg.UserConfig.Namespaces ?? []) {
    info(`namespace "${ns.Name}"`);
    for (const t of ns.Topics ?? []) {
      info(`  topic "${t.Name}"`);
      for (const s of t.Subscriptions ?? []) {
        const rule = s.Rules?.[0]?.Properties?.CorrelationFilter?.Label;
        info(`    subscription "${s.Name}"${rule ? `  filter Label == "${rule}"` : '  (no filter - receives everything)'}`);
      }
    }
  }
  info('Entities are FIXED at container start. Editing Config.json needs a compose restart.');
  info('Connection string:');
  info('  "Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;' +
       'SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"');
}

async function smoke() {
  const built = await build();
  if (!built) { head('Aborting smoke - build failed'); return; }
  await api();
  await worker();
  await rabbitRoundTrip();
  await sb();
}

// ------------------------------------------------------------------ main ---

const COMMANDS = { doctor, up, down, build, api, worker, rabbit: rabbitRoundTrip, topology, sb, smoke };

const cmd = process.argv[2] ?? 'smoke';
if (!(cmd in COMMANDS)) {
  console.error(`unknown command "${cmd}"\navailable: ${Object.keys(COMMANDS).join(', ')}`);
  process.exit(2);
}

await COMMANDS[cmd]();
console.log(FAILURES === 0 ? '\n\x1b[32mALL CHECKS PASSED\x1b[0m' : `\n\x1b[31m${FAILURES} CHECK(S) FAILED\x1b[0m`);
// Set exitCode and let the event loop drain. process.exit() here trips a
// libuv assertion on Node 24 / Windows ("!(handle->flags & UV_HANDLE_CLOSING)")
// when a spawned child's stdio pipes are still closing.
process.exitCode = FAILURES === 0 ? 0 : 1;
