import test from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { spawn, type ChildProcess } from "node:child_process";

import activate from "../extensions/ntfy-events.ts";

// --------------------------------------------------------------------- stubs

interface FetchCall {
	url: string;
	headers: Record<string, string>;
}

interface FetchStub {
	calls: FetchCall[];
	push: (line: string) => void;
	/** Close every open stream as a server would (reader sees `done`). */
	end: () => void;
}

interface StubStream {
	controller: ReadableStreamDefaultController<Uint8Array>;
	closed: boolean;
}

/**
 * A fetch that answers with an endless ndjson stream, so the extension's reader
 * loop behaves exactly as it does against a real ntfy server. Aborting the
 * signal errors that call's stream, which is how the extension's own recycler,
 * watchdog and shutdown stop it; `end()` closes it the way a server restart would.
 */
function stubFetch(lines: string[] = [], status: number | (() => number) = 200): FetchStub {
	const calls: FetchCall[] = [];
	const streams: StubStream[] = [];
	const enc = new TextEncoder();
	globalThis.fetch = (async (input: unknown, init?: { headers?: Record<string, string>; signal?: AbortSignal }) => {
		calls.push({ url: String(input), headers: init?.headers ?? {} });
		// A getter, so a test can break the server after a healthy connection.
		const code = typeof status === "function" ? status() : status;
		if (code >= 400) {
			return { ok: false, status: code, statusText: "stub", body: null } as unknown as Response;
		}
		let own: StubStream | null = null;
		const body = new ReadableStream<Uint8Array>({
			start(c) {
				own = { controller: c, closed: false };
				streams.push(own);
				for (const line of lines) c.enqueue(enc.encode(line + "\n"));
			},
		});
		init?.signal?.addEventListener("abort", () => {
			const s = own;
			if (!s || s.closed) return;
			s.closed = true;
			try {
				s.controller.error(new Error("aborted"));
			} catch {
				/* already closed */
			}
		});
		return { ok: true, status: 200, statusText: "OK", body } as unknown as Response;
	}) as typeof fetch;
	const push = (line: string) => {
		for (const s of streams) {
			if (s.closed) continue;
			try {
				s.controller.enqueue(enc.encode(line + "\n"));
			} catch {
				s.closed = true;
			}
		}
	};
	const end = () => {
		for (const s of streams) {
			if (s.closed) continue;
			s.closed = true;
			try {
				s.controller.close();
			} catch {
				/* already closed */
			}
		}
	};
	return { calls, push, end };
}

function stubPi() {
	const handlers = new Map<string, (event?: unknown, ctx?: unknown) => unknown>();
	const commands = new Map<string, { handler: (args: string, ctx: unknown) => Promise<void> }>();
	const sent: { text: string; options: unknown }[] = [];
	const pi = {
		on(name: string, fn: (event?: unknown, ctx?: unknown) => unknown) {
			handlers.set(name, fn);
		},
		registerCommand(name: string, def: { handler: (args: string, ctx: unknown) => Promise<void> }) {
			commands.set(name, def);
		},
		sendUserMessage(text: string, options: unknown) {
			sent.push({ text, options });
		},
		getSessionName: () => "test-session",
	};
	return { pi, handlers, commands, sent };
}

function stubCtx(cwd: string, hasUI = true) {
	const statuses: string[] = [];
	const notices: { message: string; level: string }[] = [];
	const ctx = {
		cwd,
		hasUI,
		ui: {
			setStatus(_id: string, line: string) {
				statuses.push(line);
			},
			notify(message: string, level?: string) {
				notices.push({ message, level: level ?? "info" });
			},
		},
	};
	return { ctx, statuses, notices };
}

/** A throwaway working directory, optionally holding a .ntfy-events.json. */
function workspace(config?: unknown): string {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pi-ntfy-events-"));
	if (config !== undefined) {
		const body = typeof config === "string" ? config : JSON.stringify(config, null, 2);
		fs.writeFileSync(path.join(dir, ".ntfy-events.json"), body);
	}
	return dir;
}

const CONFIG = {
	servers: [{ url: "http://ntfy.test", topics: ["pi", "tracer"] }],
	debounceSeconds: 0,
	ignoreTitlePrefix: ["plan:"],
};

async function settle(ms = 30) {
	await new Promise((r) => setTimeout(r, ms));
}

async function waitFor(what: () => boolean, timeoutMs = 2_000) {
	const started = Date.now();
	while (!what()) {
		if (Date.now() - started > timeoutMs) throw new Error("timed out waiting for condition");
		await settle(5);
	}
}

/** Run one session_start/session_shutdown cycle and always stop the engine. */
/** Sessions still running, so a failed assertion cannot leave one subscribed. */
const running: (() => Promise<void>)[] = [];

test.afterEach(async () => {
	for (const stop of running.splice(0)) await stop();
});

async function session(dir: string, opts: { hasUI?: boolean } = {}) {
	const { pi, handlers, commands, sent } = stubPi();
	activate(pi as never);
	const { ctx, statuses, notices } = stubCtx(dir, opts.hasUI ?? true);
	await handlers.get("session_start")!({}, ctx);
	const stop = async () => {
		await handlers.get("session_shutdown")!({}, ctx);
	};
	running.push(stop);
	return { ctx, commands, sent, statuses, notices, stop };
}

function cleanEnv(t: { after: (fn: () => void) => void }) {
	const before = { ...process.env };
	const beforeFetch = globalThis.fetch;
	t.after(() => {
		process.env = before;
		globalThis.fetch = beforeFetch;
		delete process.env.NTFY_EVENTS;
		delete process.env.NTFY_EVENTS_CONFIG;
	});
}

// --------------------------------------------------------------------- tests

test("no .ntfy-events.json means complete silence", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace();
	const s = await session(dir);
	await settle();

	assert.equal(net.calls.length, 0, "must not open a stream");
	assert.equal(s.statuses.length, 0, "must not draw a status line");
	assert.deepEqual(s.notices, [], "must not notify");
	assert.equal(fs.existsSync(path.join(dir, "state")), false, "must not create a state directory");
	await s.stop();
});

test("a present file subscribes to its topics", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace(CONFIG);
	const s = await session(dir);
	await waitFor(() => s.statuses.some((line) => line.includes("●")));

	assert.equal(net.calls.length, 1);
	// No cursor yet, so the first stream replays the cold-start window instead of
	// subscribing live-only and dropping whatever the server already caches.
	assert.equal(net.calls[0].url, "http://ntfy.test/pi,tracer/json?since=30m");
	assert.match(net.calls[0].headers["User-Agent"], /^pi-ntfy-events\//);
	assert.ok(s.notices.some((n) => n.message.includes("2 topic(s)")));
	await s.stop();
});

test("NTFY_EVENTS=off wins over a config file", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	process.env.NTFY_EVENTS = "off";
	const s = await session(workspace(CONFIG));
	await settle();

	assert.equal(net.calls.length, 0);
	assert.deepEqual(s.notices, []);
	await s.stop();
});

test("a headless process stays idle unless the config opts in", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const idle = await session(workspace(CONFIG), { hasUI: false });
	await settle();
	assert.equal(net.calls.length, 0, "pi -p must not subscribe by default");
	await idle.stop();

	const asked = await session(workspace({ ...CONFIG, headless: true }), { hasUI: false });
	await waitFor(() => net.calls.length === 1);
	await asked.stop();
});

test("a broken file warns instead of failing silently", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const s = await session(workspace("{ not json"));
	await settle();

	assert.equal(net.calls.length, 0);
	assert.equal(s.notices.length, 1);
	assert.match(s.notices[0].message, /not valid JSON/);
	assert.equal(s.notices[0].level, "warning");
	await s.stop();
});

test("a batch arrives as one user message and ignored titles are only recorded", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace({ ...CONFIG, ignoreTitlePrefix: ["plan:", "Approve?"] });
	const s = await session(dir);
	await waitFor(() => net.calls.length === 1);
	net.push(JSON.stringify({ event: "message", id: "a1", topic: "pi", time: 1700000000, title: "plan: x", message: "ignore me" }));
	net.push(JSON.stringify({ event: "message", id: "a2", topic: "pi", time: 1700000001, title: "Approve?", message: "approve?" }));
	net.push(JSON.stringify({ event: "message", id: "a3", topic: "tracer", time: 1700000002, title: "", message: "app down" }));
	await waitFor(() => s.sent.length === 1);

	const text = s.sent[0].text;
	assert.match(text, /^ntfy: 1 notification\(s\) from tracer for session test-session\./);
	assert.ok(text.includes("app down"));
	assert.equal(text.includes("ignore me"), false);
	assert.equal(text.includes("approve?"), false);
	assert.match(text, /<ntfy topic="tracer" id="a3"/);
	assert.equal((s.sent[0].options as { deliverAs: string }).deliverAs, "followUp");

	// Ignored events still advance the ledger, or a restart would replay them.
	const ledger = fs.readFileSync(path.join(dir, "state/ntfy-seen.jsonl"), "utf8");
	for (const id of ["a1", "a2", "a3"]) assert.ok(ledger.includes(`"${id}"`), `${id} recorded`);
	const cursor = JSON.parse(fs.readFileSync(path.join(dir, "state/ntfy-cursor.json"), "utf8"));
	assert.equal(cursor["ntfy.test__pi-tracer"].since, "a3");
	await s.stop();
});

test("the cursor is reused on the next session", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace(CONFIG);
	const first = await session(dir);
	await waitFor(() => net.calls.length === 1);
	net.push(JSON.stringify({ event: "message", id: "b1", topic: "pi", time: 1700000000, message: "hi" }));
	await waitFor(() => first.sent.length === 1);
	await first.stop();

	const second = await session(dir);
	await waitFor(() => net.calls.length === 2);
	assert.match(net.calls[1].url, /\/json\?since=b1$/);
	await second.stop();
});

test("a configured ignore list replaces the defaults rather than adding to them", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const s = await session(workspace(CONFIG)); // ignores only "plan:"
	await waitFor(() => net.calls.length === 1);
	net.push(JSON.stringify({ event: "message", id: "c1", topic: "pi", time: 1700000000, title: "Approve? x", message: "wants approval" }));
	await waitFor(() => s.sent.length === 1);

	// An explicit list wins outright, so "Approve?" is no longer dropped.
	assert.ok(s.sent[0].text.includes("wants approval"));
	await s.stop();
});

test("/ntfy-status explains why it is idle", async (t) => {
	cleanEnv(t);
	stubFetch();
	const s = await session(workspace());
	await s.commands.get("ntfy-status")!.handler("", s.ctx);
	assert.match(s.notices[0].message, /idle — no \.ntfy-events\.json/);
	await s.stop();
});

// ------------------------------------------------------- losing the stream

/** The /ntfy-status body for a running session. */
async function statusText(s: Awaited<ReturnType<typeof session>>): Promise<string> {
	const before = s.notices.length;
	await s.commands.get("ntfy-status")!.handler("", s.ctx);
	assert.ok(s.notices.length > before, "/ntfy-status must notify");
	return s.notices[s.notices.length - 1].message;
}

const keepalive = JSON.stringify({ id: "ka", time: 1700000000, event: "keepalive", topic: "pi" });

// 1 — liveness watchdog
test("keepalive lines keep the stream open and silence forces a reconnect", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const s = await session(workspace({ ...CONFIG, idleTimeoutSeconds: 1 }));
	await waitFor(() => net.calls.length === 1);

	// Every line counts, not only event="message": keepalives alone keep it alive.
	for (let i = 0; i < 6; i++) {
		net.push(keepalive);
		await settle(250);
	}
	assert.equal(net.calls.length, 1, "1.5s of keepalives must not trip a 1s watchdog");

	// Go quiet, exactly like a half-open socket that stays ESTAB and says nothing.
	await waitFor(() => net.calls.length === 2, 8_000);
	const status = await statusText(s);
	assert.match(status, /reconnects=1/);
	assert.match(status, /lastFrameAgeMs=/);
	assert.match(status, /stream silent for 1s/);
	assert.match(net.calls[1].url, /\/json\?since=30m$/, "reconnect still replays the cold window");
	await s.stop();
});

// 2 — cold-start catch-up
test("a cursorless start replays the cache and marks it in the batch header", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace(CONFIG);
	const s = await session(dir);
	await waitFor(() => net.calls.length === 1);
	assert.match(net.calls[0].url, /\?since=30m$/);

	// Published before this stream opened, therefore older than the session.
	const old = {
		event: "message",
		id: "old1",
		topic: "scribe",
		time: Math.floor(Date.now() / 1000) - 3600,
		title: "r2 ready: place-a-late-tracker-stop",
		message: "read https://scribe.naqerl.com/x",
	};
	net.push(JSON.stringify(old));
	await waitFor(() => s.sent.length === 1);
	const text = s.sent[0].text;
	assert.match(text, /Catch-up after a gap — these are older than this session/);
	// The wrapper keeps the original time and title: only the header is annotated.
	assert.ok(text.includes('title="r2 ready: place-a-late-tracker-stop"'));
	const when = new Date(old.time * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
	assert.ok(text.includes(`time="${when}"`), `original time preserved, wanted ${when}`);
	assert.match(await statusText(s), /replayed=1/);

	// A message published now is live, so it is not marked as replay.
	net.push(
		JSON.stringify({ event: "message", id: "live1", topic: "pi", time: Math.floor(Date.now() / 1000) + 5, message: "fresh" }),
	);
	await waitFor(() => s.sent.length === 2);
	assert.equal(/Catch-up/.test(s.sent[1].text), false);
	await s.stop();

	// Dedupe still holds: the same id replayed again produces no second message.
	const again = await session(dir);
	await waitFor(() => net.calls.length === 2);
	assert.match(net.calls[1].url, /\/json\?since=live1$/);
	net.push(JSON.stringify(old));
	await settle(80);
	assert.equal(again.sent.length, 0);
	await again.stop();
});

test("an empty coldStartWindow subscribes live-only", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const s = await session(workspace({ ...CONFIG, coldStartWindow: "" }));
	await waitFor(() => net.calls.length === 1);
	assert.equal(net.calls[0].url, "http://ntfy.test/pi,tracer/json");
	await s.stop();
});

// 3 — gap accounting
test("the hole between two connections is recorded and counted", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace(CONFIG);
	const s = await session(dir);
	await waitFor(() => net.calls.length === 1);
	net.push(JSON.stringify({ event: "message", id: "g1", topic: "pi", time: Math.floor(Date.now() / 1000), message: "hi" }));
	await waitFor(() => s.sent.length === 1);

	net.end(); // the server closes the stream cleanly, as on a restart
	await waitFor(() => net.calls.length === 2, 8_000);

	const gaps = fs.readFileSync(path.join(dir, "state/ntfy-gaps.jsonl"), "utf8").trim().split("\n");
	assert.equal(gaps.length, 1, "one hole, one record");
	const rec = JSON.parse(gaps[0]) as { at: string; slug: string; gap_ms: number; cursor: string };
	assert.equal(rec.slug, "ntfy.test__pi-tracer");
	assert.match(rec.at, /^\d{4}-\d\d-\d\dT/);
	assert.equal(typeof rec.gap_ms, "number");
	assert.ok(rec.gap_ms >= 0);
	assert.equal(rec.cursor, "g1", "the gap names where the next stream resumed");
	assert.match(net.calls[1].url, /\/json\?since=g1$/, "a cursor beats the cold window");

	const status = await statusText(s);
	assert.match(status, /gaps=1/);
	// A clean close is not an error, so it is a hole but not a failed reconnect.
	assert.match(status, /reconnects=0/);
	assert.match(status, /lastFrameAgeMs=\d+/);
	await s.stop();
});

// 4 — single-engine guard
test("a stale lock from a dead pid is taken over", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace(CONFIG);
	fs.mkdirSync(path.join(dir, "state"), { recursive: true });
	fs.writeFileSync(
		path.join(dir, "state/ntfy-engine.lock"),
		JSON.stringify({ pid: 999_999, startedAt: "2026-01-01T00:00:00.000Z" }) + "\n",
	);
	const s = await session(dir);
	await waitFor(() => net.calls.length === 1);
	const held = JSON.parse(fs.readFileSync(path.join(dir, "state/ntfy-engine.lock"), "utf8")) as { pid: number };
	assert.equal(held.pid, process.pid, "the live engine owns the lock now");
	await s.stop();
	assert.equal(fs.existsSync(path.join(dir, "state/ntfy-engine.lock")), false, "released on shutdown");
});

test("a second engine on one state directory stays idle and fetches nothing", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace(CONFIG);
	const first = await session(dir);
	await waitFor(() => net.calls.length === 1);

	const second = await session(dir);
	await settle(80);
	assert.equal(net.calls.length, 1, "the second engine must not open a stream");
	assert.equal(second.sent.length, 0);
	assert.ok(
		second.statuses.some((line) => line.includes("idle")),
		`status line must say it is idle, got ${JSON.stringify(second.statuses)}`,
	);
	assert.ok(fs.existsSync(path.join(dir, "state/ntfy-engine.lock")), "the lock is on disk");
	const idle = await statusText(second);
	assert.match(idle, /\(idle\)/);
	assert.match(idle, /idle .*this process already runs an engine here|another engine \(pid \d+ since /);
	assert.match(idle, /subscribes to nothing/);

	// A denied engine must not release a lock it never took.
	await second.stop();
	assert.ok(fs.existsSync(path.join(dir, "state/ntfy-engine.lock")), "the owner's lock survives the idle engine");
	net.push(JSON.stringify({ event: "message", id: "own1", topic: "pi", time: Math.floor(Date.now() / 1000) + 5, message: "still mine" }));
	await waitFor(() => first.sent.length === 1);
	assert.ok(first.sent[0].text.includes("still mine"));

	// Released on shutdown: the next engine takes the lock and subscribes again.
	await first.stop();
	assert.equal(fs.existsSync(path.join(dir, "state/ntfy-engine.lock")), false);
	const third = await session(dir);
	await waitFor(() => net.calls.length === 2);
	assert.equal(third.statuses.some((line) => line.includes("idle")), false);
	await third.stop();
});

// -------------------------------------- lock retry and escalation to the agent

/** A live process that only owns a pid, standing in for another engine. */
function liveHolder(t: { after: (fn: () => void) => void }): ChildProcess {
	const child = spawn(process.execPath, ["-e", "setTimeout(() => {}, 60000)"], { stdio: "ignore" });
	t.after(() => {
		try {
			child.kill("SIGKILL");
		} catch {
			/* already gone */
		}
	});
	return child;
}

function exited(child: ChildProcess): Promise<void> {
	if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
	return new Promise<void>((resolve) => child.once("exit", () => resolve()));
}

/** A lock file naming a pid this process does not own. */
function seedLock(dir: string, pid: number) {
	fs.mkdirSync(path.join(dir, "state"), { recursive: true });
	fs.writeFileSync(
		path.join(dir, "state/ntfy-engine.lock"),
		JSON.stringify({ pid, startedAt: new Date().toISOString(), config: path.join(dir, ".ntfy-events.json") }) + "\n",
	);
}

function lockPid(dir: string): number {
	const held = JSON.parse(fs.readFileSync(path.join(dir, "state/ntfy-engine.lock"), "utf8")) as { pid: number };
	return held.pid;
}

/** Run a slash command and return the notice it produced. */
async function runCommand(s: Awaited<ReturnType<typeof session>>, name: string): Promise<string> {
	const before = s.notices.length;
	await s.commands.get(name)!.handler("", s.ctx);
	assert.ok(s.notices.length > before, `/${name} must notify`);
	return s.notices[s.notices.length - 1].message;
}

// 5 — a lost lock is a temporary state
test("a lost lock is retried until the holder is gone, then the stream starts", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace({ ...CONFIG, lockRetrySeconds: 0.05 });
	const holder = liveHolder(t);
	seedLock(dir, holder.pid!);
	const s = await session(dir);

	// Allowed to look, never allowed to steal a lock whose pid is alive.
	await settle(250);
	assert.equal(net.calls.length, 0, "a live holder's lock must not be taken over");
	const idle = await statusText(s);
	assert.match(idle, /\(idle\)/);
	assert.match(idle, /attempts=[1-9]/, `retry attempts must be counted, got:\n${idle}`);
	assert.match(idle, /next in \d+s/, "the next attempt must be visible");
	assert.match(idle, /nudged=no/, "a short wait must not nudge yet");

	// The other engine exits; the next automatic attempt takes the lock over.
	holder.kill("SIGKILL");
	await exited(holder);
	await waitFor(() => net.calls.length === 1, 4_000);
	assert.match(net.calls[0].url, /\/json\?since=30m$/, "the recovered engine subscribes, cold window included");
	assert.equal(lockPid(dir), process.pid, "the live engine owns the lock now");
	assert.equal((await statusText(s)).includes("(idle)"), false, "no longer idle");

	// The takeover is logged, not just drawn once.
	const log = fs.readFileSync(path.join(dir, "state/ntfy-recovery.jsonl"), "utf8").trim().split("\n");
	assert.match(log[log.length - 1], /"kind":"acquired"/);
	await s.stop();
});

// 6 — escalation
test("exhausted retries nudge the agent exactly once, with the evidence to fix it", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace({
		...CONFIG,
		lockRetrySeconds: 0.02,
		lockGiveUpSeconds: 0.05,
		nudgeCooldownSeconds: 3_600,
		nudgeAfterConnectFailures: 0,
	});
	const holder = liveHolder(t);
	seedLock(dir, holder.pid!);
	const s = await session(dir);

	await waitFor(() => s.sent.length >= 1, 3_000);
	assert.equal(s.sent.length, 1, "exactly one nudge, not one per retry");
	const text = s.sent[0].text;
	const options = s.sent[0].options as { deliverAs: string; triggerTurn: boolean };
	assert.equal(options.deliverAs, "followUp");
	assert.equal(options.triggerTurn, true);

	// It must not read as an ntfy topic event, and must carry the evidence.
	assert.match(text, /pi-ntfy-events extension/);
	assert.match(text, /not the owner,/);
	assert.match(text, /not an ntfy topic/);
	assert.equal(text.includes("<ntfy "), false, "never look like untrusted topic data");
	assert.ok(text.includes(path.join(dir, "state/ntfy-engine.lock")), "lock path");
	assert.ok(text.includes(`pid ${holder.pid}`), "holder pid");
	assert.ok(text.includes(path.join(dir, ".ntfy-events.json")), "config path");
	assert.ok(text.includes(path.join(dir, "state")), "state directory");
	assert.ok(text.includes(path.join(dir, "state/stop")), "the supervised stop file");
	assert.match(text, /\/ntfy-retry/, "the manual remedy");
	assert.match(text, /tmux kill-session|systemctl --user stop/, "how to stop the holder");
	assert.match(text, /pi-ntfy-events 1\.0\.0|version\s+1\.0\.0/);
	assert.ok(text.length <= 2_000, `nudge must stay under 2000 chars, got ${text.length}`);
	for (const line of text.split("\n")) assert.ok(line.length <= 100, `line over 100 chars: ${line}`);

	// Another give-up window inside the cooldown: still one nudge.
	await settle(400);
	assert.equal(s.sent.length, 1, "the cooldown must keep it to one nudge");
	assert.equal(net.calls.length, 0, "still nothing to stream while the holder lives");
	assert.match(await statusText(s), /nudged=yes \(lock/);
	await s.stop();
	holder.kill("SIGKILL");
});

// 7 — reset on recovery
test("a healthy engine is silent, and taking the lock resets the escalation", async (t) => {
	cleanEnv(t);
	let broken = false;
	const net = stubFetch([], () => (broken ? 500 : 200));
	const dir = workspace({
		...CONFIG,
		lockRetrySeconds: 0.02,
		lockGiveUpSeconds: 0.02,
		nudgeCooldownSeconds: 3_600, // would suppress any second nudge
		nudgeAfterConnectFailures: 1,
	});
	const holder = liveHolder(t);
	seedLock(dir, holder.pid!);
	const s = await session(dir);

	// 1. Idle long enough to give up and nudge.
	await waitFor(() => s.sent.length >= 1, 3_000);
	assert.equal(s.sent.length, 1);

	// 2. The holder leaves: the retry takes the lock, so the engine is healthy and
	//    stays quiet instead of nudging again.
	holder.kill("SIGKILL");
	await exited(holder);
	await waitFor(() => net.calls.length === 1, 4_000);
	await settle(200);
	assert.equal(s.sent.length, 1, "a healthy engine must never nudge");
	assert.match(await statusText(s), /nudged=no/, "becoming healthy clears the nudge state");
	assert.match(await statusText(s), /attempts=0/);

	// 3. The server now refuses connections: the stream close plus a failed connect
	//    is a new incident, so it nudges again although the cooldown is still long.
	broken = true;
	net.end();
	await waitFor(() => s.sent.length === 2, 10_000);
	assert.match(s.sent[1].text, /every ntfy stream|failing/);
	assert.match(await statusText(s), /nudged=yes \(stream/);
	await s.stop();
});

// 8 — the manual trigger
test("/ntfy-retry takes a freed lock and subscribes without a shell", async (t) => {
	cleanEnv(t);
	const net = stubFetch();
	const dir = workspace({ ...CONFIG, lockRetrySeconds: 0 }); // no timer: the command is the only path
	const holder = liveHolder(t);
	seedLock(dir, holder.pid!);
	const s = await session(dir);
	await settle(120);
	assert.equal(net.calls.length, 0);
	assert.match(await statusText(s), /lock retry off/);

	// A live holder cannot be taken over by hand either.
	assert.match(await runCommand(s, "ntfy-retry"), /still idle/);
	assert.equal(net.calls.length, 0);

	holder.kill("SIGKILL");
	await exited(holder);
	assert.match(await runCommand(s, "ntfy-retry"), /lock taken/);
	await waitFor(() => net.calls.length === 1);
	assert.match(net.calls[0].url, /\/json\?since=30m$/);
	assert.equal(lockPid(dir), process.pid);
	await s.stop();
});
