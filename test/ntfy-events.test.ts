import test from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

import activate from "../extensions/ntfy-events.ts";

// --------------------------------------------------------------------- stubs

interface FetchCall {
	url: string;
	headers: Record<string, string>;
}

interface FetchStub {
	calls: FetchCall[];
	push: (line: string) => void;
}

/**
 * A fetch that answers with an endless ndjson stream, so the extension's reader
 * loop behaves exactly as it does against a real ntfy server. Aborting the
 * signal errors the stream, which is how the extension's own recycler and
 * shutdown stop it.
 */
function stubFetch(lines: string[] = [], status = 200): FetchStub {
	const calls: FetchCall[] = [];
	const controllers: ReadableStreamDefaultController<Uint8Array>[] = [];
	const enc = new TextEncoder();
	globalThis.fetch = (async (input: unknown, init?: { headers?: Record<string, string>; signal?: AbortSignal }) => {
		calls.push({ url: String(input), headers: init?.headers ?? {} });
		if (status >= 400) {
			return { ok: false, status, statusText: "stub", body: null } as unknown as Response;
		}
		const body = new ReadableStream<Uint8Array>({
			start(c) {
				controllers.push(c);
				for (const line of lines) c.enqueue(enc.encode(line + "\n"));
			},
		});
		init?.signal?.addEventListener("abort", () => {
			for (const c of controllers) {
				try {
					c.error(new Error("aborted"));
				} catch {
					/* already closed */
				}
			}
		});
		return { ok: true, status: 200, statusText: "OK", body } as unknown as Response;
	}) as typeof fetch;
	return { calls, push: (line: string) => controllers.forEach((c) => c.enqueue(enc.encode(line + "\n"))) };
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
	assert.equal(net.calls[0].url, "http://ntfy.test/pi,tracer/json");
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
