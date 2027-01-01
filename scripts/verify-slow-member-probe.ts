// A slow status check is not proof that a member is unavailable. Runs the real registry, group
// route, forward route and assistant routing. Only the client probe and the model call are replaced.
import './lib/temp-data-dir.js';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { setTimeout as wait } from 'node:timers/promises';
import type { AgentStatus } from '../server/agents/types.js';

process.env.CLAB_AUTO_REFLECT = '0';
process.env.CLAB_LOCAL_TOKEN = 'slow-member-probe';
process.env.PORT = '0';
const { startServer } = await import('../server/index.js');
const db = await import('../server/db.js');
const { registry } = await import('../server/agents/registry.js');
const { findDef } = await import('../server/agents/definitions.js');
const { configStamp, fileStamp } = await import('../server/agents/agentDiscovery.js');
const { quotaSource, permitMember, rankMembers, refreshAllowance, routeAssistant, routingView } = await import('../server/assistant/routing.js');
const { ensureAssistantSession } = await import('../server/assistant-session.js');

const inner = registry as unknown as {
  providers: Map<string, { probe: () => Promise<AgentStatus> }>;
  statuses: Map<string, AgentStatus>; probedAt: Map<string, number>; inflight: Map<string, unknown>;
  discoveryStamps: Map<string, { config: string; binary: string }>;
  prewarm: () => void; probeAll: () => Promise<unknown>; ensureProbedInBackground: () => void;
};
inner.prewarm = inner.ensureProbedInBackground = () => {};
inner.probeAll = async () => [];
quotaSource.read = (async () => []) as unknown as typeof quotaSource.read;

type Plan = {
  /** How long the client takes to answer. Infinity never answers. */
  delay?: number;
  answer?: AgentStatus['availability'];
  /** Result of an earlier check that has since expired. */
  before?: AgentStatus['availability'];
  /** The login or program changed after that earlier check. */
  reconfigured?: boolean;
};
const ids = ['claude', 'antigravity', 'codex'];
const status = (availability: AgentStatus['availability']): AgentStatus =>
  ({ availability, installed: true, version: '9.9.9', probedAt: new Date().toISOString() });
let probes: string[] = [];
let calls: string[] = [];
let settle = () => {};
async function setup(plans: Record<string, Plan>) {
  // Finish checks left over from the previous case so they cannot write into this one.
  settle();
  await Promise.allSettled(inner.inflight.values());
  const released = new Promise<void>(resolve => { settle = resolve; });
  probes = []; calls = [];
  for (const id of ids) {
    const plan = plans[id];
    inner.statuses.delete(id); inner.probedAt.delete(id); inner.discoveryStamps.delete(id);
    if (!plan || plan.before) {
      inner.statuses.set(id, status(plan?.before ?? 'ready'));
      inner.probedAt.set(id, Date.now() - (plan ? 10 * 60_000 : 0));
      inner.discoveryStamps.set(id, { config: plan?.reconfigured ? 'old' : configStamp(findDef(id)!), binary: fileStamp(undefined) });
    }
    inner.providers.get(id)!.probe = async () => {
      probes.push(id);
      await Promise.race([released, ...(plan?.delay === Infinity ? [] : [wait(plan?.delay ?? 0)])]);
      return status(plan?.answer ?? 'ready');
    };
  }
}
registry.stream = async function* (id: string) {
  calls.push(id);
  yield { type: 'text', content: id + ' 的独立看法，依据为项目说明。' };
  yield { type: 'done' };
} as unknown as typeof registry.stream;

const server = startServer();
if (!server.listening) await once(server, 'listening');
const base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
const post = (path: string, body: unknown) => fetch(base + path, {
  method: 'POST', headers: { 'Content-Type': 'application/json', 'x-clab-token': process.env.CLAB_LOCAL_TOKEN! },
  body: JSON.stringify(body), signal: AbortSignal.timeout(30_000),
});
let count = 0;
async function group(plans: Record<string, Plan>, orchestration = 'discussion', permissionMode = 'bypassPermissions') {
  await setup(plans);
  const id = 'slow-' + ++count, now = new Date().toISOString();
  db.createSession({ id, title: id, agent_id: null, model: '', sdk_session_id: null, kind: 'group', group_reply_owner: 'claude',
    agent_ids: JSON.stringify(ids), permission_mode: permissionMode, orchestration, created_at: now, updated_at: now } as never);
  const start = Date.now();
  const response = await post('/api/group-chat', { sessionId: id, agentIds: ids, orchestration, permissionMode, worktree: false,
    message: '请大家一起讨论这份启蒙应用还能怎么改进，要适合五岁孩子、护眼、方便操作。' });
  const text = await response.text();
  assert.equal(response.status, 200, text);
  return { text, elapsed: Date.now() - start, joined: calls.includes('antigravity') };
}

let passed = 0;
const failures: string[] = [];
async function check(name: string, run: () => Promise<void>) {
  try { await run(); passed++; console.log('  ✓ ' + name); }
  catch (error) { failures.push(name); console.log('  ✗ ' + name + '\n    ' + String((error as Error).message).split('\n')[0]); }
}

await check('启动要 4.5 秒的成员参加讨论，检测完成即开始', async () => {
  const run = await group({ antigravity: { delay: 4_500 } });
  assert.ok(run.joined, '成员被跳过');
  assert.ok(run.elapsed < 7_500, `等待 ${run.elapsed}ms`);
});
await check('复查超时：之前就绪的成员保留就绪并参加，之前需要登录的仍然跳过', async () => {
  const run = await group({ antigravity: { before: 'ready', delay: Infinity }, codex: { before: 'needs-auth', delay: Infinity } });
  assert.ok(run.joined, '成员被跳过');
  assert.ok(!calls.includes('codex'), '未登录的成员被调用');
  assert.equal(registry.get('antigravity')?.status.availability, 'ready');
  assert.ok(run.elapsed >= 7_500 && run.elapsed < 12_000, `等待 ${run.elapsed}ms`);
});
await check('配置变化后复查超时，不沿用旧的就绪结论，仍尝试调用', async () => {
  const run = await group({ antigravity: { before: 'ready', delay: Infinity, reconfigured: true } });
  assert.equal(registry.get('antigravity')?.status.availability, 'unknown');
  assert.ok(run.joined, '成员被跳过');
});
await check('检测确认未登录或未安装的成员仍然跳过', async () => {
  for (const answer of ['needs-auth', 'not-installed'] as const) {
    const run = await group({ antigravity: { answer } }, 'broadcast');
    assert.ok(!run.joined, answer);
    assert.match(run.text, /已跳过/);
  }
});
await check('只读群聊中版本未知的成员超时后不调用', async () => {
  const run = await group({ antigravity: { delay: Infinity } }, 'broadcast', 'plan');
  assert.ok(!run.joined, '无法证明只读的成员被调用');
});

const now = new Date().toISOString();
db.createSession({ id: 'source', title: 'source', agent_id: 'claude', model: '', kind: 'direct', created_at: now, updated_at: now } as never);
db.createMessage({ id: 'q', session_id: 'source', role: 'user', content: '问题', model: null, created_at: now, tool_calls: null } as never);
db.createMessage({ id: 'a', session_id: 'source', role: 'assistant', content: '答复', model: null, created_at: now, tool_calls: null } as never);
const forward = async () => {
  const response = await post('/api/sessions/source/forwards', { recipient: { kind: 'agent', id: 'antigravity' }, prompt: '请复核' });
  return { status: response.status, text: await response.text() };
};
await check('转发给尚未检测的成员时先检测', async () => {
  await setup({ antigravity: { delay: 300 } });
  const sent = await forward();
  assert.ok(sent.status < 300, `${sent.status} ${sent.text}`);
  assert.deepEqual(probes, ['antigravity']);
});
await check('转发给确认未登录的成员仍然拒绝', async () => {
  await setup({ antigravity: { answer: 'needs-auth' } });
  assert.equal((await forward()).status, 409);
});

ensureAssistantSession();
const saved = await fetch(base + '/api/assistant/routing', { method: 'PUT',
  headers: { 'Content-Type': 'application/json', 'x-clab-token': process.env.CLAB_LOCAL_TOKEN! },
  body: JSON.stringify({ auto: true, agents: ids, delegate: true, allowApi: false, allowUnknown: true, reserve: 10, reviewAgent: 'codex', preferred: 'claude' }) });
assert.equal(saved.status, 200, await saved.text());
const route = (text: string) => routeAssistant(text, 'bypassPermissions', undefined, 'source');
await check('点名启动要 4 秒的成员，助理等到结果再派', async () => {
  await setup({ antigravity: { delay: 4_000 } });
  const result = await route('交给 antigravity 撰写一份总结');
  assert.equal(result?.choice?.agent, 'antigravity', result?.denied);
});
await check('默认派发成员检测超时，不改派给其他成员', async () => {
  await setup({ claude: { delay: Infinity } });
  assert.equal((await route('撰写一份总结'))?.choice?.agent, 'claude');
  assert.equal(routingView().agents.find(a => a.id === 'claude')?.ready, false, '设置页不能把未确认的成员显示为就绪');
  // The dispatch that follows re-checks the allowance. It must not wait for the same probe again.
  const start = Date.now();
  await refreshAllowance('claude');
  assert.equal(permitMember('claude', 'bypassPermissions', true), undefined);
  assert.ok(Date.now() - start < 2_500, '重复等待');
});
await check('没有指定默认成员时，优先派给已确认就绪的成员', async () => {
  const { policy, agents } = routingView();
  const row = { ...agents[0]!, ready: true, api: false, capabilities: ['chat', 'write'], modes: ['bypassPermissions' as const], remaining: null };
  const pick = (first: object, second: object) => rankMembers({ ...policy, preferred: undefined, agents: ['a', 'b'] },
    [{ ...row, id: 'a', ...first }, { ...row, id: 'b', ...second }], 'none', '撰写总结', 'bypassPermissions', undefined, true)?.agent;
  assert.equal(pick({}, {}), 'a');
  assert.equal(pick({ unconfirmed: true }, {}), 'b');
});
await check('手动指定尚未检测的成员派活，先检测再判断', async () => {
  await setup({ antigravity: { delay: 300 } });
  await refreshAllowance('antigravity');
  assert.equal(permitMember('antigravity', 'bypassPermissions', true), undefined);
  await setup({ antigravity: { answer: 'needs-auth' } });
  await refreshAllowance('antigravity');
  assert.match(permitMember('antigravity', 'bypassPermissions', true) ?? '', /尚未就绪/);
});

console.log(failures.length ? `FAIL ${failures.length}, passed ${passed}` : `PASS ${passed} slow member probe checks`);
process.exit(failures.length ? 1 : 0);
