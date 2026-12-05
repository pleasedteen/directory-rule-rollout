import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { BUDGET, InstanceDB } from './instance-db.js';
import { PublisherDB, type SendFn } from './publisher-db.js';
import { InstanceServer } from './server.js';
import { classify, matchRule, validateRules } from './rules.js';
import type { ActionAck, ActionEnvelope, GroupRule } from './types.js';

const rules: GroupRule[] = [
  { name: 'gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'gpu-canary', match: { tier: 'gpu', env: 'canary' }, group: 'gpu-canary' },
];
const rulesV2: GroupRule[] = [
  { name: 'canary2', match: { env: 'canary' }, group: 'canary' },
  { name: 'gpu2', match: { tier: 'gpu' }, group: 'gpu-eu' },
];

describe('规则匹配', () => {
  it('按数组顺序返回第一条命中规则（优先级）', () => {
    assert.equal(matchRule(rules, { tier: 'gpu', env: 'canary' })?.name, 'gpu');
    assert.equal(matchRule(rules, { env: 'canary' })?.name, 'canary');
  });

  it('全部未命中返回 null，classify 落入默认组', () => {
    assert.equal(matchRule(rules, { tier: 'std' }), null);
    const r = classify(rules, { tier: 'std' }, 'default');
    assert.deepEqual(r, { group: 'default', matchedRule: null });
  });

  it('空 match 条件匹配任意端点', () => {
    const catchAll: GroupRule[] = [{ name: 'catch-all', match: {}, group: 'everything' }];
    assert.equal(matchRule(catchAll, { whatever: 'x' })?.name, 'catch-all');
  });

  it('拒绝重复规则名', () => {
    assert.throws(() =>
      validateRules([
        { name: 'dup', match: { a: '1' }, group: 'g1' },
        { name: 'dup', match: { a: '2' }, group: 'g2' },
      ] as GroupRule[]));
  });
});

describe('目录实例（独立 SQLite 文件）', () => {
  let dir: string;
  let db: InstanceDB;
  const inst = 'inst-unit';

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-inst-'));
    db = new InstanceDB(inst, join(dir, 'inst.sqlite'));
    db.applyAction({
      actionId: 'a-sync-1', releaseId: '', instanceId: inst, seq: 1,
      kind: 'sync-rules', version: 1, rules, sentAt: new Date().toISOString(),
    });
    for (let i = 0; i < 100; i++) {
      db.register({
        id: `ep-${i}`,
        address: `10.0.0.${i}:1`,
        labels: i % 2 === 0 ? { tier: 'gpu' } : { tier: 'std' },
      });
    }
  });

  after(() => {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('sync-rules 激活首个规则版本', () => {
    assert.equal(db.instanceState().activeRuleVersion, 1);
  });

  it('登记/标签更新/注销独立提交并保留历史', () => {
    db.updateLabels('ep-1', { tier: 'gpu', tagged: 'yes' });
    assert.equal(db.getEndpoint('ep-1')!.labels.tagged, 'yes');
    db.deregister('ep-3');
    assert.notEqual(db.getEndpoint('ep-3')!.deregisteredAt, null);
    db.register({ id: 'ep-3', address: '10.0.0.3:2', labels: {} });
    assert.equal(db.getEndpoint('ep-3')!.deregisteredAt, null);
  });

  it('查询 inspected 不超过 返回条数 + 32', () => {
    const limit = 5;
    const q = db.queryGroup('gpu-pool', limit);
    assert.equal(q.ruleVersion, 1);
    assert.equal(q.members.length, limit);
    assert.ok(q.inspected <= limit + BUDGET, `inspected=${q.inspected}`);
    assert.ok(q.members.every((m) => m.matchedRule === 'gpu'));
  });

  it('空组查询在 32 条非成员后停止', () => {
    const q = db.queryGroup('missing-group', 10);
    assert.equal(q.members.length, 0);
    assert.equal(q.inspected, BUDGET);
  });

  it('switch 应用后记录发布前版本，重发同一动作只生效一次', () => {
    const env: ActionEnvelope = {
      actionId: 'a-switch-1', releaseId: 'rel-1', instanceId: inst, seq: 2,
      kind: 'switch', version: 2, rules: rulesV2, sentAt: new Date().toISOString(),
    };
    const ack1 = db.applyAction(env);
    assert.equal(ack1.result, 'applied');
    assert.equal(ack1.activeRuleVersion, 2);
    assert.equal(ack1.baseVersion, 1);
    const pendingAfterFirst = db.releaseWork('rel-1').switch.pending;
    const ack2 = db.applyAction(env); // 确认丢失后的重发
    assert.equal(ack2.result, 'duplicate');
    assert.equal(db.instanceState().appliedActions, 2); // sync + switch
    assert.equal(db.instanceState().duplicateActions, 1);
    // 队列未因重发重复入队
    assert.equal(db.releaseWork('rel-1').switch.pending, pendingAfterFirst);
  });

  it('并发多连接 drain 同一队列，总重新归类不超过 32', async () => {
    const other = new InstanceDB(inst, join(dir, 'inst.sqlite'));
    const conns = [db, other];
    await Promise.all(
      conns.map(async (c) => {
        for (let i = 0; i < 5; i++) {
          c.drainQueue('rel-1', 'switch');
          await new Promise((r) => setImmediate(r));
        }
      }),
    );
    assert.equal(db.workLogged('rel-1', 'switch'), BUDGET);
    other.close();
  });

  it('rollback 恢复发布前版本并保留已确认的目录变更', () => {
    db.register({ id: 'during-release', address: '10.9.9.9:1', labels: { env: 'canary' } });
    const ack = db.applyAction({
      actionId: 'a-rb-1', releaseId: 'rel-1', instanceId: inst, seq: 3,
      kind: 'rollback', version: 1, rules, sentAt: new Date().toISOString(),
    });
    assert.equal(ack.result, 'applied');
    assert.equal(db.instanceState().activeRuleVersion, 1);
    assert.notEqual(db.getEndpoint('during-release'), null);
  });

  it('迟到动作（seq 不高于已应用值）被拒绝，不覆盖后续结果', () => {
    const ack = db.applyAction({
      actionId: 'a-switch-late', releaseId: 'rel-1', instanceId: inst, seq: 2,
      kind: 'switch', version: 2, rules: rulesV2, sentAt: new Date().toISOString(),
    });
    assert.equal(ack.result, 'stale');
    assert.equal(db.instanceState().activeRuleVersion, 1);
    assert.equal(db.instanceState().staleActions, 1);
  });

  it('从未切换过的实例收到回退动作：无需恢复，直接确认', () => {
    const other = new InstanceDB('inst-fresh', join(dir, 'fresh.sqlite'));
    other.applyAction({
      actionId: 'a-sync-f', releaseId: '', instanceId: 'inst-fresh', seq: 1,
      kind: 'sync-rules', version: 1, rules, sentAt: new Date().toISOString(),
    });
    const ack = other.applyAction({
      actionId: 'a-rb-f', releaseId: 'rel-x', instanceId: 'inst-fresh', seq: 2,
      kind: 'rollback', version: 0, rules: [], sentAt: new Date().toISOString(),
    });
    assert.equal(ack.result, 'applied');
    assert.equal(other.instanceState().activeRuleVersion, 1); // 版本未动
    other.close();
  });
});

describe('发布端 + 实例 端到端（真实 HTTP 进程内服务）', () => {
  let dir: string;
  let pub: PublisherDB;
  let server: InstanceServer | null = null;
  let port = 0;

  const httpSend: SendFn = async (url: string, env: ActionEnvelope): Promise<ActionAck> => {
    const res = await fetch(`${url}/actions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(env),
      signal: AbortSignal.timeout(2000),
    });
    return (await res.json()) as ActionAck;
  };

  before(async () => {
    dir = mkdtempSync(join(tmpdir(), 'sd-e2e-'));
    // 先占用再释放一个端口，作为“目标离线”时的死地址
    const probe = new InstanceServer('inst-x', join(dir, 'probe.sqlite'));
    port = await probe.start(0);
    probe.stop();
    pub = new PublisherDB(join(dir, 'publisher.sqlite'));
    pub.syncInstances({ 'inst-x': `http://127.0.0.1:${port}` });
  });

  after(() => {
    server?.stop();
    pub.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('目标离线时动作留在 outbox，目标上线后投递成功', async () => {
    pub.addRuleVersion(rules, 'v1');
    // 目标离线：投递失败，动作保持 pending
    const ev1 = await pub.dispatchOnce(httpSend);
    assert.ok(ev1.some((e) => e.startsWith('fail:sync-rules:inst-x')), ev1.join(','));
    // 目标上线：重发成功
    server = new InstanceServer('inst-x', join(dir, 'inst-x.sqlite'));
    await server.start(port);
    const ev2 = await pub.dispatchOnce(httpSend);
    assert.ok(ev2.some((e) => e === 'ack:sync-rules:inst-x:applied:v1'), ev2.join(','));
    assert.equal(server!.db.instanceState().activeRuleVersion, 1);
  });

  it('暂停闸住批次放行，已放行批次按确认收尾，回退后重放动作被去重', async () => {
    server!.db.register({ id: 'ep-1', address: '10.0.0.1:1', labels: { tier: 'gpu' } });
    const rel = pub.createRelease({ rules: rulesV2, batches: [['inst-x']] });
    pub.pauseRelease();
    // 暂停：不放行第一批
    await pub.dispatchOnce(httpSend);
    assert.equal(server!.db.instanceState().activeRuleVersion, 1);
    assert.equal(pub.releaseStatus(rel.releaseId)!.batches[0]!.state, 'pending');
    // 继续：放行并确认
    pub.resumeRelease();
    const ev = await pub.dispatchOnce(httpSend);
    assert.ok(ev.includes('released:batch0'), ev.join(','));
    await pub.dispatchOnce(httpSend);
    const st = pub.releaseStatus(rel.releaseId)!;
    assert.equal(st.state, 'complete');
    assert.equal(st.instances[0]!.state, 'switched');
    assert.equal(st.instances[0]!.baseVersion, 1);
    assert.equal(server!.db.instanceState().activeRuleVersion, 2);
    // 回退：实例恢复发布前版本
    pub.rollbackRelease();
    await pub.dispatchOnce(httpSend);
    assert.equal(server!.db.instanceState().activeRuleVersion, 1);
    assert.equal(pub.releaseStatus(rel.releaseId)!.instances[0]!.state, 'reverted');
    // 重放已应用的旧动作：按 actionId 去重，不覆盖回退结果
    const dup = await pub.replayAction('inst-x', 'switch', httpSend);
    assert.equal(dup.result, 'duplicate');
    assert.equal(server!.db.instanceState().activeRuleVersion, 1);
    assert.equal(pub.releaseStatus(rel.releaseId)!.instances[0]!.state, 'reverted');
  });

  it('被回退作废的切换动作迟到送达：实例按序号拒绝（stale）', async () => {
    // 目标离线时放行批次：switch 动作生成但投递失败
    server!.stop();
    server = null;
    const rel2 = pub.createRelease({ rules: rulesV2, batches: [['inst-x']] });
    const ev1 = await pub.dispatchOnce(httpSend);
    assert.ok(ev1.some((e) => e.startsWith('fail:switch:inst-x')), ev1.join(','));
    // 回退作废该 switch（superseded），生成更晚序号的 rollback 动作
    pub.rollbackRelease();
    // 目标上线：只收到 rollback（switch 已作废不投递）；实例从未切换，回退为 no-op 确认
    server = new InstanceServer('inst-x', join(dir, 'inst-x.sqlite'));
    await server.start(port);
    const ev2 = await pub.dispatchOnce(httpSend);
    assert.ok(ev2.some((e) => e.startsWith('ack:rollback:inst-x:applied')), ev2.join(','));
    assert.equal(server!.db.instanceState().activeRuleVersion, 1);
    // 作废的 switch 迟到送达（重放）：实例从未应用过它，按序号拒绝
    const stale = await pub.replayAction('inst-x', 'switch', httpSend);
    assert.equal(stale.result, 'stale');
    assert.equal(server!.db.instanceState().activeRuleVersion, 1);
    assert.equal(pub.releaseStatus(rel2.releaseId)!.instances[0]!.state, 'reverted');
  });
});
