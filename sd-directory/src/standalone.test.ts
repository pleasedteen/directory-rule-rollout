import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { BUDGET } from './db.js';
import { InstanceLocalDB, PublisherDB } from './standalone-db.js';
import { runPublisherRound, syncRulesRound, type PostJson } from './standalone-publisher.js';
import type { GroupRule, StandaloneCommand } from './types.js';

const rulesV1: GroupRule[] = [
  { name: 'gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'canary', match: { env: 'canary' }, group: 'canary' },
];
const rulesV2: GroupRule[] = [
  { name: 'canary2', match: { env: 'canary' }, group: 'canary' },
  { name: 'gpu2', match: { tier: 'gpu' }, group: 'gpu-pool' },
];

describe('独立部署：实例本地库', () => {
  let dir: string;
  let db: InstanceLocalDB;

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-inst-'));
    db = new InstanceLocalDB(join(dir, 'inst.sqlite'), 'inst-x');
  });
  after(() => {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('未同步规则前可登记，查询报未同步', () => {
    db.register('inst-x', { id: 'ep-1', address: '10.0.0.1:1', labels: { tier: 'gpu' } });
    assert.throws(() => db.queryGroup('inst-x', 'gpu-pool', 5), /尚未.*同步/);
  });

  it('sync-rules 首次引导即激活；重复同步幂等', () => {
    const a = db.syncRules(1, rulesV1);
    assert.equal(a.activeRuleVersion, 1);
    const snap = a.snapshot;
    const b = db.syncRules(1, rulesV1);
    assert.equal(b.activeRuleVersion, 1);
    assert.equal(b.snapshot, snap); // 不产生新快照
    assert.equal(db.queryGroup('inst-x', 'gpu-pool', 5).ruleVersion, 1);
  });

  it('切换命令生效；重复送达返回同一回执（重复确认结果一致）', () => {
    const cmd: StandaloneCommand = {
      releaseId: 'rel-1',
      kind: 'switch',
      targetVersion: 2,
      baseVersion: 1,
      rules: rulesV2,
    };
    const r1 = db.applyCommand(cmd);
    assert.equal(r1.applied, true);
    assert.equal(r1.effectiveVersion, 2);
    const r2 = db.applyCommand(cmd);
    assert.equal(r2.applied, false);
    // 关键不变量：重复确认返回同一快照与生效版本
    assert.equal(r2.snapshot, r1.snapshot);
    assert.equal(r2.effectiveVersion, r1.effectiveVersion);
    assert.equal(db.instanceState().activeRuleVersion, 2);
  });

  it('回退生效后，迟到的切换命令不能覆盖回退', () => {
    const rb = db.applyCommand({
      releaseId: 'rel-1',
      kind: 'rollback',
      targetVersion: 1,
      baseVersion: 1,
      rules: rulesV1,
    });
    assert.equal(rb.applied, true);
    assert.equal(db.instanceState().activeRuleVersion, 1);
    // 迟到的切换
    const late = db.applyCommand({
      releaseId: 'rel-1',
      kind: 'switch',
      targetVersion: 2,
      baseVersion: 1,
      rules: rulesV2,
    });
    assert.equal(late.applied, false);
    assert.equal(late.rejected, 'release-already-reverted');
    assert.equal(db.instanceState().activeRuleVersion, 1);
    // 重复回退也去重
    const rb2 = db.applyCommand({
      releaseId: 'rel-1',
      kind: 'rollback',
      targetVersion: 1,
      baseVersion: 1,
      rules: rulesV1,
    });
    assert.equal(rb2.applied, false);
    assert.equal(rb2.snapshot, rb.snapshot);
  });

  it('重归类队列 32 条硬上限，worker 节拍可续跑', () => {
    for (let i = 0; i < 40; i++) {
      db.register('inst-x', { id: `ep-b${i}`, address: `10.1.0.${i}:1`, labels: {} });
    }
    db.applyCommand({
      releaseId: 'rel-2',
      kind: 'switch',
      targetVersion: 2,
      baseVersion: 1,
      rules: rulesV2,
    });
    db.tick();
    const n = db.workLogged('rel-2', 'switch');
    assert.equal(n, BUDGET); // 41 条端点 > 32，预算耗尽即停
    db.tick();
    assert.equal(db.workLogged('rel-2', 'switch'), BUDGET);
  });
});

describe('独立部署：发布端回合（断连 / 批次等待 / 回退）', () => {
  let dir: string;
  let pub: PublisherDB;
  const insts = new Map<string, InstanceLocalDB>();
  /** 假传输层：直接调实例本地库；down 集合模拟失联 */
  const down = new Set<string>();
  const post: PostJson = async (url, path, body) => {
    const id = url.replace('inst://', '');
    if (down.has(id)) throw new Error('connect refused');
    const inst = insts.get(id)!;
    if (path === '/admin/sync-rules') {
      const b = body as { version: number; rules: GroupRule[] };
      return { ok: true, ...inst.syncRules(b.version, b.rules) };
    }
    if (path === '/admin/command') return inst.applyCommand(body as StandaloneCommand);
    throw new Error(`未知路径 ${path}`);
  };

  before(async () => {
    dir = mkdtempSync(join(tmpdir(), 'sd-pub-'));
    pub = new PublisherDB(join(dir, 'pub.sqlite'));
    pub.addRuleVersion(rulesV1, 'v1');
    for (const id of ['a', 'b', 'c', 'd']) {
      const db = new InstanceLocalDB(join(dir, `${id}.sqlite`), id);
      insts.set(id, db);
      for (let i = 0; i < 5; i++) {
        db.register(id, { id: `${id}-ep-${i}`, address: `10.0.0.${i}:1`, labels: {} });
      }
      pub.upsertInstance(id, `inst://${id}`);
    }
    await syncRulesRound(pub, { post });
  });

  after(() => {
    pub.close();
    for (const db of insts.values()) db.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('sync-rules 后名册记录生效版本', () => {
    for (const i of pub.listInstances()) assert.equal(i.effectiveVersion, 1);
  });

  it('批次栅栏：当前批未全部确认不开下一批；失联实例恢复后重发成功', async () => {
    pub.createRelease({ rules: rulesV2, batches: [['a', 'b'], ['c', 'd']] });
    down.add('b'); // inst-b 失联
    let actions = await runPublisherRound(pub, { post });
    assert.ok(actions.includes('confirmed:a@v2'.replace('v2', 'v2')) || actions.some((a) => a.startsWith('confirmed:a')));
    assert.ok(actions.some((a) => a.startsWith('send-error:b')));
    let st = pub.releaseStatus()!;
    assert.equal(st.currentBatch, 0); // 没有开下一批
    assert.equal(st.batches[0]!.state, 'active');
    assert.equal(insts.get('a')!.instanceState().activeRuleVersion, 2);
    assert.equal(insts.get('b')!.instanceState().activeRuleVersion, 1);
    // b 恢复后重发成功，第一批收尾并开第二批
    down.delete('b');
    actions = await runPublisherRound(pub, { post });
    st = pub.releaseStatus()!;
    assert.equal(st.batches[0]!.state, 'done');
    assert.equal(st.currentBatch, 1);
    // 第二批确认后发布完成
    await runPublisherRound(pub, { post });
    st = pub.releaseStatus()!;
    assert.equal(st.state, 'complete');
    for (const id of ['a', 'b', 'c', 'd']) {
      assert.equal(insts.get(id)!.instanceState().activeRuleVersion, 2);
    }
  });

  it('回退等待已切换实例确认；期间失联的实例恢复后才进入 reverted', async () => {
    down.add('d');
    pub.beginRollback();
    await runPublisherRound(pub, { post });
    let st = pub.releaseStatus()!;
    assert.equal(st.state, 'reverting'); // d 未确认，不能完成
    assert.equal(insts.get('a')!.instanceState().activeRuleVersion, 1);
    assert.equal(insts.get('d')!.instanceState().activeRuleVersion, 2); // 失联中仍是 v2
    down.delete('d');
    await runPublisherRound(pub, { post });
    st = pub.releaseStatus()!;
    assert.equal(st.state, 'reverted');
    for (const id of ['a', 'b', 'c', 'd']) {
      assert.equal(insts.get(id)!.instanceState().activeRuleVersion, 1);
    }
    // 回退完成后发布端回合空转，不再发任何切换
    const actions = await runPublisherRound(pub, { post });
    assert.deepEqual(actions, ['idle']);
  });

  it('暂停时已开批可收尾但不首发新命令', async () => {
    // 新一轮发布：v3
    pub.addRuleVersion([{ name: 'x', match: {}, group: 'all' }], 'v3');
    pub.createRelease({
      rules: [{ name: 'x2', match: {}, group: 'all2' }],
      batches: [['a', 'b'], ['c', 'd']],
    });
    // 回执丢失模拟：第一轮只让 a 收到（b 在发出前进程"崩"——用 maxCommands 限制）
    let actions = await runPublisherRound(pub, { post, maxCommands: 1 });
    assert.ok(actions.some((a) => a.startsWith('confirmed:a')));
    pub.pauseRelease();
    // 暂停态：只允许重试已发出的（a 已确认无需重试），b 不会被首发
    actions = await runPublisherRound(pub, { post });
    assert.deepEqual(actions, ['paused']);
    assert.equal(insts.get('b')!.instanceState().activeRuleVersion, 1);
    // 恢复后 b、c、d 依次确认，发布完成
    pub.resumeRelease();
    await runPublisherRound(pub, { post });
    await runPublisherRound(pub, { post });
    assert.equal(pub.releaseStatus()!.state, 'complete');
  });
});
