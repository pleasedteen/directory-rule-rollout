import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { InstanceLocalStore, BUDGET } from './local-store.js';
import { ReleaseStore } from './release-store.js';
import { ReleaseHub } from './hub.js';
import { DirectoryInstance } from './instance-server.js';
import type { GroupRule } from './types.js';

const rulesV1: GroupRule[] = [
  { name: 'v1-gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'v1-canary', match: { env: 'canary' }, group: 'canary' },
];
const rulesV2: GroupRule[] = [
  { name: 'v2-canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'v2-gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
];

function seedInstance(store: InstanceLocalStore, count = 36): void {
  store.addRuleVersion(rulesV1, 'v1');
  for (let i = 0; i < count; i++) {
    store.register({
      id: `ep-${String(i + 1).padStart(2, '0')}`,
      address: `10.0.0.${i + 1}:1`,
      labels: i % 2 === 0 ? { tier: 'std' } : { tier: 'gpu', env: 'canary' },
    });
  }
}

describe('实例本地库：故障独立读写与迁移一次生效', () => {
  let dir: string;
  let store: InstanceLocalStore;
  const inst = 'inst-x';
  const key = 'rel-test:inst-x:switch';

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-local-'));
    store = new InstanceLocalStore(join(dir, 'inst-x.sqlite'), inst);
    seedInstance(store);
  });

  after(() => {
    try {
      store.close();
    } catch {
      /* 重开测试中已关闭 */
    }
    rmSync(dir, { recursive: true, force: true });
  });

  it('登记/改标/注销只依赖本地库，提交即确认', () => {
    store.register({ id: 'offline-ep', address: '10.9.9.9:1', labels: { env: 'canary' } });
    assert.equal(store.getEndpoint('offline-ep')?.deregisteredAt, null);
    store.updateLabels('ep-01', { tier: 'gpu', tagged: 'yes' });
    assert.equal(store.getEndpoint('ep-01')!.labels.tagged, 'yes');
    store.deregister('ep-02');
    assert.notEqual(store.getEndpoint('ep-02')!.deregisteredAt, null);
  });

  it('切换命令首次应用原子落盘：版本、台账、生效事件、重归类队列', () => {
    const out = store.applyTransition({
      key,
      releaseId: 'rel-test',
      instanceId: inst,
      kind: 'switch',
      toVersion: 2,
      rules: rulesV2,
    });
    assert.equal(out.applied, true);
    assert.equal(store.instanceState().activeRuleVersion, 2);
    const t = store.getTransition(key)!;
    assert.equal(t.fromVersion, 1);
    assert.equal(t.toVersion, 2);
    assert.equal(t.ackedAt, null);
    assert.equal(store.applyEventCount(key), 1);
    assert.equal(store.allTransitions().filter((x) => x.key === key).length, 1);
    // 应用时活动登记 = 36 条种子 - 已注销 ep-02 + 故障前登记的 offline-ep = 36
    const qCount = (
      store.db
        .prepare("SELECT COUNT(*) AS c FROM work_queue WHERE release_id='rel-test' AND kind='switch'")
        .get() as { c: number }
    ).c;
    assert.equal(qCount, 36);
  });

  it('同一 key 重放/崩溃重放不第二次生效、不重复入队（本地只生效一次）', () => {
    const again = store.applyTransition({
      key,
      releaseId: 'rel-test',
      instanceId: inst,
      kind: 'switch',
      toVersion: 2,
      rules: rulesV2,
    });
    assert.equal(again.alreadyApplied, true);
    assert.equal(store.applyEventCount(key), 1);
    assert.equal(
      (store.db.prepare("SELECT COUNT(*) AS c FROM transition_log WHERE key=?").get(key) as { c: number }).c,
      1,
    );
    assert.equal(
      (store.db
        .prepare("SELECT COUNT(*) AS c FROM work_queue WHERE release_id='rel-test' AND kind='switch'")
        .get() as { c: number }).c,
      36,
    );
  });

  it('重归类硬上限 32：多连接并发 drain 也不突破', async () => {
    const other = new InstanceLocalStore(join(dir, 'inst-x.sqlite'), inst);
    const conns = [store, other];
    await Promise.all(
      conns.map(async (c) => {
        for (let i = 0; i < 6; i++) {
          c.drainQueue('rel-test', 'switch');
          await new Promise((r) => setImmediate(r));
        }
      }),
    );
    assert.equal(store.workLogged('rel-test', 'switch'), BUDGET);
    assert.ok(store.workLogged('rel-test', 'switch') <= BUDGET);
    other.close();
  });

  it('关闭重开（故障中重启）后台账、版本与已确认变更全部可见，outbox 仍待补确认', () => {
    store.close();
    const reopened = new InstanceLocalStore(join(dir, 'inst-x.sqlite'), inst);
    try {
      assert.equal(reopened.instanceState().activeRuleVersion, 2);
      assert.equal(reopened.getEndpoint('offline-ep')?.labels.env, 'canary');
      assert.notEqual(reopened.getEndpoint('ep-02')!.deregisteredAt, null);
      assert.equal(reopened.getTransition(key)?.ackedAt, null);
      assert.equal(reopened.pendingAcks().length, 1);
      // 补确认后 outbox 清除
      reopened.markAcked(key);
      assert.equal(reopened.pendingAcks().length, 0);
      // ep-01 标签在第一个用例被整体改为 {tier:'gpu',tagged:'yes'}，v2 下命中 v2-gpu
      const cls = reopened.classifyEndpoint('ep-01');
      assert.equal(cls.ruleVersion, 2);
      assert.equal(cls.group, 'gpu-pool');
      assert.equal(cls.matchedRule, 'v2-gpu');
    } finally {
      reopened.close();
    }
  });
});

describe('发布状态库：批次栅栏 + 幂等确认 + 暂停 + 各自基准回退', () => {
  let dir: string;
  let hub: ReleaseStore;

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-hub-'));
    hub = new ReleaseStore(join(dir, 'release.sqlite'));
    // 与真实演示一致：先提交规则 v1 目录，发布携带的 v2 规则才会成为版本 2
    hub.addRuleVersion(rulesV1, '初始规则 v1');
  });

  after(() => {
    hub.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('两批发布：暂停不放行；继续后前批全部确认才推进下一批；ack 按 key 幂等', () => {
    const rel = hub.createRelease({
      rules: rulesV2,
      batches: [['inst-a', 'inst-b'], ['inst-c', 'inst-d']],
      baseVersion: 1,
    });
    const R = rel.releaseId;
    assert.equal(rel.targetVersion, 2);

    hub.pause();
    assert.equal(hub.tick().startsWith('paused'), true);
    // 暂停态没有任何命令可取
    assert.equal(hub.pollCommand('inst-a'), null);

    hub.resume();
    assert.equal(hub.tick(), 'activated-batch:0');
    const cmdA = hub.pollCommand('inst-a')!;
    assert.equal(cmdA.key, `${R}:inst-a:switch`);
    assert.equal(cmdA.toVersion, 2);
    assert.ok(cmdA.rules && cmdA.rules.length === 2);
    // a 确认后第一批仍未收尾（b 未确认）
    assert.deepEqual(hub.recordAck({
      key: cmdA.key, releaseId: R, instanceId: 'inst-a', kind: 'switch',
      fromVersion: 1, toVersion: 2, appliedAt: new Date().toISOString(),
    }), { ok: true, duplicate: false });
    assert.equal(hub.status(R)!.batches[0]!.state, 'active');

    // 重复 ack 幂等
    const dup = hub.recordAck({
      key: cmdA.key, releaseId: R, instanceId: 'inst-a', kind: 'switch',
      fromVersion: 1, toVersion: 2, appliedAt: new Date().toISOString(),
    });
    assert.equal(dup.duplicate, true);

    const keyB = `${R}:inst-b:switch`;
    hub.recordAck({ key: keyB, releaseId: R, instanceId: 'inst-b', kind: 'switch', fromVersion: 1, toVersion: 2, appliedAt: new Date().toISOString() });
    // 最后一个确认在 ack 事务内收尾第一批；tick 发现已收尾即推进第二批
    assert.equal(hub.status(R)!.batches[0]!.state, 'done');
    assert.equal(hub.tick(), 'advanced-batch:1');
    assert.equal(hub.status(R)!.currentBatch, 1);

    for (const id of ['inst-c', 'inst-d']) {
      const key = `${R}:${id}:switch`;
      hub.recordAck({ key, releaseId: R, instanceId: id, kind: 'switch', fromVersion: 1, toVersion: 2, appliedAt: new Date().toISOString() });
    }
    assert.equal(hub.tick(), 'complete');
    assert.equal(hub.status(R)!.state, 'complete');
    const stamps = hub.batchTimestamps(R);
    assert.ok(stamps[0]!.doneAt! <= stamps[1]!.activatedAt!);
  });

  it('回退为每个已确认实例生成各自 base 的 rollback 命令，全部确认后 reverted', () => {
    const st = hub.createRollback();
    const R = st.id;
    assert.equal(st.state, 'reverting');
    for (const id of ['inst-a', 'inst-b', 'inst-c', 'inst-d']) {
      const cmd = hub.pollCommand(id)!;
      assert.equal(cmd.kind, 'rollback');
      assert.equal(cmd.toVersion, 1); // 各自本次发布前版本
      assert.equal(cmd.key, `${R}:${id}:rollback`);
      hub.recordAck({
        key: cmd.key, releaseId: R, instanceId: id, kind: 'rollback',
        fromVersion: 2, toVersion: 1, appliedAt: new Date().toISOString(),
      });
    }
    assert.equal(hub.status(R)!.state, 'reverted');
    assert.notEqual(hub.status(R)!.revertedAt, null);
    // 回退完成后不再下发命令
    assert.equal(hub.pollCommand('inst-a'), null);
  });
});

describe('HTTP 协议端到端：实例节拍 pull→落盘→drain→ack，回退跨节拍补足预算', () => {
  let dir: string;
  let hub: ReleaseHub;
  let inst: DirectoryInstance;
  let hubPort = 0;
  let instPort = 0;

  before(async () => {
    dir = mkdtempSync(join(tmpdir(), 'sd-e2e-'));
    const seed = new InstanceLocalStore(join(dir, 'inst-a.sqlite'), 'inst-a');
    seedInstance(seed, 36);
    seed.close();

    hub = new ReleaseHub(join(dir, 'release.sqlite'), 1000, false);
    hubPort = await hub.start(0);
    hub.store.addRuleVersion(rulesV1, '初始规则 v1');
    inst = new DirectoryInstance('inst-a', join(dir, 'inst-a.sqlite'), `http://127.0.0.1:${hubPort}`, 1000, false);
    instPort = await inst.start(0);

    hub.store.createRelease({ rules: rulesV2, batches: [['inst-a']], baseVersion: 1 });
    hub.store.tick();
  });

  after(async () => {
    inst.stop();
    hub.stop();
    await new Promise((r) => setTimeout(r, 100));
    rmSync(dir, { recursive: true, force: true });
  });

  it('一个节拍完成切换落盘、32 条重归类与确认；再节拍幂等空转', async () => {
    const res = await fetch(`http://127.0.0.1:${instPort}/worker/tick`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{}',
    });
    const body = (await res.json()) as { actions: string[] };
    assert.ok(body.actions.some((a) => a.startsWith('applied:switch->v2')), body.actions.join(','));
    assert.ok(body.actions.includes('drained:switch=32'), body.actions.join(','));
    assert.ok(body.actions.some((a) => a.includes('acked:')), body.actions.join(','));
    const state = (await (await fetch(`http://127.0.0.1:${instPort}/state`)).json()) as {
      activeRuleVersion: number;
      pendingAcks: number;
    };
    assert.equal(state.activeRuleVersion, 2);
    assert.equal(state.pendingAcks, 0);
    hub.store.tick();
    assert.equal(hub.store.status()!.state, 'complete');

    const again = (await (await fetch(`http://127.0.0.1:${instPort}/worker/tick`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
    })).json()) as { actions: string[] };
    assert.deepEqual(again.actions, ['idle']);
  });

  it('回退：drainLimit=10 先处理 10 条，后续节拍补足到 32 且版本恢复 v1', async () => {
    hub.store.createRollback();
    const first = await (await fetch(`http://127.0.0.1:${instPort}/worker/tick`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ drainLimit: 10 }),
    })).json() as { actions: string[] };
    assert.ok(first.actions.some((a) => a.startsWith('applied:rollback->v1')), first.actions.join(','));
    assert.ok(first.actions.includes('drained:rollback=10'));
    assert.equal(inst.store.workLogged(hub.store.status()!.id, 'rollback'), 10);
    assert.equal(inst.store.instanceState().activeRuleVersion, 1);

    await fetch(`http://127.0.0.1:${instPort}/worker/tick`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
    });
    const R = hub.store.status()!.id;
    assert.equal(inst.store.workLogged(R, 'rollback'), BUDGET);
    assert.equal(hub.store.status()!.state, 'reverted');
    assert.equal(inst.store.applyEventCount(`${R}:inst-a:rollback`), 1);
  });
});
