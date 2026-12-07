import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { BUDGET, DirectoryDB } from './db.js';
import { classify, matchRule, validateRules } from './rules.js';
import { writeLegacyFixture, LEGACY_RELEASE_ID } from './legacy-fixture.js';
import type { GroupRule } from './types.js';

const rules: GroupRule[] = [
  { name: 'gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'gpu-canary', match: { tier: 'gpu', env: 'canary' }, group: 'gpu-canary' },
];

const rulesV2: GroupRule[] = [
  { name: 'v2-canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'v2-edge', match: { zone: 'edge' }, group: 'edge' },
  { name: 'v2-gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
];

describe('规则匹配', () => {
  it('按数组顺序返回第一条命中规则（优先级）', () => {
    // 同时命中 gpu 和 gpu-canary，但 gpu 在前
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

describe('目录实例与查询预算', () => {
  let dir: string;
  let db: DirectoryDB;
  const inst = 'inst-unit';

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-test-'));
    db = new DirectoryDB(join(dir, 't.sqlite'));
    db.addRuleVersion(rules, 'unit');
    for (let i = 0; i < 100; i++) {
      db.register(inst, {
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

  it('登记/标签更新/注销独立提交并保留历史', () => {
    db.updateLabels(inst, 'ep-1', { tier: 'gpu', tagged: 'yes' });
    assert.equal(db.getEndpoint(inst, 'ep-1')!.labels.tagged, 'yes');
    db.deregister(inst, 'ep-3');
    assert.notEqual(db.getEndpoint(inst, 'ep-3')!.deregisteredAt, null);
    // 注销后同 id 可重新登记
    db.register(inst, { id: 'ep-3', address: '10.0.0.3:2', labels: {} });
    assert.equal(db.getEndpoint(inst, 'ep-3')!.deregisteredAt, null);
  });

  it('查询 inspected 不超过 返回条数 + 32', () => {
    const limit = 5;
    const q = db.queryGroup(inst, 'gpu-pool', limit);
    assert.equal(q.ruleVersion, 1);
    assert.equal(q.members.length, limit);
    assert.ok(q.inspected <= limit + BUDGET, `inspected=${q.inspected}`);
    // 成员与版本同快照
    assert.ok(q.members.every((m) => m.matchedRule === 'gpu'));
  });

  it('空组查询在 32 条非成员后停止', () => {
    const q = db.queryGroup(inst, 'missing-group', 10);
    assert.equal(q.members.length, 0);
    assert.equal(q.inspected, BUDGET);
  });

  it('并发多连接 drain 同一队列，总重新归类不超过 32', async () => {
    const other = new DirectoryDB(join(dir, 't.sqlite'));
    const rel = other.createRelease({
      rules: [
        { name: 'new', match: { tier: 'gpu' }, group: 'gpu-pool' },
        { name: 'canary2', match: { env: 'canary' }, group: 'canary' },
      ],
      batches: [[inst]],
    });
    // 控制端节拍只放行批次；目标实例自己确认后才入切换队列
    assert.equal(other.tick(), 'released:batch0');
    const confirmed = other.confirmOwnPending(inst);
    assert.equal(confirmed.status, 'confirmed');
    const conns = [db, other, new DirectoryDB(join(dir, 't.sqlite'))];
    await Promise.all(
      conns.map(async (c) => {
        for (let i = 0; i < 5; i++) {
          c.drainQueue(rel.releaseId, inst, 'switch');
          await new Promise((r) => setImmediate(r));
        }
      }),
    );
    assert.equal(db.workLogged(rel.releaseId, inst, 'switch'), BUDGET);
    conns[2]!.close();
    other.close();
  });
});

describe('目标实例自确认与批次栅栏', () => {
  let dir: string;
  let db: DirectoryDB;

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-confirm-'));
    db = new DirectoryDB(join(dir, 'fence.sqlite'));
    db.addRuleVersion(rules, 'v1 初始');
    db.register('inst-a', { id: 'a-1', address: '10.1.0.1:1', labels: { env: 'canary' } });
    db.register('inst-b', { id: 'b-1', address: '10.1.0.2:1', labels: { tier: 'gpu' } });
  });

  after(() => {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('控制端只放行不写版本；其他实例不能代确认；错误栅栏令牌被拒', () => {
    const rel = db.createRelease({ rules: rulesV2, batches: [['inst-a'], ['inst-b']] });
    // 控制端节拍放行第一批
    assert.equal(db.tick(), 'released:batch0');
    const statusAfterDispatch = db.releaseStatus(rel.releaseId)!;
    const aInfo = statusAfterDispatch.batches[0]!.instances[0]!;
    assert.equal(aInfo.state, 'dispatched');
    assert.ok(aInfo.assignmentToken);
    // 发布端/控制端节拍没有替 inst-a 切版本
    assert.equal(db.instanceState('inst-a').activeRuleVersion, 1);
    assert.equal(db.listConfirmations(rel.releaseId).length, 0);

    // inst-b 的节拍只能处理自己：没有属于它的派发，不能代 inst-a 确认
    assert.equal(db.instanceTick('inst-b'), 'idle');
    assert.equal(db.instanceState('inst-a').activeRuleVersion, 1);
    assert.equal(db.releaseStatus(rel.releaseId)!.batches[0]!.instances[0]!.state, 'dispatched');

    // 迟到/错误令牌不能确认当前派发
    const stale = db.submitConfirmation({
      releaseId: rel.releaseId,
      instanceId: 'inst-a',
      fenceToken: aInfo.assignmentToken + '-late',
    });
    assert.equal(stale.status, 'rejected');
    assert.equal(stale.reason, 'stale-fence');
    assert.equal(db.releaseStatus(rel.releaseId)!.batches[0]!.instances[0]!.state, 'dispatched');

    // 不存在的实例不能确认
    const ghost = db.submitConfirmation({
      releaseId: rel.releaseId,
      instanceId: 'inst-ghost',
    });
    assert.equal(ghost.status, 'rejected');

    // 目标实例自己确认：实际生效版本变为 v2，审计确认人就是它自己
    const ok = db.confirmOwnPending('inst-a');
    assert.equal(ok.status, 'confirmed');
    assert.equal(ok.version, 2);
    assert.equal(ok.previousVersion, 1);
    assert.equal(db.instanceState('inst-a').activeRuleVersion, 2);
    const confs = db.listConfirmations(rel.releaseId);
    assert.equal(confs.length, 1);
    assert.equal(confs[0]!.confirmedBy, 'inst-a');
    assert.equal(confs[0]!.observedVersion, 2);

    // 重复/崩溃后重启再确认：幂等，不重复写
    const again = db.confirmOwnPending('inst-a');
    assert.equal(again.status, 'already-confirmed');
    assert.equal(db.listConfirmations(rel.releaseId).length, 1);

    // 收尾 R1，避免影响后续用例创建新发布
    assert.equal(db.tick(), 'released:batch1'); // 第一批 [inst-a] 已确认 -> 放行第二批 [inst-b]
    assert.equal(db.confirmOwnPending('inst-b').status, 'confirmed');
    assert.equal(db.tick(), 'complete');
  });

  it('暂停时已放行批次可由目标实例收尾，下一批等确认齐全且未暂停才放行', () => {
    // 上一个用例已把 R1 推进到 batch0 确认；这里直接用新发布验证暂停闸门
    const rel = db.createRelease({ rules: rulesV2, batches: [['inst-a', 'inst-b']] });
    assert.equal(db.tick(), 'released:batch0'); // 单批、两实例同时放行
    db.pauseRelease();
    // 暂停态控制端节拍：批次已 released 且确认未齐 -> 等待确认（不放行任何新批次）
    assert.match(db.tick(), /waiting-confirm:0\/2/);
    // 暂停不阻止已放行批次的目标实例自行确认
    assert.equal(db.confirmOwnPending('inst-a').status, 'confirmed');
    assert.equal(db.confirmOwnPending('inst-b').status, 'confirmed');
    // 确认齐全后控制端收尾；没有下一批 -> 发布 complete（收尾不受暂停阻挡）
    assert.equal(db.tick(), 'complete');
    assert.equal(db.releaseStatus(rel.releaseId)!.state, 'complete');
    assert.deepEqual(
      db.listConfirmations(rel.releaseId).map((c) => c.instanceId).sort(),
      ['inst-a', 'inst-b'],
    );
  });

  it('多批次：暂停挡住第二批，恢复且第一批确认齐全后才放行', () => {
    const rel = db.createRelease({ rules: rulesV2, batches: [['inst-a'], ['inst-b']] });
    assert.equal(db.tick(), 'released:batch0');
    assert.equal(db.confirmOwnPending('inst-a').status, 'confirmed');
    db.pauseRelease();
    const action = db.tick();
    assert.equal(action, 'batch-done-paused:0');
    const st = db.releaseStatus(rel.releaseId)!;
    assert.equal(st.batches[0]!.state, 'done');
    assert.equal(st.batches[1]!.state, 'pending');
    assert.equal(st.batches[1]!.instances[0]!.state, 'pending');
    // inst-b 仍停留在本轮发布前的基准版本（上一轮发布留下的版本），未被代切
    assert.equal(
      db.instanceState('inst-b').activeRuleVersion,
      st.batches[1]!.instances[0]!.baseVersion,
    );
    // 暂停期间 inst-b 没有可确认的派发
    assert.equal(db.confirmOwnPending('inst-b').status, 'no-assignment');

    db.resumeRelease();
    assert.equal(db.tick(), 'released:batch1');
    assert.equal(db.releaseStatus(rel.releaseId)!.batches[1]!.instances[0]!.state, 'dispatched');
    assert.equal(db.confirmOwnPending('inst-b').status, 'confirmed');
    assert.equal(db.tick(), 'complete');
  });

  it('两轮发布 created_at 相同也按 round_seq 隔离，上一轮迟到操作不影响新一轮', () => {
    const fenceDir = mkdtempSync(join(tmpdir(), 'sd-round-'));
    const fenceDb = new DirectoryDB(join(fenceDir, 'round.sqlite'));
    try {
      fenceDb.addRuleVersion(rules, 'v1');
      for (let i = 0; i < 6; i++) {
        fenceDb.register('inst-fence', {
          id: `fep-${i}`,
          address: `10.9.0.${i}:1`,
          labels: { tier: i % 2 ? 'gpu' : 'std' },
        });
      }
      const r1 = fenceDb.createRelease({ rules: rulesV2, batches: [['inst-fence']] });
      fenceDb.tick();
      assert.equal(fenceDb.confirmOwnPending('inst-fence').status, 'confirmed');
      fenceDb.drainQueue(r1.releaseId, 'inst-fence', 'switch');
      assert.equal(fenceDb.tick(), 'complete');

      // 第二轮（目标 v3）
      const r2 = fenceDb.createRelease({
        rules: [{ name: 'v3-only', match: { tier: 'gpu' }, group: 'gpu-pool' }],
        batches: [['inst-fence']],
      });
      assert.equal(r2.roundSeq, r1.roundSeq + 1);
      fenceDb.tick(); // 放行第二轮
      // 强制两轮 created_at 完全相同（模拟同毫秒/时钟回拨）
      const sameTs = '2026-12-07T08:00:00.000Z';
      fenceDb.db
        .prepare('UPDATE releases SET created_at=? WHERE release_id IN (?,?)')
        .run(sameTs, r1.releaseId, r2.releaseId);

      // latest 必须按单调轮次号取到第二轮，而不是被相同时间戳误导
      assert.equal(fenceDb.latestRelease()?.release_id, r2.releaseId);

      const token2 = fenceDb
        .releaseStatus(r2.releaseId)!
        .batches[0]!.instances[0]!.assignmentToken!;
      // 上一轮的迟到令牌/操作不能确认第二轮派发
      const late = fenceDb.submitConfirmation({
        releaseId: r2.releaseId,
        instanceId: 'inst-fence',
        fenceToken: 'r1-old-late-token',
      });
      assert.equal(late.status, 'rejected');
      assert.equal(late.reason, 'stale-fence');
      assert.equal(fenceDb.instanceState('inst-fence').activeRuleVersion, 2);

      // 重放上一轮的确认提交：幂等返回 already-confirmed，不得把版本回写到旧目标
      const replayR1 = fenceDb.submitConfirmation({
        releaseId: r1.releaseId,
        instanceId: 'inst-fence',
        fenceToken: 'anything',
      });
      assert.equal(replayR1.status, 'already-confirmed');
      assert.equal(fenceDb.instanceState('inst-fence').activeRuleVersion, 2);
      assert.equal(fenceDb.listConfirmations(r1.releaseId).length, 1);

      // 第二轮目标实例用自己当前令牌确认 -> v3
      const ok2 = fenceDb.confirmOwnPending('inst-fence');
      assert.equal(ok2.status, 'confirmed');
      assert.equal(ok2.version, 3);
      assert.equal(fenceDb.instanceState('inst-fence').activeRuleVersion, 3);
      const c2 = fenceDb.listConfirmations(r2.releaseId);
      assert.equal(c2.length, 1);
      assert.equal(c2[0]!.fenceToken, token2);
      assert.notEqual(c2[0]!.fenceToken, fenceDb.listConfirmations(r1.releaseId)[0]!.fenceToken);

      // 队列按发布轮次隔离计数
      fenceDb.drainQueue(r2.releaseId, 'inst-fence', 'switch');
      assert.equal(fenceDb.workLogged(r1.releaseId, 'inst-fence', 'switch'), 6);
      assert.equal(fenceDb.workLogged(r2.releaseId, 'inst-fence', 'switch'), 6);
      assert.equal(fenceDb.tick(), 'complete');
    } finally {
      fenceDb.close();
      rmSync(fenceDir, { recursive: true, force: true });
    }
  });
});

describe('旧库升级迁移', () => {
  it('保留生效版本/暂停/目录数据，进行中的旧切换须经对应实例确认才可放行', () => {
    const dir = mkdtempSync(join(tmpdir(), 'sd-legacy-'));
    const legacyPath = join(dir, 'legacy.sqlite');
    const fixture = writeLegacyFixture(legacyPath);
    try {
      const db = new DirectoryDB(legacyPath); // 构造即迁移
      // 1) 旧库关键状态原样保留
      assert.equal(db.releaseStatus(LEGACY_RELEASE_ID)!.paused, true);
      assert.equal(db.instanceState('inst-a').activeRuleVersion, fixture.activeVersions['inst-a']);
      assert.equal(db.instanceState('inst-b').activeRuleVersion, fixture.activeVersions['inst-b']);
      assert.equal(db.instanceState('inst-c').activeRuleVersion, 1);
      assert.equal(
        db.listEndpoints('inst-a').filter((e) => e.deregisteredAt === null).length,
        fixture.endpointCounts['inst-a'],
      );
      assert.equal(
        db.listEndpoints('inst-b').filter((e) => e.deregisteredAt === null).length,
        fixture.endpointCounts['inst-b'],
      );

      const st0 = db.releaseStatus(LEGACY_RELEASE_ID)!;
      const a0 = st0.batches[0]!.instances.find((i) => i.instanceId === 'inst-a')!;
      const b0 = st0.batches[0]!.instances.find((i) => i.instanceId === 'inst-b')!;
      // 2) 旧的 switched/active 记录不被新栅栏信任，降级为 dispatched+legacy
      assert.equal(a0.state, 'dispatched');
      assert.equal(a0.legacy, true);
      assert.ok(a0.assignmentToken);
      assert.equal(b0.state, 'dispatched');
      assert.equal(b0.legacy, true);
      assert.equal(st0.batches[0]!.state, 'released');
      assert.equal(st0.batches[1]!.state, 'pending');
      assert.equal(db.listConfirmations(LEGACY_RELEASE_ID).length, 0);
      assert.equal(st0.roundSeq, 1);

      // 3) 控制端不会把旧记录当确认：暂停中只报等待 0/2
      assert.equal(db.tick(), 'waiting-confirm:0/2');
      assert.equal(db.instanceState('inst-a').activeRuleVersion, 2);

      // 4) 对应实例逐一自确认：inst-a 实际已是 v2（保留的生效版本，切换前读数即 2），
      //    inst-b 由自己在确认事务里从 v1 切到 v2
      const ca = db.confirmOwnPending('inst-a');
      assert.equal(ca.status, 'confirmed');
      assert.equal(ca.previousVersion, 2);
      const cb = db.confirmOwnPending('inst-b');
      assert.equal(cb.status, 'confirmed');
      assert.equal(cb.previousVersion, 1);
      assert.equal(db.instanceState('inst-b').activeRuleVersion, 2);
      const confs = db.listConfirmations(LEGACY_RELEASE_ID);
      assert.deepEqual(
        confs.map((c) => c.confirmedBy).sort(),
        ['inst-a', 'inst-b'],
      );

      // 5) 暂停态收尾第一批，但第二批（旧 pending）仍不放行
      assert.equal(db.tick(), 'batch-done-paused:0');
      const st1 = db.releaseStatus(LEGACY_RELEASE_ID)!;
      assert.equal(st1.batches[0]!.state, 'done');
      assert.equal(st1.batches[1]!.state, 'pending');
      assert.equal(db.instanceState('inst-c').activeRuleVersion, 1);

      // 6) 恢复后第二批经对应实例确认，发布完成
      db.resumeRelease();
      assert.equal(db.tick(), 'released:batch1');
      assert.equal(db.confirmOwnPending('inst-c').status, 'confirmed');
      assert.equal(db.confirmOwnPending('inst-d').status, 'confirmed');
      assert.equal(db.tick(), 'complete');
      db.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
