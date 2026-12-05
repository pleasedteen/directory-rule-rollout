import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { BUDGET, DirectoryDB } from './db.js';
import { classify, matchRule, validateRules } from './rules.js';
import type { GroupRule } from './types.js';

const rules: GroupRule[] = [
  { name: 'gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'gpu-canary', match: { tier: 'gpu', env: 'canary' }, group: 'gpu-canary' },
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
    other.tick(); // 激活实例并入队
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
