import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { classify, matchRule, validateRules } from './rules.js';
import { BUDGET, InstanceLocalStore } from './local-store.js';
import type { GroupRule } from './types.js';

const rules: GroupRule[] = [
  { name: 'gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'gpu-canary', match: { tier: 'gpu', env: 'canary' }, group: 'gpu-canary' },
];

describe('规则匹配：优先级 / 默认组 / 校验', () => {
  it('按数组顺序返回第一条命中规则（优先级）', () => {
    // 同时命中 gpu 和 gpu-canary，但 gpu 在前
    assert.equal(matchRule(rules, { tier: 'gpu', env: 'canary' })?.name, 'gpu');
    assert.equal(matchRule(rules, { env: 'canary' })?.name, 'canary');
  });

  it('全部未命中返回 null，classify 落入默认组', () => {
    assert.equal(matchRule(rules, { tier: 'std' }), null);
    assert.deepEqual(classify(rules, { tier: 'std' }, 'default'), {
      group: 'default',
      matchedRule: null,
    });
  });

  it('空 match 条件匹配任意端点', () => {
    const catchAll: GroupRule[] = [{ name: 'catch-all', match: {}, group: 'everything' }];
    assert.equal(matchRule(catchAll, { whatever: 'x' })?.name, 'catch-all');
  });

  it('拒绝重复规则名与空组名', () => {
    assert.throws(() =>
      validateRules([
        { name: 'dup', match: { a: '1' }, group: 'g1' },
        { name: 'dup', match: { a: '2' }, group: 'g2' },
      ] as GroupRule[]));
    assert.throws(() => validateRules([{ name: 'x', match: {}, group: '' }]));
  });
});

describe('实例本地库查询预算与快照一致性', () => {
  let dir: string;
  let store: InstanceLocalStore;
  const inst = 'inst-budget';

  before(() => {
    dir = mkdtempSync(join(tmpdir(), 'sd-budget-'));
    store = new InstanceLocalStore(join(dir, 't.sqlite'), inst);
    store.addRuleVersion(rules, 'unit');
    for (let i = 0; i < 100; i++) {
      store.register({
        id: `ep-${i}`,
        address: `10.0.0.${i}:1`,
        labels: i % 2 === 0 ? { tier: 'gpu' } : { tier: 'std' },
      });
    }
  });

  after(() => {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it('查询 inspected 不超过 返回条数 + 32，成员与版本同快照', () => {
    const q = store.queryGroup('gpu-pool', 5);
    assert.equal(q.ruleVersion, 1);
    assert.equal(q.members.length, 5);
    assert.ok(q.inspected <= 5 + BUDGET, `inspected=${q.inspected}`);
    assert.ok(q.members.every((m) => m.matchedRule === 'gpu'));
  });

  it('空组查询在恰好 32 条非成员后停止', () => {
    const q = store.queryGroup('missing-group', 10);
    assert.equal(q.members.length, 0);
    assert.equal(q.inspected, BUDGET);
  });

  it('登记/改标/注销独立提交并保留历史，注销后同 id 可重新登记', () => {
    store.updateLabels('ep-1', { tier: 'gpu', tagged: 'yes' });
    assert.equal(store.getEndpoint('ep-1')!.labels.tagged, 'yes');
    store.deregister('ep-3');
    assert.notEqual(store.getEndpoint('ep-3')!.deregisteredAt, null);
    store.register({ id: 'ep-3', address: '10.0.0.3:2', labels: {} });
    assert.equal(store.getEndpoint('ep-3')!.deregisteredAt, null);
  });
});
