import type { GroupRule, Labels } from './types.js';

/**
 * 按规则的优先顺序（数组顺序）返回第一条命中的规则；
 * 全部未命中时返回 null，调用方将端点归入默认组。
 */
export function matchRule(rules: GroupRule[], labels: Labels): GroupRule | null {
  for (const rule of rules) {
    let hit = true;
    for (const [key, value] of Object.entries(rule.match)) {
      if (labels[key] !== value) {
        hit = false;
        break;
      }
    }
    if (hit) return rule;
  }
  return null;
}

/** 计算端点在给定规则集下所属的组（默认组由调用方传入） */
export function classify(
  rules: GroupRule[],
  labels: Labels,
  defaultGroup: string,
): { group: string; matchedRule: string | null } {
  const rule = matchRule(rules, labels);
  return rule
    ? { group: rule.group, matchedRule: rule.name }
    : { group: defaultGroup, matchedRule: null };
}

/** 简单规则校验，拒绝重复规则名与空组名 */
export function validateRules(rules: GroupRule[]): void {
  const names = new Set<string>();
  for (const r of rules) {
    if (!r.name || typeof r.name !== 'string') {
      throw new Error('规则必须包含非空 name');
    }
    if (names.has(r.name)) throw new Error(`规则名重复: ${r.name}`);
    names.add(r.name);
    if (!r.group) throw new Error(`规则 ${r.name} 的 group 不能为空`);
    if (!r.match || typeof r.match !== 'object') {
      throw new Error(`规则 ${r.name} 的 match 必须是标签对象`);
    }
  }
}
