import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * 生成演示用的本地数据：
 * - rules-v1.json / rules-v2.json 两个规则版本
 * - endpoints-<实例>.json：每个实例 40 条登记（超过 32，用于展示分批重归类上限）
 * 规则按数组顺序优先匹配，第一条命中者决定分组；都不命中进入 default 组。
 */
const outDir = join(import.meta.dirname, '..', 'data');
mkdirSync(outDir, { recursive: true });

const rulesV1 = [
  { name: 'v1-gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'v1-canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'v1-eu', match: { region: 'eu' }, group: 'eu' },
];

const rulesV2 = [
  // v2 调整优先级：canary 提前，并新增 edge 组、给 gpu 加区域条件
  { name: 'v2-canary', match: { env: 'canary' }, group: 'canary' },
  { name: 'v2-edge', match: { zone: 'edge' }, group: 'edge' },
  { name: 'v2-gpu-eu', match: { tier: 'gpu', region: 'eu' }, group: 'gpu-eu' },
  { name: 'v2-gpu', match: { tier: 'gpu' }, group: 'gpu-pool' },
  { name: 'v2-eu', match: { region: 'eu' }, group: 'eu' },
];

writeFileSync(join(outDir, 'rules-v1.json'), JSON.stringify(rulesV1, null, 2));
writeFileSync(join(outDir, 'rules-v2.json'), JSON.stringify(rulesV2, null, 2));
writeFileSync(
  join(outDir, 'release-v2.json'),
  JSON.stringify(
    {
      note: '两批发布 v2：第一批 inst-a/inst-b，第二批 inst-c/inst-d',
      rules: rulesV2,
      batches: [
        ['inst-a', 'inst-b'],
        ['inst-c', 'inst-d'],
      ],
    },
    null,
    2,
  ),
);

const regions = ['us', 'eu', 'ap'];
const tiers = ['std', 'gpu'];
const envs = ['prod', 'canary'];
const zones = ['core', 'edge'];

const instances = ['inst-a', 'inst-b', 'inst-c', 'inst-d'];

// 发布端据此向各实例投递动作（每个实例一个独立进程、一个独立 SQLite 文件）
const instanceUrls: Record<string, string> = {};
instances.forEach((inst, i) => {
  instanceUrls[inst] = `http://127.0.0.1:${9100 + i}`;
});
writeFileSync(join(outDir, 'instances.json'), JSON.stringify(instanceUrls, null, 2));

for (const inst of instances) {
  const endpoints = Array.from({ length: 40 }, (_, i) => {
    const id = `${inst}-ep-${String(i + 1).padStart(2, '0')}`;
    return {
      id,
      address: `10.${i + 1}.0.${(i * 7) % 250 + 1}:8443`,
      labels: {
        region: regions[i % regions.length]!,
        tier: tiers[i % tiers.length]!,
        env: envs[i % envs.length]!,
        zone: zones[i % zones.length]!,
        instance: inst,
      },
    };
  });
  writeFileSync(
    join(outDir, `endpoints-${inst}.json`),
    JSON.stringify({ instance: inst, endpoints }, null, 2),
  );
}

console.log(`数据已生成到 ${outDir}`);
console.log(`规则版本: rules-v1.json (${rulesV1.length} 条), rules-v2.json (${rulesV2.length} 条)`);
console.log(`实例数据: ${instances.map((i) => `endpoints-${i}.json (40 条)`).join(', ')}`);
console.log(`实例地址: instances.json (${instances.length} 个实例)`);
