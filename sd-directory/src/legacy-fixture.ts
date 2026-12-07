import { DatabaseSync } from 'node:sqlite';
import { mkdirSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

/**
 * 构造一个【旧版本（schema v1）】SQLite 库，用于验证升级迁移：
 * - 旧表结构：releases / release_instances 没有 round_seq、fence_token、
 *   assignment_token、confirmed_* 等列，也没有 instance_confirmations 表；
 * - 保留生效版本（inst-a 已被旧节拍代写切到 v2，inst-b 仍在 v1）、
 *   暂停状态（paused=1）、每实例的端点与 snapshot_log 等已确认目录数据；
 * - 进行中的旧切换记录：inst-a='switched'、inst-b='active'（第一批），
 *   inst-c/inst-d='pending'（第二批）。升级后旧记录必须经对应实例重新自确认。
 *
 * 该函数只用 node:sqlite 直接写旧 DDL，不经过新版 DirectoryDB，
 * 以保证喂给迁移逻辑的确实是“旧库”。
 */
export const LEGACY_RELEASE_ID = 'rel-legacy-20260101';
export const LEGACY_TS = '2026-01-01T00:00:00.000Z';

export interface LegacyFixtureSummary {
  dbPath: string;
  endpointCounts: Record<string, number>;
  snapshotCounts: Record<string, number>;
  activeVersions: Record<string, number>;
  paused: boolean;
  releaseId: string;
}

export function writeLegacyFixture(dbPath: string): LegacyFixtureSummary {
  mkdirSync(dirname(dbPath), { recursive: true });
  const dataDir = join(import.meta.dirname, '..', 'data');
  const rulesV1 = readFileSync(join(dataDir, 'rules-v1.json'), 'utf8');
  const rulesV2 = readFileSync(join(dataDir, 'rules-v2.json'), 'utf8');

  const raw = new DatabaseSync(dbPath);
  try {
    // 与升级前 src/db.ts 的 initSchema 完全一致的旧结构
    raw.exec(`
CREATE TABLE meta(
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
);
CREATE TABLE rule_versions(
  version INTEGER PRIMARY KEY,
  rules_json TEXT NOT NULL,
  note TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE endpoints(
  instance_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  address TEXT NOT NULL,
  labels_json TEXT NOT NULL,
  seq INTEGER NOT NULL,
  registered_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  deregistered_at TEXT,
  PRIMARY KEY(instance_id, endpoint_id)
);
CREATE INDEX idx_endpoints_inst_seq ON endpoints(instance_id, seq);
CREATE TABLE snapshot_log(
  snapshot INTEGER PRIMARY KEY AUTOINCREMENT,
  instance_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  ref TEXT,
  at TEXT NOT NULL
);
CREATE TABLE dir_state(
  instance_id TEXT PRIMARY KEY,
  active_rule_version INTEGER NOT NULL,
  last_snapshot INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL
);
CREATE TABLE releases(
  release_id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  paused INTEGER NOT NULL DEFAULT 0,
  base_version INTEGER NOT NULL,
  target_version INTEGER NOT NULL,
  current_batch INTEGER NOT NULL DEFAULT -1,
  note TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE release_batches(
  release_id TEXT NOT NULL,
  batch_index INTEGER NOT NULL,
  state TEXT NOT NULL,
  activated_at TEXT,
  done_at TEXT,
  PRIMARY KEY(release_id, batch_index)
);
CREATE TABLE release_instances(
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  batch_index INTEGER NOT NULL,
  base_version INTEGER NOT NULL,
  state TEXT NOT NULL,
  switched_at TEXT,
  PRIMARY KEY(release_id, instance_id)
);
CREATE TABLE work_queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  created_at TEXT NOT NULL
);
CREATE INDEX idx_wq_claim ON work_queue(release_id, instance_id, status, id);
CREATE TABLE work_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id TEXT NOT NULL,
  instance_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  rule_version INTEGER NOT NULL,
  at TEXT NOT NULL
);
    `);

    raw.prepare('INSERT INTO meta(k,v) VALUES(?,?)').run('legacy_fixture', 'v1');
    raw.prepare('INSERT INTO rule_versions(version,rules_json,note,created_at) VALUES(?,?,?,?)')
      .run(1, rulesV1, '初始规则', LEGACY_TS);
    raw.prepare('INSERT INTO rule_versions(version,rules_json,note,created_at) VALUES(?,?,?,?)')
      .run(2, rulesV2, '旧库中已提交的 v2', LEGACY_TS);

    const plan: Array<{ id: string; version: number; count: number; riState: string; switched: boolean }> = [
      { id: 'inst-a', version: 2, count: 6, riState: 'switched', switched: true },
      { id: 'inst-b', version: 1, count: 6, riState: 'active', switched: false },
      { id: 'inst-c', version: 1, count: 4, riState: 'pending', switched: false },
      { id: 'inst-d', version: 1, count: 4, riState: 'pending', switched: false },
    ];

    const endpointIns = raw.prepare(
      `INSERT INTO endpoints(instance_id,endpoint_id,address,labels_json,seq,registered_at,updated_at,deregistered_at)
       VALUES(?,?,?,?,?,?,?,NULL)`,
    );
    const stateIns = raw.prepare(
      'INSERT INTO dir_state(instance_id,active_rule_version,last_snapshot,updated_at) VALUES(?,?,?,?)',
    );
    const snapIns = raw.prepare(
      'INSERT INTO snapshot_log(instance_id,reason,ref,at) VALUES(?,?,?,?)',
    );

    const endpointCounts: Record<string, number> = {};
    const snapshotCounts: Record<string, number> = {};
    const activeVersions: Record<string, number> = {};

    for (const p of plan) {
      endpointCounts[p.id] = p.count;
      activeVersions[p.id] = p.version;
      for (let i = 1; i <= p.count; i++) {
        const epId = `${p.id}-legacy-ep-${String(i).padStart(2, '0')}`;
        endpointIns.run(
          p.id,
          epId,
          `10.20.${i}.1:8443`,
          JSON.stringify({ region: i % 2 ? 'eu' : 'us', env: i % 3 === 0 ? 'canary' : 'prod', zone: 'edge' }),
          i,
          LEGACY_TS,
          LEGACY_TS,
        );
      }
      // 每个实例保留两条已确认的目录快照历史（登记 + 标签更新）
      snapIns.run(p.id, 'register', `${p.id}-legacy-ep-01`, LEGACY_TS);
      snapIns.run(p.id, 'update-labels', `${p.id}-legacy-ep-01`, LEGACY_TS);
      snapshotCounts[p.id] = 2;
      stateIns.run(p.id, p.version, 2, LEGACY_TS);
    }

    raw.prepare(
      `INSERT INTO releases(release_id,state,paused,base_version,target_version,current_batch,note,created_at,updated_at)
       VALUES(?, 'running', 1, 1, 2, 0, '旧库进行中的两批发布', ?, ?)`,
    ).run(LEGACY_RELEASE_ID, LEGACY_TS, LEGACY_TS);

    raw.prepare(
      'INSERT INTO release_batches(release_id,batch_index,state,activated_at,done_at) VALUES(?,?,?,?,?)',
    ).run(LEGACY_RELEASE_ID, 0, 'active', LEGACY_TS, null);
    raw.prepare(
      'INSERT INTO release_batches(release_id,batch_index,state,activated_at,done_at) VALUES(?,?,?,?,?)',
    ).run(LEGACY_RELEASE_ID, 1, 'pending', null, null);

    const riIns = raw.prepare(
      `INSERT INTO release_instances(release_id,instance_id,batch_index,base_version,state,switched_at)
       VALUES(?,?,?,?,?,?)`,
    );
    riIns.run(LEGACY_RELEASE_ID, 'inst-a', 0, 1, 'switched', LEGACY_TS);
    riIns.run(LEGACY_RELEASE_ID, 'inst-b', 0, 1, 'active', null);
    riIns.run(LEGACY_RELEASE_ID, 'inst-c', 1, 1, 'pending', null);
    riIns.run(LEGACY_RELEASE_ID, 'inst-d', 1, 1, 'pending', null);

    return {
      dbPath,
      endpointCounts,
      snapshotCounts,
      activeVersions,
      paused: true,
      releaseId: LEGACY_RELEASE_ID,
    };
  } finally {
    raw.close();
  }
}
