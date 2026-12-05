import { createServer, type IncomingMessage, type ServerResponse, type Server } from 'node:http';
import { AddressInfo } from 'node:net';
import { InstanceLocalStore } from './local-store.js';
import type { AckPayload, Labels, TransitionCommand, TransitionKind } from './types.js';

const FETCH_TIMEOUT_MS = 3000;

async function hubFetch<T>(hubUrl: string, path: string, init?: RequestInit): Promise<T> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS);
  try {
    const res = await fetch(`${hubUrl.replace(/\/$/, '')}${path}`, {
      ...init,
      signal: ctrl.signal,
      headers: init?.body ? { 'content-type': 'application/json' } : undefined,
    });
    const json = (await res.json()) as any;
    if (!res.ok || json.ok === false) {
      throw new Error(`Hub ${path} HTTP ${res.status}: ${json.error ?? 'error'}`);
    }
    return json as T;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * 一个目录实例进程（拆分架构）：
 *  - 目录数据与「最后生效规则」全部在本地 SQLite，发布库不可达时查询与
 *    登记/改标/注销照常落盘并向调用方确认；
 *  - 后台节拍做三件事：消化本地重归类队列（32 条硬预算）→ 补确认 outbox →
 *    从 Hub pull 下一条迁移命令并幂等应用；
 *  - `crashAfterApply` 故障注入：迁移在本地事务提交（真正落盘）之后、
 *    发出 ack 之前 SIGKILL 本进程，用来验证重启后的补确认与本地一次生效。
 */
export class DirectoryInstance {
  readonly store: InstanceLocalStore;
  private server: Server | null = null;
  private timer: NodeJS.Timeout | null = null;
  private workerSuspended = false;
  private faultKind: TransitionKind | '*' | null = null;

  constructor(
    readonly instanceId: string,
    dbPath: string,
    private readonly hubUrl: string,
    private readonly tickMs = 200,
    private readonly workerEnabled = true,
  ) {
    this.store = new InstanceLocalStore(dbPath, instanceId);
  }

  start(port = 0): Promise<number> {
    return new Promise((resolve, reject) => {
      this.server = createServer((req, res) => {
        void this.handle(req, res);
      });
      this.server.on('error', reject);
      this.server.listen(port, '127.0.0.1', () => {
        const addr = this.server!.address() as AddressInfo;
        if (this.workerEnabled) this.startTimer();
        resolve(addr.port);
      });
    });
  }

  private startTimer(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.workerSuspended) return;
      this.cycle().catch((err) => {
        console.error(`[${this.instanceId}] worker 节拍出错:`, (err as Error).message);
      });
    }, this.tickMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.server?.closeAllConnections?.();
    this.server?.close();
    this.store.close();
  }

  suspendWorker(): void {
    this.workerSuspended = true;
  }

  resumeWorker(): void {
    this.workerSuspended = false;
    this.startTimer();
  }

  /** 武装一次性故障：下一次指定 kind 的迁移落盘后立即 SIGKILL（在 ack 之前） */
  armCrashAfterApply(kind: TransitionKind | '*'): void {
    this.faultKind = kind;
  }

  private async readJson(req: IncomingMessage): Promise<any> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    if (chunks.length === 0) return {};
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  }

  private send(res: ServerResponse, status: number, body: unknown): void {
    res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify(body));
  }

  private async sendAck(record: {
    key: string;
    releaseId: string;
    kind: TransitionKind;
    fromVersion: number;
    toVersion: number;
    appliedAt: string;
  }): Promise<{ ok: true; duplicate: boolean }> {
    const payload: AckPayload = {
      key: record.key,
      releaseId: record.releaseId,
      instanceId: this.instanceId,
      kind: record.kind,
      fromVersion: record.fromVersion,
      toVersion: record.toVersion,
      appliedAt: record.appliedAt,
    };
    return hubFetch<{ ok: true; duplicate: boolean }>(this.hubUrl, '/ack', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  /**
   * 一个确定性/自动节拍，三个阶段顺序执行、互不阻断：
   *  A. 从 Hub pull 下一条迁移命令并幂等应用（本地事务落盘；故障注入在此之后、
   *     drain/ack 之前强杀）；Hub 不可达只记 hub-down；
   *  B. 消化本地重归类队列（含本次应用刚入队的工作，32 条硬预算）；
   *  C. 刷新补确认 outbox（含刚落盘的迁移与历史未确认行），失败留待下节拍/重启。
   */
  async cycle(opts: { drainLimit?: number } = {}): Promise<string[]> {
    const actions: string[] = [];
    const drainLimit = opts.drainLimit ?? 32;

    // A. pull + 幂等应用一条迁移命令
    let cmd: TransitionCommand | null = null;
    try {
      const r = await hubFetch<{ command: TransitionCommand | null }>(
        this.hubUrl,
        `/poll?instance=${encodeURIComponent(this.instanceId)}`,
      );
      cmd = r.command;
    } catch {
      actions.push('hub-down');
    }
    if (cmd) {
      try {
        const result = this.store.applyTransition(cmd);
        if (result.alreadyApplied) {
          // 命令重投（典型：落盘后被杀、重启后 Hub 仍发同一条）——本地不重复生效
          actions.push(`redeliver:${cmd.key}`);
        } else {
          actions.push(`applied:${cmd.kind}->v${cmd.toVersion}`);
          // 故障注入点：本地事务已提交（已落盘），drain 与 ack 均未发生
          if (this.faultKind && (this.faultKind === '*' || this.faultKind === cmd.kind)) {
            console.log(
              `[${this.instanceId}] FAULT_CRASH key=${cmd.key} 已落盘 v${cmd.toVersion}，确认前 SIGKILL`,
            );
            this.faultKind = null;
            // 给 stdout 一点 flush 时间后强杀；无法捕获，模拟 kill -9
            setTimeout(() => process.kill(process.pid, 'SIGKILL'), 50);
            return actions;
          }
        }
      } catch (err) {
        actions.push(`apply-error:${(err as Error).message}`);
      }
    } else if (!actions.includes('hub-down')) {
      actions.push('idle');
    }

    // B. 本地重归类队列（纯本地，发布库故障期间也能推进；本次新入队的工作一并消化）
    try {
      for (const d of this.store.drainAllQueues(drainLimit)) {
        if (d.reclassified > 0) {
          actions.push(`drained:${d.kind}=${d.reclassified}`);
        }
      }
    } catch (err) {
      actions.push(`drain-error:${(err as Error).message}`);
    }

    // C. 补确认 outbox：所有 acked_at 为空的台账行（含刚应用的一条）
    try {
      for (const t of this.store.pendingAcks()) {
        this.store.bumpAckAttempt(t.key);
        try {
          const r = await this.sendAck(t);
          this.store.markAcked(t.key);
          actions.push(r.duplicate ? `ack-duplicate:${t.key}` : `acked:${t.key}`);
        } catch {
          actions.push(`ack-wait:${t.key}`);
        }
      }
    } catch (err) {
      actions.push(`ack-phase-error:${(err as Error).message}`);
    }

    return actions;
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    try {
      if (req.method === 'POST' && url.pathname === '/register') {
        const body = (await this.readJson(req)) as { id: string; address: string; labels?: Labels };
        const ep = this.store.register({
          id: body.id,
          address: body.address,
          labels: body.labels ?? {},
        });
        this.send(res, 200, { ok: true, confirmed: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/labels') {
        const body = (await this.readJson(req)) as { id: string; labels: Labels };
        const ep = this.store.updateLabels(body.id, body.labels);
        this.send(res, 200, { ok: true, confirmed: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/deregister') {
        const body = (await this.readJson(req)) as { id: string };
        this.store.deregister(body.id);
        this.send(res, 200, { ok: true, confirmed: true });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/groups') {
        const group = url.searchParams.get('group') ?? 'default';
        const limit = Number(url.searchParams.get('limit') ?? '50');
        this.send(res, 200, this.store.queryGroup(group, limit));
        return;
      }
      if (req.method === 'GET' && url.pathname === '/state') {
        this.send(res, 200, {
          ...this.store.instanceState(),
          workerSuspended: this.workerSuspended,
          hubUrl: this.hubUrl,
        });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/endpoints') {
        this.send(res, 200, { endpoints: this.store.listEndpoints() });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/admin/transitions') {
        this.send(res, 200, { transitions: this.store.allTransitions() });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/admin/classify') {
        const endpointId = url.searchParams.get('endpointId') ?? '';
        if (!endpointId) throw new Error('缺少 endpointId 参数');
        this.send(res, 200, this.store.classifyEndpoint(endpointId));
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/suspend') {
        this.suspendWorker();
        this.send(res, 200, { ok: true, workerSuspended: true });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/resume') {
        this.resumeWorker();
        this.send(res, 200, { ok: true, workerSuspended: false });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/tick') {
        const body = (await this.readJson(req).catch(() => ({}))) as { drainLimit?: number };
        const actions = await this.cycle({ drainLimit: body.drainLimit });
        this.send(res, 200, { ok: true, actions });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/admin/fault') {
        const body = (await this.readJson(req)) as { crashAfterApply?: TransitionKind | '*' };
        if (!body.crashAfterApply) throw new Error('需要 crashAfterApply=switch|rollback|*');
        this.armCrashAfterApply(body.crashAfterApply);
        this.send(res, 200, { ok: true, armed: body.crashAfterApply });
        return;
      }
      this.send(res, 404, { ok: false, error: 'not found' });
    } catch (err) {
      this.send(res, 400, { ok: false, error: (err as Error).message });
    }
  }
}
