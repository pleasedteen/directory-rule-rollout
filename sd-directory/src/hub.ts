import { createServer, type IncomingMessage, type ServerResponse, type Server } from 'node:http';
import { AddressInfo } from 'node:net';
import { ReleaseStore } from './release-store.js';
import type { AckPayload, GroupRule } from './types.js';

/**
 * 发布状态库服务（Hub）。
 * 一个长进程独占 release.sqlite，对发布端提供操作 API、对目录实例提供
 * `GET /poll`（取迁移命令）与 `POST /ack`（落盘确认）。
 * 进程被 SIGKILL / 库文件不可达即「发布状态库暂时不可读写」；
 * 用同一 DB 文件重启后，所有状态机从库里接续 —— 实例的补确认与 Hub 节拍共同恢复。
 */
export class ReleaseHub {
  readonly store: ReleaseStore;
  private server: Server | null = null;
  private timer: NodeJS.Timeout | null = null;
  private workerSuspended = false;

  constructor(
    dbPath: string,
    private readonly tickMs = 200,
    private readonly workerEnabled = true,
  ) {
    this.store = new ReleaseStore(dbPath);
  }

  start(port = 9190): Promise<number> {
    return new Promise((resolve, reject) => {
      this.server = createServer((req, res) => {
        void this.handle(req, res);
      });
      this.server.on('error', reject);
      this.server.listen(port, '127.0.0.1', () => {
        const addr = this.server!.address() as AddressInfo;
        this.store.recordEvent('hub-start', `Hub 进程启动 pid=${process.pid} port=${addr.port}`);
        if (this.workerEnabled) this.startTimer();
        resolve(addr.port);
      });
    });
  }

  private startTimer(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.workerSuspended) return;
      try {
        this.store.tick();
      } catch (err) {
        console.error('[hub] tick 出错:', (err as Error).message);
      }
    }, this.tickMs);
    // 不阻止进程退出
    this.timer.unref?.();
  }

  suspendWorker(): void {
    this.workerSuspended = true;
  }

  resumeWorker(): void {
    this.workerSuspended = false;
    this.startTimer();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.server?.closeAllConnections?.();
    this.server?.close();
    this.store.close();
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

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    try {
      if (req.method === 'GET' && url.pathname === '/health') {
        this.send(res, 200, { ok: true, role: 'hub', pid: process.pid });
        return;
      }

      // ---- 发布端操作 ----
      if (req.method === 'POST' && url.pathname === '/rules') {
        const body = (await this.readJson(req)) as { rules: GroupRule[]; note?: string };
        this.send(res, 200, { ok: true, ...this.store.addRuleVersion(body.rules, body.note) });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/release') {
        const body = (await this.readJson(req)) as {
          rules: GroupRule[];
          batches: string[][];
          note?: string;
          baseVersion?: number;
        };
        this.send(res, 200, { ok: true, ...this.store.createRelease(body) });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/release/pause') {
        this.send(res, 200, { ok: true, status: this.store.pause() });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/release/resume') {
        this.send(res, 200, { ok: true, status: this.store.resume() });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/release/rollback') {
        this.send(res, 200, { ok: true, status: this.store.createRollback() });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/release/status') {
        this.send(res, 200, { ok: true, status: this.store.status() });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/events') {
        const releaseId = url.searchParams.get('release') ?? undefined;
        this.send(res, 200, { ok: true, events: this.store.events(releaseId) });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/tick') {
        this.send(res, 200, { ok: true, action: this.store.tick(), status: this.store.status() });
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

      // ---- 目录实例协议 ----
      if (req.method === 'GET' && url.pathname === '/poll') {
        const instanceId = url.searchParams.get('instance') ?? '';
        if (!instanceId) throw new Error('缺少 instance 参数');
        this.send(res, 200, { ok: true, command: this.store.pollCommand(instanceId) });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/ack') {
        const payload = (await this.readJson(req)) as AckPayload;
        this.send(res, 200, this.store.recordAck(payload));
        return;
      }

      this.send(res, 404, { ok: false, error: 'not found' });
    } catch (err) {
      this.send(res, 400, { ok: false, error: (err as Error).message });
    }
  }
}
