import { createServer, type IncomingMessage, type ServerResponse, type Server } from 'node:http';
import { AddressInfo } from 'node:net';
import { DirectoryDB } from './db.js';
import type { Labels } from './types.js';

/**
 * 一个目录实例进程。
 * 目录状态全部在共享 SQLite 文件里，进程被强制终止后重启即可继续：
 * 发布进度、暂停状态、已确认的登记/标签/注销都不会丢。
 */
export class InstanceServer {
  readonly db: DirectoryDB;
  readonly instanceId: string;
  private server: Server | null = null;
  private timer: NodeJS.Timeout | null = null;
  /** worker 挂起标志：只影响本进程的节拍，发布状态仍完全由 SQLite 决定 */
  private workerSuspended = false;

  constructor(instanceId: string, dbPath: string, private readonly tickMs = 200) {
    this.instanceId = instanceId;
    this.db = new DirectoryDB(dbPath);
  }

  private async readJson(req: IncomingMessage): Promise<unknown> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    if (chunks.length === 0) return {};
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  }

  start(port = 0): Promise<number> {
    return new Promise((resolve) => {
      this.server = createServer((req, res) => {
        void this.handle(req, res);
      });
      this.server.listen(port, '127.0.0.1', () => {
        const addr = this.server!.address() as AddressInfo;
        // 后台 worker：推进发布批次并消化重新归类队列（可被任意重启的进程执行）
        this.timer = setInterval(() => {
          if (this.workerSuspended) return;
          try {
            this.db.tick();
          } catch (err) {
            console.error(`[${this.instanceId}] tick 出错:`, (err as Error).message);
          }
        }, this.tickMs);
        resolve(addr.port);
      });
    });
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.server?.close();
    this.db.close();
  }

  private send(res: ServerResponse, status: number, body: unknown): void {
    res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify(body));
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    try {
      if (req.method === 'POST' && url.pathname === '/register') {
        const body = (await this.readJson(req)) as {
          id: string;
          address: string;
          labels?: Labels;
        };
        const ep = this.db.register(this.instanceId, {
          id: body.id,
          address: body.address,
          labels: body.labels ?? {},
        });
        this.send(res, 200, { ok: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/labels') {
        const body = (await this.readJson(req)) as { id: string; labels: Labels };
        const ep = this.db.updateLabels(this.instanceId, body.id, body.labels);
        this.send(res, 200, { ok: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/deregister') {
        const body = (await this.readJson(req)) as { id: string };
        this.db.deregister(this.instanceId, body.id);
        this.send(res, 200, { ok: true });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/groups') {
        const group = url.searchParams.get('group') ?? 'default';
        const limit = Number(url.searchParams.get('limit') ?? '50');
        const result = this.db.queryGroup(this.instanceId, group, limit);
        this.send(res, 200, result);
        return;
      }
      if (req.method === 'GET' && url.pathname === '/state') {
        this.send(res, 200, { ...this.db.instanceState(this.instanceId), workerSuspended: this.workerSuspended });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/suspend') {
        this.workerSuspended = true;
        this.send(res, 200, { ok: true, workerSuspended: true });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/resume') {
        this.workerSuspended = false;
        this.send(res, 200, { ok: true, workerSuspended: false });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/tick') {
        // 确定性的手动单节拍：不依赖定时器，返回本次节拍动作
        const action = this.db.tick();
        this.send(res, 200, { ok: true, action });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/endpoints') {
        this.send(res, 200, { endpoints: this.db.listEndpoints(this.instanceId) });
        return;
      }
      this.send(res, 404, { ok: false, error: 'not found' });
    } catch (err) {
      this.send(res, 400, { ok: false, error: (err as Error).message });
    }
  }
}
