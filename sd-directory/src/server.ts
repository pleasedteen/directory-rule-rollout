import { createServer, type IncomingMessage, type ServerResponse, type Server } from 'node:http';
import { AddressInfo } from 'node:net';
import { InstanceDB } from './instance-db.js';
import type { ActionEnvelope, Labels } from './types.js';

/**
 * 一个目录实例进程：只读写自己的 SQLite 文件。
 * 与发布端断联时照常处理目录请求（登记/标签/注销/查询），
 * 后台 worker 继续消化已收到批次留下的重归类队列；
 * 进程被 SIGKILL 后重开同一文件即可继续。
 */
export class InstanceServer {
  readonly db: InstanceDB;
  readonly instanceId: string;
  private server: Server | null = null;
  private timer: NodeJS.Timeout | null = null;
  /** worker 挂起标志：只影响本进程的节拍，状态仍完全由 SQLite 决定 */
  private workerSuspended = false;
  /** 故障注入（演示用，仅内存）：丢弃接下来 N 个动作确认（提交后不给发布端应答） */
  private dropAcks = 0;
  /** 故障注入（演示用，仅内存）：应用指定种类动作并提交后立刻 SIGKILL 自己 */
  private crashOnApply = new Set<string>();

  constructor(instanceId: string, dbPath: string, private readonly tickMs = 200) {
    this.instanceId = instanceId;
    this.db = new InstanceDB(instanceId, dbPath);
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
        // 后台 worker：只消化本实例自己的重归类队列，不与发布端通信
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
        const ep = this.db.register({
          id: body.id,
          address: body.address,
          labels: body.labels ?? {},
        });
        this.send(res, 200, { ok: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/labels') {
        const body = (await this.readJson(req)) as { id: string; labels: Labels };
        const ep = this.db.updateLabels(body.id, body.labels);
        this.send(res, 200, { ok: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/deregister') {
        const body = (await this.readJson(req)) as { id: string };
        this.db.deregister(body.id);
        this.send(res, 200, { ok: true });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/groups') {
        const group = url.searchParams.get('group') ?? 'default';
        const limit = Number(url.searchParams.get('limit') ?? '50');
        const result = this.db.queryGroup(group, limit);
        this.send(res, 200, result);
        return;
      }
      if (req.method === 'GET' && url.pathname === '/state') {
        this.send(res, 200, this.db.instanceState(this.workerSuspended));
        return;
      }
      if (req.method === 'GET' && url.pathname === '/endpoints') {
        this.send(res, 200, { endpoints: this.db.listEndpoints() });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/release-work') {
        const releaseId = url.searchParams.get('release') ?? '';
        this.send(res, 200, this.db.releaseWork(releaseId));
        return;
      }
      // ---------- 发布端动作投递入口 ----------
      if (req.method === 'POST' && url.pathname === '/actions') {
        const env = (await this.readJson(req)) as ActionEnvelope;
        if (env.instanceId !== this.instanceId) {
          this.send(res, 400, { ok: false, error: `动作目标是 ${env.instanceId}，本实例是 ${this.instanceId}` });
          return;
        }
        const ack = this.db.applyAction(env); // 事务提交后才走到这里
        if (this.crashOnApply.has(env.kind) && ack.result === 'applied') {
          // 故障注入：动作已提交落盘，但进程在应答前被强杀 → 发布端收不到确认
          this.crashOnApply.delete(env.kind);
          res.socket?.destroy();
          process.kill(process.pid, 'SIGKILL');
          return;
        }
        if (this.dropAcks > 0) {
          // 故障注入：动作已提交落盘，但确认在传输中丢失
          this.dropAcks -= 1;
          res.socket?.destroy();
          return;
        }
        this.send(res, 200, ack);
        return;
      }
      // ---------- 故障注入开关（演示专用） ----------
      if (req.method === 'POST' && url.pathname === '/admin/drop-acks') {
        const body = (await this.readJson(req)) as { count?: number };
        this.dropAcks = body.count ?? 1;
        this.send(res, 200, { ok: true, dropAcks: this.dropAcks });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/admin/crash-on-apply') {
        const body = (await this.readJson(req)) as { kinds?: string[] };
        this.crashOnApply = new Set(body.kinds ?? []);
        this.send(res, 200, { ok: true, crashOnApply: [...this.crashOnApply] });
        return;
      }
      // ---------- worker 控制 ----------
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
        const action = this.db.tick();
        this.send(res, 200, { ok: true, action });
        return;
      }
      this.send(res, 404, { ok: false, error: 'not found' });
    } catch (err) {
      this.send(res, 400, { ok: false, error: (err as Error).message });
    }
  }
}
