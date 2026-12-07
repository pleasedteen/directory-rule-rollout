import { createServer, type IncomingMessage, type ServerResponse, type Server } from 'node:http';
import { AddressInfo } from 'node:net';
import { DirectoryDB, formatInstanceAction } from './db.js';
import type { Labels } from './types.js';

/**
 * 一个目录实例进程。
 * 目录状态全部在共享 SQLite 文件里，进程被强制终止后重启即可继续：
 * 发布进度、暂停状态、已确认的登记/标签/注销、以及本实例自己的规则确认都不会丢。
 *
 * 角色边界：本进程的 worker / `/worker/tick` 只以【本实例 ID】驱动
 * confirmOwnPending + 本实例队列消化；批次放行栅栏由控制端（publisher tick /
 * controller 进程）负责。发布端和其他实例都不能替本实例确认实际生效版本。
 */
export class InstanceServer {
  readonly db: DirectoryDB;
  readonly instanceId: string;
  private server: Server | null = null;
  private timer: NodeJS.Timeout | null = null;
  /** worker 挂起标志：只影响本进程的节拍，发布状态仍完全由 SQLite 决定 */
  private workerSuspended: boolean;
  /** 故障注入：在本实例自确认事务提交后、响应前被 SIGKILL（验证提交即持久化、重启续跑） */
  private readonly crashAfterConfirm: boolean;

  constructor(instanceId: string, dbPath: string, private readonly tickMs = 200) {
    this.instanceId = instanceId;
    this.db = new DirectoryDB(dbPath);
    this.workerSuspended = process.env.SD_WORKER_SUSPENDED === '1';
    this.crashAfterConfirm = process.env.SD_CRASH_AFTER_CONFIRM === '1';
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
        // 后台 worker：只推进【本实例】的自确认与重新归类队列；批次栅栏在控制端
        this.timer = setInterval(() => {
          if (this.workerSuspended) return;
          try {
            this.db.instanceTick(this.instanceId);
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
        // 确定性的手动单节拍：只驱动本实例自己的确认与队列，不依赖定时器。
        // 先提交自确认；故障注入时在确认事务已落盘后、响应前被 SIGKILL。
        const confirmed = this.db.confirmOwnPending(this.instanceId);
        if (this.crashAfterConfirm && confirmed.status === 'confirmed') {
          console.log(
            `[${this.instanceId}] CRASH_INJECT after self-confirm ${confirmed.releaseId}@v${confirmed.version}`,
          );
          // SIGKILL 不可捕获：模拟“实例已提交确认、控制端尚未聚合”时被强杀
          process.kill(process.pid, 'SIGKILL');
          return;
        }
        const drained = this.db.drainOwnQueues(this.instanceId);
        this.send(res, 200, { ok: true, action: formatInstanceAction(confirmed, drained) });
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
