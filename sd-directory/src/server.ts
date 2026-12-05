import { createServer, type IncomingMessage, type ServerResponse, type Server } from 'node:http';
import { AddressInfo } from 'node:net';
import type { Endpoint, GroupQueryResult, Labels } from './types.js';

/**
 * 目录实例进程（共享库 / 独立部署两种模式共用）。
 * 两种模式的差别只在持久化实现（DirectoryOps）与是否挂载 /admin 处理器；
 * 目录状态全部在各自的 SQLite 文件里，进程被强制终止后重启即可继续。
 */
export interface DirectoryOps {
  register(instanceId: string, input: { id: string; address: string; labels: Labels }): Endpoint;
  updateLabels(instanceId: string, endpointId: string, labels: Labels): Endpoint;
  deregister(instanceId: string, endpointId: string): void;
  queryGroup(instanceId: string, group: string, limit: number): GroupQueryResult;
  instanceState(instanceId: string): {
    instanceId: string;
    activeRuleVersion: number;
    lastSnapshot: number;
    activeEndpoints: number;
  };
  listEndpoints(instanceId: string): Endpoint[];
  /** worker 节拍：共享库模式推进发布状态机；独立部署模式消化本实例重归类队列 */
  tick(): string;
  close(): void;
}

/** 独立部署模式的 /admin/* 请求处理器；返回 true 表示已处理 */
export type AdminHandler = (
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
) => Promise<boolean>;

export function sendJson(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(body));
}

export async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk as Buffer);
  if (chunks.length === 0) return {};
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

export class InstanceServer {
  private server: Server | null = null;
  private timer: NodeJS.Timeout | null = null;
  /** worker 挂起标志：只影响本进程的节拍，发布状态仍完全由 SQLite 决定 */
  private workerSuspended = false;

  constructor(
    readonly instanceId: string,
    readonly ops: DirectoryOps,
    private readonly opts: { tickMs?: number; admin?: AdminHandler } = {},
  ) {}

  start(port = 0): Promise<number> {
    return new Promise((resolve) => {
      this.server = createServer((req, res) => {
        void this.handle(req, res);
      });
      this.server.listen(port, '127.0.0.1', () => {
        const addr = this.server!.address() as AddressInfo;
        // 后台 worker：推进发布/消化重归类队列（可被任意重启的进程执行）
        this.timer = setInterval(
          () => {
            if (this.workerSuspended) return;
            try {
              this.ops.tick();
            } catch (err) {
              console.error(`[${this.instanceId}] tick 出错:`, (err as Error).message);
            }
          },
          this.opts.tickMs ?? 200,
        );
        resolve(addr.port);
      });
    });
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.server?.close();
    this.ops.close();
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    try {
      if (url.pathname.startsWith('/admin/')) {
        if (this.opts.admin && (await this.opts.admin(req, res, url))) return;
        sendJson(res, 404, { ok: false, error: 'not found' });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/register') {
        const body = (await readJsonBody(req)) as {
          id: string;
          address: string;
          labels?: Labels;
        };
        const ep = this.ops.register(this.instanceId, {
          id: body.id,
          address: body.address,
          labels: body.labels ?? {},
        });
        sendJson(res, 200, { ok: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/labels') {
        const body = (await readJsonBody(req)) as { id: string; labels: Labels };
        const ep = this.ops.updateLabels(this.instanceId, body.id, body.labels);
        sendJson(res, 200, { ok: true, endpoint: ep });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/deregister') {
        const body = (await readJsonBody(req)) as { id: string };
        this.ops.deregister(this.instanceId, body.id);
        sendJson(res, 200, { ok: true });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/groups') {
        const group = url.searchParams.get('group') ?? 'default';
        const limit = Number(url.searchParams.get('limit') ?? '50');
        const result = this.ops.queryGroup(this.instanceId, group, limit);
        sendJson(res, 200, result);
        return;
      }
      if (req.method === 'GET' && url.pathname === '/state') {
        sendJson(res, 200, {
          ...this.ops.instanceState(this.instanceId),
          workerSuspended: this.workerSuspended,
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/suspend') {
        this.workerSuspended = true;
        sendJson(res, 200, { ok: true, workerSuspended: true });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/resume') {
        this.workerSuspended = false;
        sendJson(res, 200, { ok: true, workerSuspended: false });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/worker/tick') {
        // 确定性的手动单节拍：不依赖定时器，返回本次节拍动作
        const action = this.ops.tick();
        sendJson(res, 200, { ok: true, action });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/endpoints') {
        sendJson(res, 200, { endpoints: this.ops.listEndpoints(this.instanceId) });
        return;
      }
      sendJson(res, 404, { ok: false, error: 'not found' });
    } catch (err) {
      sendJson(res, 400, { ok: false, error: (err as Error).message });
    }
  }
}
