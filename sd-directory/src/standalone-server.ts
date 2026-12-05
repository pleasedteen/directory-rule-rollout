import type { InstanceLocalDB } from './standalone-db.js';
import { readJsonBody, sendJson, type AdminHandler } from './server.js';
import type { GroupRule, StandaloneCommand } from './types.js';

/**
 * 独立部署模式下实例的 /admin/* 处理器：
 * 发布端通过这里下发规则同步与切换/回退命令。
 *
 * 演示钩子：POST /admin/drop-receipts {enabled:true} 后，
 * 实例照常把命令落库生效，但直接断开连接不回执 —— 用来确定性地
 * 模拟「实例已生效、回执丢失」，发布端只能在下个回合重发，
 * 靠实例收件箱幂等去重恢复一致。
 */
export function createStandaloneAdminHandler(db: InstanceLocalDB): AdminHandler {
  let dropReceipts = false;

  return async (req, res, url) => {
    if (req.method === 'POST' && url.pathname === '/admin/sync-rules') {
      const body = (await readJsonBody(req)) as {
        version: number;
        rules: GroupRule[];
        note?: string;
      };
      const out = db.syncRules(body.version, body.rules, body.note);
      if (dropReceipts) {
        req.socket.destroy(); // 模拟回执丢失：命令已生效，响应没回到发布端
        return true;
      }
      sendJson(res, 200, { ok: true, ...out });
      return true;
    }
    if (req.method === 'POST' && url.pathname === '/admin/command') {
      const body = (await readJsonBody(req)) as StandaloneCommand;
      const receipt = db.applyCommand(body);
      if (dropReceipts) {
        req.socket.destroy();
        return true;
      }
      sendJson(res, 200, receipt);
      return true;
    }
    if (req.method === 'POST' && url.pathname === '/admin/drop-receipts') {
      const body = (await readJsonBody(req)) as { enabled?: boolean };
      dropReceipts = body.enabled === true;
      sendJson(res, 200, { ok: true, dropReceipts });
      return true;
    }
    if (req.method === 'GET' && url.pathname === '/admin/inbox') {
      sendJson(res, 200, { ok: true, inbox: db.inboxList() });
      return true;
    }
    return false;
  };
}
