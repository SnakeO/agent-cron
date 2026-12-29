import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';

// The MCP daemon starts the scheduler, but only this omp process can queue a turn.
export default function agentCron(pi) {
  const dir = path.join(os.homedir(), '.omp', 'agent', 'cron');
  const endpoint = path.join(dir, `${process.pid}.v2.sock`);
  const clients = new Set();
  let listener;
  let session;

  function close() {
    if (!listener) return;
    session = undefined;
    for (const client of clients) client.destroy();
    clients.clear();
    listener.close();
    listener = undefined;
  }

  async function open(_event, ctx) {
    if (ctx.agent.kind !== 'main') return;
    const id = ctx.sessionManager.getSessionId();
    if (session === id) return;
    close();
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    fs.rmSync(endpoint, { force: true });
    session = id;
    let starting = false;
    listener = net.createServer((client) => {
      clients.add(client);
      client.on('error', () => client.destroy());
      client.on('close', () => clients.delete(client));
      client.write(`${id}\n`);
      const lines = createInterface({ input: client, terminal: false });
      lines.on('error', () => client.destroy());
      lines.on('line', async (line) => {
        if (session !== id || client.destroyed) return;
        try {
          const { prompt, deadline } = JSON.parse(line);
          if (typeof prompt !== 'string' || !prompt.startsWith('[agent-cron ') || !Number.isFinite(deadline)) {
            return client.destroy();
          }
          // Leave busy-session retries in SQLite, where they can still expire.
          if (Date.now() > deadline) return client.write('X');
          if (starting || !ctx.isIdle() || ctx.hasPendingMessages()) return client.write('B');
          starting = true;
          try {
            const turn = pi.sendUserMessage(prompt, { attribution: 'agent' });
            client.write('A');
            await turn;
          } finally {
            starting = false;
          }
        } catch {
          client.destroy();
          ctx.ui.notify('Could not queue an agent-cron prompt. Check run history.', 'warning');
        }
      });
    });
    await new Promise((resolve, reject) => {
      listener.once('error', reject);
      listener.listen(endpoint, resolve);
    });
    fs.chmodSync(endpoint, 0o600);
    listener.unref();
  }

  pi.on('session_start', open);
  pi.on('session_switch', open);
  pi.on('session_branch', open);
  pi.on('session_shutdown', close);
}
