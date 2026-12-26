/**
 * End-to-end verification of the Alertmanager -> email path without sending real mail.
 *
 * Starts a local mock SMTP server, launches the same `prom/alertmanager` image and
 * `deploy/observability/alertmanager/entrypoint.sh` used by Compose (on the host network so the
 * mock SMTP is at localhost, which Go's SMTP PlainAuth requires when TLS is disabled), posts a
 * test alert to Alertmanager, and asserts the rendered email (recipient, sender, subject, body)
 * plus SMTP AUTH with the configured username.
 *
 * Usage: pnpm verify:alerts
 * Requires: Docker and the `prom/alertmanager:v0.27.0` image (pulled automatically if missing).
 * Host port 9093 must be free; the real dev stack exposes Alertmanager on 59093.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.join(HERE, '..', '..');
const ENTRYPOINT = path.join(REPO_ROOT, 'deploy', 'observability', 'alertmanager', 'entrypoint.sh');
const ALERTMANAGER_IMAGE = 'prom/alertmanager:v0.27.0';
const CONTAINER = `blinkut-alert-email-verify-${process.pid}`;

const SMTP_PORT = Number(process.env.VERIFY_ALERT_SMTP_PORT || 2526);
const AM_PORT = 9093;
const EMAIL_TO = process.env.VERIFY_ALERT_EMAIL_TO || 'karandaduretwo@gmail.com';
const EMAIL_FROM = process.env.VERIFY_ALERT_EMAIL_FROM || 'karandaduretwo@gmail.com';
const SMTP_USERNAME = process.env.VERIFY_ALERT_SMTP_USERNAME || EMAIL_FROM;
const TEST_SMTP_PASSWORD = 'local-app-password-for-verification';
const SUMMARY = 'Blinkut email alerting test';
const DESCRIPTION = 'Local transport verification through Alertmanager and mock SMTP';

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

let passed = 0;
let failed = 0;
function check(name: string, ok: boolean, detail = ''): void {
  if (ok) passed += 1;
  else failed += 1;
  console.log(`${ok ? 'PASS' : 'FAIL'} ${name}${detail ? ` — ${detail}` : ''}`);
}

interface CapturedEmail {
  raw: string;
  headers: string;
  body: string;
}

function header(headers: string, name: string): string {
  const m = headers.match(new RegExp(`^${name}:[ \\t]*(.*(?:\\r?\\n[ \\t].*)*)`, 'mi'));
  return m ? m[1]!.replace(/\r?\n[ \t]+/g, ' ').trim() : '';
}

function decodeQuotedPrintable(input: string): string {
  return input
    .replace(/=\r?\n/g, '')
    .replace(/=([0-9A-Fa-f]{2})/g, (_m, hex: string) => String.fromCharCode(parseInt(hex, 16)));
}

function parseEmail(raw: string): CapturedEmail {
  const normalized = raw.replace(/\r\n/g, '\n');
  const idx = normalized.indexOf('\n\n');
  const headers = idx === -1 ? normalized : normalized.slice(0, idx);
  const body = idx === -1 ? '' : normalized.slice(idx + 2);
  return { raw, headers, body };
}

async function main(): Promise<void> {
  const captured: CapturedEmail[] = [];
  const authUsernames: string[] = [];
  let authAttempted = false;

  const smtp = net.createServer((sock) => {
    sock.write('220 blinkut-mock-smtp ready\r\n');
    let buffer = '';
    let inData = false;
    let data = '';
    let authStep: 'user' | 'pass' | null = null;
    const send = (line: string): void => {
      sock.write(`${line}\r\n`);
    };
    sock.on('data', (chunk: Buffer) => {
      buffer += chunk.toString('utf8');
      for (;;) {
        if (inData) {
          const end = buffer.indexOf('\r\n.\r\n');
          if (end === -1) return;
          data += buffer.slice(0, end);
          buffer = buffer.slice(end + 5);
          inData = false;
          captured.push(parseEmail(data));
          data = '';
          send('250 2.0.0 queued');
          continue;
        }
        const lineEnd = buffer.indexOf('\r\n');
        if (lineEnd === -1) return;
        const line = buffer.slice(0, lineEnd);
        buffer = buffer.slice(lineEnd + 2);
        if (authStep === 'user') {
          authUsernames.push(Buffer.from(line, 'base64').toString('utf8'));
          authStep = 'pass';
          send('334 UGFzc3dvcmQ6');
          continue;
        }
        if (authStep === 'pass') {
          authStep = null;
          authAttempted = true;
          send('235 2.7.0 Authentication successful');
          continue;
        }
        const upper = line.toUpperCase();
        if (upper.startsWith('EHLO') || upper.startsWith('HELO')) {
          sock.write('250-blinkut-mock-smtp\r\n250-AUTH PLAIN LOGIN\r\n250 SIZE 10485760\r\n');
        } else if (upper.startsWith('AUTH PLAIN')) {
          authAttempted = true;
          const payload = Buffer.from(line.slice('AUTH PLAIN'.length).trim(), 'base64').toString('utf8');
          const parts = payload.split('\u0000');
          authUsernames.push(parts[1] || parts[0] || '');
          send('235 2.7.0 Authentication successful');
        } else if (upper.startsWith('AUTH LOGIN')) {
          authStep = 'user';
          send('334 VXNlcm5hbWU6');
        } else if (upper.startsWith('MAIL FROM') || upper.startsWith('RCPT TO')) {
          send('250 2.1.0 OK');
        } else if (upper === 'DATA') {
          inData = true;
          send('354 End data with <CR><LF>.<CR><LF>');
        } else if (upper === 'QUIT') {
          send('221 2.0.0 Bye');
          sock.end();
        } else {
          send('250 OK');
        }
      }
    });
    sock.on('error', () => {
      // connection errors are surfaced by the assertions below
    });
  });

  await new Promise<void>((resolve, reject) => {
    smtp.once('error', reject);
    smtp.listen(SMTP_PORT, '127.0.0.1', () => resolve());
  });
  console.log(`mock SMTP listening on 127.0.0.1:${SMTP_PORT}`);
  console.log(`recipient ${EMAIL_TO}, expecting Alertmanager container ${CONTAINER}`);

  let container: ChildProcess | null = null;
  let containerLogs = '';
  try {
    container = spawn(
      'docker',
      [
        'run',
        '--rm',
        '--name',
        CONTAINER,
        '--network',
        'host',
        '-v',
        `${ENTRYPOINT}:/etc/alertmanager/entrypoint.sh:ro`,
        '-e',
        `ALERT_EMAIL_TO=${EMAIL_TO}`,
        '-e',
        `ALERT_EMAIL_FROM=${EMAIL_FROM}`,
        '-e',
        'ALERT_SMTP_SMARTHOST=localhost:2526',
        '-e',
        `ALERT_SMTP_USERNAME=${SMTP_USERNAME}`,
        '-e',
        `ALERT_SMTP_PASSWORD=${TEST_SMTP_PASSWORD}`,
        '-e',
        'ALERT_SMTP_REQUIRE_TLS=false',
        '--entrypoint',
        '/bin/sh',
        ALERTMANAGER_IMAGE,
        '/etc/alertmanager/entrypoint.sh',
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    container.stdout?.on('data', (d: Buffer) => {
      containerLogs += d.toString('utf8');
    });
    container.stderr?.on('data', (d: Buffer) => {
      containerLogs += d.toString('utf8');
    });
    await new Promise<void>((resolve) => container?.once('spawn', () => resolve()));

    let ready = false;
    for (let i = 0; i < 50; i += 1) {
      try {
        const res = await fetch(`http://127.0.0.1:${AM_PORT}/-/ready`, { signal: AbortSignal.timeout(1000) });
        if (res.ok) {
          ready = true;
          break;
        }
      } catch {
        // keep waiting
      }
      await sleep(300);
    }
    check('temporary Alertmanager ready with rendered config', ready, `http://127.0.0.1:${AM_PORT}`);
    if (!ready) {
      console.error(containerLogs.slice(-1500));
      return;
    }

    const post = await fetch(`http://127.0.0.1:${AM_PORT}/api/v2/alerts`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify([
        {
          labels: { alertname: 'BlinkutTestEmail', severity: 'warning', service: 'checkout', job: 'checkout' },
          annotations: { summary: SUMMARY, description: DESCRIPTION },
        },
      ]),
    });
    check('test alert accepted by Alertmanager', post.status === 200, `HTTP ${post.status}`);

    const deadline = Date.now() + 25_000;
    while (captured.length === 0 && Date.now() < deadline) await sleep(250);

    check('email captured by mock SMTP', captured.length >= 1, `${captured.length} message(s)`);
    if (captured.length === 0) {
      console.error(containerLogs.slice(-2000));
      return;
    }

    const msg = captured[0]!;
    const to = header(msg.headers, 'To');
    const from = header(msg.headers, 'From');
    const subject = header(msg.headers, 'Subject');
    const mime = header(msg.headers, 'Content-Type');
    const decodedBody = decodeQuotedPrintable(msg.body);

    check('SMTP AUTH attempted', authAttempted);
    check(
      'SMTP AUTH username matches sender',
      authUsernames.length > 0 && authUsernames.every((u) => u === SMTP_USERNAME),
      authUsernames.join(', '),
    );
    check('To header matches configured recipient', to === EMAIL_TO, to);
    check('From header matches configured sender', from === EMAIL_FROM, from);
    check(
      'Subject identifies the Blinkut alert',
      subject.includes('[Blinkut]') && subject.includes('BlinkutTestEmail') && subject.includes('firing'),
      subject,
    );
    check('multipart email rendered', mime.includes('multipart/alternative'), mime.slice(0, 60));
    check('body contains alert summary', decodedBody.includes(SUMMARY));
    check('body contains alert description', decodedBody.includes(DESCRIPTION));
    check('no password leaked into captured message', !msg.raw.includes(TEST_SMTP_PASSWORD));
  } finally {
    if (container) {
      await new Promise<void>((resolve) => {
        const rm = spawn('docker', ['rm', '-f', CONTAINER], { stdio: 'ignore' });
        rm.once('exit', () => resolve());
        rm.once('error', () => resolve());
      });
      await sleep(300);
    }
    await new Promise<void>((resolve) => smtp.close(() => resolve()));
  }

  console.log(`RESULT: ${passed}/${passed + failed} checks passed`);
  if (failed > 0) process.exitCode = 1;
}

main().catch((err) => {
  console.error(`verify:alerts failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
