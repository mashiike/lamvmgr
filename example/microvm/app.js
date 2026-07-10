const http = require('http');

// 状態: 直近の非pingリクエストに基づく
let lastUpdate = 0;   // 最後に他エンドポイントが叩かれた Unix time(秒)
let busyUntil  = 0;   // この時刻(ms)を過ぎたら idle 扱い

// 45s ± 30s のジッタ (= 15s〜75s)
function busyDurationMs() {
  const base   = 45_000;
  const jitter = (Math.random() * 2 - 1) * 30_000; // -30s 〜 +30s
  return base + jitter;
}

const server = http.createServer((req, res) => {
  console.log(`${req.method} ${req.url}`);

  const path = req.url.split('?')[0]; // クエリを無視してパスだけ見る

  if (path === '/ping') {
    const busy = Date.now() < busyUntil;
    const body = { status: busy ? 'HealthyBusy' : 'Healthy' };
    if (lastUpdate > 0) {
      body.time_of_last_update = lastUpdate;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
    return;
  }

  // ping 以外 = 「更新」があったとみなす
  lastUpdate = Math.floor(Date.now() / 1000);
  busyUntil  = Date.now() + busyDurationMs();

  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ status: 'ok', path }));
});

server.listen(8080, () => {
  console.log('listening on :8080');
  appReady = true;
});

// MicroVMライフサイクルフック
// https://docs.aws.amazon.com/lambda/latest/dg/microvms-launching.html#microvms-launching-lifecycle-hooks
const HOOK_PATH_PREFIX = '/aws/lambda-microvms/runtime/v1/';

// /ready: イメージビルド時、スナップショット取得前にアプリの初期化完了を伝える
// (run/suspend/resume/terminateのいずれかを有効化する場合は必須)
let appReady = false;

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

const hooksServer = http.createServer(async (req, res) => {
  const path = req.url.split('?')[0];

  if (req.method !== 'POST' || !path.startsWith(HOOK_PATH_PREFIX)) {
    res.writeHead(404);
    res.end();
    return;
  }

  const hook = path.slice(HOOK_PATH_PREFIX.length);
  const body = await readBody(req);

  switch (hook) {
    case 'ready':
      console.log(`[hook] ready appReady=${appReady}`);
      res.writeHead(appReady ? 200 : 503);
      res.end();
      return;
    case 'run': {
      const { microvmId, runHookPayload } = body ? JSON.parse(body) : {};
      console.log(`[hook] run microvmId=${microvmId} runHookPayload=${runHookPayload ?? ''}`);
      break;
    }
    case 'suspend':
      console.log('[hook] suspend');
      break;
    case 'resume':
      console.log('[hook] resume');
      break;
    case 'terminate':
      console.log('[hook] terminate');
      break;
    default:
      console.log(`[hook] unknown hook path=${path}`);
      res.writeHead(404);
      res.end();
      return;
  }

  res.writeHead(200);
  res.end();
});

hooksServer.listen(9000, () => {
  console.log('lifecycle hooks listening on :9000');
});
