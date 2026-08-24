/**
 * Agent Chat Service - Multi-Agent Router for Cortex Mobile
 *
 * Async job mode:
 * - POST /chat -> returns job_id immediately
 * - GET /chat/status/:job_id -> queued/running/completed/failed
 */

const { createServer } = require('http');
const { parse } = require('url');
const { spawn } = require('child_process');
const crypto = require('crypto');

// Agent session mapping (agent_id -> Hermes session ID)
const AGENT_SESSIONS = {
  clawdette: '20260522_215702_bd6dba',
  prawnius: '20260522_215827_f4a589',
  knowledge_knaight: '20260402_202437_ae1ed3',
  knaight_of_affairs: '20260522_215827_a9f7a6',
  sir_clawthchilds: '20260402_202532_1707ca',
  claudnelius: '20260402_202543_8ea9e2',
  chrono_knight: '20260522_215827_a9f7a6',
  nebula_heart_knight: '20260522_215827_d91409',
  labrina: '20260522_215827_d91409'
};

const HERMES_CLI = '/home/falcon/.local/bin/hermes';
const HERMES_CWD = '/home/falcon/Apps/code';

const JOBS = new Map();
const AGENT_CHAINS = new Map();

const JOB_RETENTION_MS = 1000 * 60 * 60; // 1h
const MAX_JOBS = 500;

function json(res, status, payload) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(payload));
}

function delay(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function createJob({ agent_id, message, session_id }) {
  const id = crypto.randomUUID();
  const session = AGENT_SESSIONS[agent_id] || session_id || null;

  const job = {
    id,
    agent_id,
    session_id: session,
    message,
    status: 'queued',
    created_at: new Date().toISOString(),
    started_at: null,
    completed_at: null,
    duration_ms: null,
    response: null,
    error: null
  };

  JOBS.set(id, job);
  return job;
}

async function runJob(job) {
  job.status = 'running';
  job.started_at = new Date().toISOString();
  const start = Date.now();

  try {
    const args = ['chat', '-q', job.message];
    if (job.session_id) args.push('--resume', job.session_id);

    console.log(`[job:${job.id}] [${job.agent_id}] start (session: ${job.session_id || 'new'})`);
    const response = await execHermes(args);

    job.response = response;
    job.status = 'completed';
    job.completed_at = new Date().toISOString();
    job.duration_ms = Date.now() - start;

    console.log(`[job:${job.id}] [${job.agent_id}] completed in ${job.duration_ms}ms`);
  } catch (err) {
    job.status = 'failed';
    job.error = err?.message || String(err);
    job.completed_at = new Date().toISOString();
    job.duration_ms = Date.now() - start;

    console.error(`[job:${job.id}] [${job.agent_id}] failed after ${job.duration_ms}ms:`, job.error);
  }
}

function enqueueJob(job) {
  const key = job.agent_id || '__default__';
  const prev = AGENT_CHAINS.get(key) || Promise.resolve();

  const next = prev
    .catch(() => {})
    .then(() => runJob(job));

  AGENT_CHAINS.set(key, next);
}

function cleanupJobs() {
  const now = Date.now();

  for (const [id, job] of JOBS.entries()) {
    const ended = job.completed_at ? Date.parse(job.completed_at) : null;
    if (ended && now - ended > JOB_RETENTION_MS) {
      JOBS.delete(id);
    }
  }

  if (JOBS.size > MAX_JOBS) {
    const sorted = [...JOBS.values()].sort((a, b) => Date.parse(a.created_at) - Date.parse(b.created_at));
    const excess = JOBS.size - MAX_JOBS;
    for (let i = 0; i < excess; i += 1) {
      JOBS.delete(sorted[i].id);
    }
  }
}

setInterval(cleanupJobs, 60_000);

const server = createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(200);
    res.end();
    return;
  }

  const parsedUrl = parse(req.url, true);
  const { pathname } = parsedUrl;

  if (pathname === '/chat' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => (body += chunk));
    req.on('end', () => {
      try {
        const { agent_id, message, session_id } = JSON.parse(body || '{}');

        if (!message || typeof message !== 'string' || !message.trim()) {
          return json(res, 400, { error: 'message required' });
        }

        const job = createJob({
          agent_id: agent_id || 'prawnius',
          message: message.trim(),
          session_id
        });

        enqueueJob(job);

        return json(res, 202, {
          accepted: true,
          job_id: job.id,
          status: job.status,
          agent_id: job.agent_id,
          session_id: job.session_id,
          created_at: job.created_at
        });
      } catch (err) {
        return json(res, 500, { error: err?.message || String(err) });
      }
    });
    return;
  }

  if (pathname?.startsWith('/chat/status/') && req.method === 'GET') {
    const jobId = pathname.split('/').pop();
    const job = JOBS.get(jobId);

    if (!job) {
      return json(res, 404, { error: 'job not found' });
    }

    return json(res, 200, {
      job_id: job.id,
      status: job.status,
      agent_id: job.agent_id,
      session_id: job.session_id,
      created_at: job.created_at,
      started_at: job.started_at,
      completed_at: job.completed_at,
      duration_ms: job.duration_ms,
      response: job.status === 'completed' ? job.response : undefined,
      error: job.status === 'failed' ? job.error : undefined
    });
  }

  if (pathname === '/sessions' && req.method === 'GET') {
    execHermes(['sessions', 'list'])
      .then(output => json(res, 200, { sessions: output }))
      .catch(err => json(res, 500, { error: err?.message || String(err) }));
    return;
  }

  if (pathname === '/health') {
    return json(res, 200, {
      status: 'ok',
      mode: 'async-jobs',
      jobs: JOBS.size
    });
  }

  res.writeHead(404);
  res.end();
});

function execHermes(args) {
  return new Promise((resolve, reject) => {
    const proc = spawn(HERMES_CLI, args, {
      cwd: HERMES_CWD,
      env: { ...process.env }
    });

    let stdout = '';
    let stderr = '';

    proc.stdout.on('data', d => (stdout += d));
    proc.stderr.on('data', d => (stderr += d));

    proc.on('close', code => {
      if (code !== 0 && !stdout) {
        reject(new Error(stderr || `exit ${code}`));
        return;
      }

      const lines = stdout.split('\n');
      let responseLines = [];
      let capture = false;

      for (let i = lines.length - 1; i >= 0; i--) {
        const trimmed = lines[i].trim();
        if (!trimmed) continue;

        if (trimmed.match(/^[─│┌┐└┘├┤┬┴┼\s]+$/) && trimmed.length > 5) {
          if (capture && responseLines.length > 0) break;
          capture = true;
          continue;
        }

        if (trimmed.match(/^[─\s]*[⚕✧*].*[─\s]*$/) || trimmed.startsWith('hermes ')) {
          continue;
        }

        if (
          trimmed.startsWith('Resume') ||
          trimmed.startsWith('Session:') ||
          trimmed.startsWith('Duration:') ||
          trimmed.startsWith('Messages:') ||
          trimmed.startsWith('Available') ||
          trimmed.startsWith('Copyright')
        ) {
          continue;
        }

        if (capture) responseLines.unshift(trimmed);
      }

      const response = responseLines.join(' ').trim();
      resolve(response || 'No response extracted');
    });

    proc.on('error', reject);
  });
}

const PORT = 5174;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`🤖 Agent Chat Service running on 0.0.0.0:${PORT}`);
  console.log(`Mode: async jobs; agents: ${Object.keys(AGENT_SESSIONS).join(', ')}`);
});
