/* ActFlow Lightweight Web Management Console — Production API Client
 * Injects X-ActFlow-Admin CSRF header on admin writes, normalizes backend error payloads,
 * and handles offline/readonly degradation cleanly.
 */

export const WORKFLOW_STATUS_META = Object.freeze({
  Queued: { label: '排队中', cls: 'badge-queued' },
  Running: { label: '运行中', cls: 'badge-running' },
  Succeeded: { label: '成功', cls: 'badge-succeeded' },
  Failed: { label: '失败', cls: 'badge-failed' },
  Cancelled: { label: '已取消', cls: 'badge-cancelled' },
  Skipped: { label: '已跳过', cls: 'badge-skipped' },
});

export const JOB_STATUS_META = Object.freeze({
  Queued: { label: '排队中', cls: 'badge-queued' },
  WaitingApproval: { label: '待审批', cls: 'badge-waiting-approval' },
  Preparing: { label: '准备沙箱', cls: 'badge-preparing' },
  Running: { label: '运行中', cls: 'badge-running' },
  Succeeded: { label: '成功', cls: 'badge-succeeded' },
  Failed: { label: '失败', cls: 'badge-failed' },
  Cancelled: { label: '已取消', cls: 'badge-cancelled' },
  Skipped: { label: '已跳过', cls: 'badge-skipped' },
});

export function getStatusMeta(kind, status) {
  const table = kind === 'job' ? JOB_STATUS_META : WORKFLOW_STATUS_META;
  return table[status] || { label: `未知(${String(status)})`, cls: 'badge-unknown' };
}

export class ApiError extends Error {
  constructor(status, code, message, retryable = false) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.retryable = retryable;
  }
}

export function buildRequestHeaders(method, extra = {}) {
  const headers = { Accept: 'application/json', ...extra };
  const upper = String(method || 'GET').toUpperCase();
  if (upper !== 'GET' && upper !== 'HEAD') {
    headers['X-ActFlow-Admin'] = '1';
    if (!headers['Content-Type']) {
      headers['Content-Type'] = 'application/json';
    }
  }
  return headers;
}

export async function apiRequest(path, options = {}, fetchImpl = globalThis.fetch) {
  const method = (options.method || 'GET').toUpperCase();
  const headers = buildRequestHeaders(method, options.headers || {});
  const init = {
    method,
    headers,
    credentials: 'same-origin',
  };
  if (options.body !== undefined) {
    init.body = typeof options.body === 'string' ? options.body : JSON.stringify(options.body);
  }

  let resp;
  try {
    resp = await fetchImpl(path, init);
  } catch (err) {
    throw new ApiError(0, 'NETWORK_OFFLINE', `守护进程连接失败: ${err.message || err}`, true);
  }

  const contentType = resp.headers?.get?.('content-type') || '';
  const isJson = contentType.includes('application/json');
  const payload = isJson ? await resp.json().catch(() => null) : await resp.text().catch(() => '');

  if (!resp.ok) {
    const errObj = payload && payload.error ? payload.error : null;
    throw new ApiError(
      resp.status,
      errObj?.code || `HTTP_${resp.status}`,
      errObj?.message || (typeof payload === 'string' && payload) || `请求失败 (${resp.status})`,
      Boolean(errObj?.retryable)
    );
  }
  return payload;
}

export function formatBytes(bytes) {
  const n = Number(bytes || 0);
  if (n >= 1024 ** 3) return `${(n / 1024 ** 3).toFixed(2)} GiB`;
  if (n >= 1024 ** 2) return `${(n / 1024 ** 2).toFixed(1)} MiB`;
  if (n >= 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${n} B`;
}

export function formatElapsedMs(durationMs) {
  if (durationMs == null || !Number.isFinite(Number(durationMs)) || Number(durationMs) < 0) {
    return '-';
  }
  const ms = Math.round(Number(durationMs));
  if (ms < 1000) return `${ms}ms`;
  const totalSec = ms / 1000;
  if (totalSec < 60) return `${totalSec.toFixed(1)}s`;
  const m = Math.floor(totalSec / 60);
  const s = Math.round(totalSec % 60);
  return `${m}m ${s}s`;
}

export function formatDurationMs(startMs, endMs) {
  if (!startMs) return '-';
  const ms = Math.max(0, (endMs || Date.now()) - Number(startMs));
  return formatElapsedMs(ms);
}

const ANSI_OSC_RE = /\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/g;
const ANSI_CSI_RE = /\x1b\[[0-9;?]*[ -/]*[@-~]/g;

export function stripAnsi(raw) {
  return String(raw ?? '').replace(ANSI_OSC_RE, '').replace(ANSI_CSI_RE, '');
}

const GHA_ERROR_RE = /^::error(?:\s+[^:]*)?::/i;
const GHA_WARN_RE = /^::warning(?:\s+[^:]*)?::/i;
const GHA_GROUP_RE = /^::(?:group|endgroup)::/i;
const GHA_DEBUG_RE = /^::debug::/i;

const LOG_ERROR_LINE_RE =
  /^(?:error(?:\[[^\]]+\])?:|fatal:|panic:|failures:|thread\s+'.+'\s+panicked\s+at\b|test\s+result:\s*FAILED\b|---\s*FAIL:|FAIL(?:\t|\s+\S)|Traceback\s+\(most recent call last\):|UnhandledPromiseRejection|AssertionError\b|TypeError:|ReferenceError:|SyntaxError:|npm\s+ERR!|ERR!\s|Segmentation fault\b)/i;
const LOG_ERROR_ANYWHERE_RE =
  /\b(?:panicked at|Process completed with exit code [1-9]\d*|exited with code [1-9]\d*|exit status [1-9]\d*)\b/;
const LOG_STRUCTURED_ERROR_RE =
  /^(?:\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?\s+)?\[?(?:ERROR|FATAL|CRIT|CRITICAL)\]?(?:[:\s]|$)/;

const LOG_WARN_LINE_RE = /^(?:warning(?:\[[^\]]+\])?:|warn:|DEPRECATION WARNING|npm\s+WARN\b)/i;
const LOG_STRUCTURED_WARN_RE =
  /^(?:\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?\s+)?\[?(?:WARN|WARNING)\]?(?:[:\s]|$)/;

export function detectLogSeverity(rawLine) {
  const clean = stripAnsi(rawLine);
  const trimmed = clean.trim();
  if (!trimmed) return 'plain';
  if (GHA_ERROR_RE.test(trimmed)) return 'error';
  if (GHA_WARN_RE.test(trimmed)) return 'warn';
  if (GHA_GROUP_RE.test(trimmed)) return 'group';
  if (GHA_DEBUG_RE.test(trimmed)) return 'debug';

  if (
    LOG_ERROR_LINE_RE.test(trimmed) ||
    LOG_ERROR_ANYWHERE_RE.test(trimmed) ||
    LOG_STRUCTURED_ERROR_RE.test(trimmed)
  ) {
    return 'error';
  }
  if (LOG_WARN_LINE_RE.test(trimmed) || LOG_STRUCTURED_WARN_RE.test(trimmed)) {
    return 'warn';
  }
  return 'plain';
}

export function isWarnOrErrorLog(rawLine) {
  const s = detectLogSeverity(rawLine);
  return s === 'error' || s === 'warn';
}

export function logSeverityClass(rawLine) {
  const s = detectLogSeverity(rawLine);
  if (s === 'error') return 'log-line-error';
  if (s === 'warn') return 'log-line-warn';
  if (s === 'group') return 'log-line-group';
  if (s === 'debug') return 'log-line-debug';
  return '';
}

export function filterDrawerLogLines(rawLines, logLevel = 'all', searchQuery = '') {
  const list = rawLines || [];
  const ql = String(searchQuery || '').trim().toLowerCase();
  const filtered = logLevel === 'warn_err' || Boolean(ql);
  const matches = [];
  for (let i = 0; i < list.length; i += 1) {
    const line = list[i];
    const cleanLine = stripAnsi(line);
    const severity = detectLogSeverity(cleanLine);
    if (logLevel === 'warn_err' && severity !== 'error' && severity !== 'warn') continue;
    if (ql && !cleanLine.toLowerCase().includes(ql)) continue;
    matches.push({ index: i, line, cleanLine, severity });
  }
  return { matches, total: list.length, filtered };
}

export function selectDefaultDrawerJob(jobs) {
  const list = jobs || [];
  if (!list.length) return null;
  const failed = list.find((entry) => entry?.job?.status === 'Failed');
  if (failed) return failed;
  const waiting = list.find((entry) => entry?.job?.status === 'WaitingApproval');
  if (waiting) return waiting;
  const active = list.find(
    (entry) => entry?.job?.status === 'Running' || entry?.job?.status === 'Preparing'
  );
  if (active) return active;
  return list[0];
}

export function formatRelativeMs(tsMs) {
  if (!tsMs) return '-';
  const diffSec = Math.max(0, Math.floor((Date.now() - Number(tsMs)) / 1000));
  if (diffSec < 60) return `${diffSec} 秒前`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)} 分钟前`;
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)} 小时前`;
  return `${Math.floor(diffSec / 86400)} 天前`;
}

export function formatClock(tsMs) {
  if (!tsMs) return '-';
  const d = new Date(tsMs);
  const pad = (x) => String(x).padStart(2, '0');
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export const api = {
  ping: () => apiRequest('/api/v1/readonly/ping'),
  login: (token) => apiRequest('/api/v1/auth/login', { method: 'POST', body: { token } }),
  logout: () => apiRequest('/api/v1/auth/logout', { method: 'POST' }),
  overview: () => apiRequest('/api/v1/admin/overview'),
  listProjects: () => apiRequest('/api/v1/admin/projects'),
  getProjectCatalog: (repo) => apiRequest(`/api/v1/admin/projects/${repo}/catalog`),
  createProject: (body) => apiRequest('/api/v1/admin/projects', { method: 'POST', body }),
  updateProject: (repo, body) => apiRequest(`/api/v1/admin/projects/${repo}`, { method: 'PUT', body }),
  toggleProject: (repo) => apiRequest(`/api/v1/admin/projects/${repo}/toggle`, { method: 'PATCH' }),
  deleteProject: (repo, purgeBareRepo) =>
    apiRequest(`/api/v1/admin/projects/${repo}?purge_bare_repo=${purgeBareRepo ? 'true' : 'false'}`, {
      method: 'DELETE',
    }),
  pollNow: (repo) => apiRequest(`/api/v1/admin/projects/${repo}/poll-now`, { method: 'POST' }),
  maintainRepo: (repo, action) =>
    apiRequest(`/api/v1/admin/projects/${repo}/repo-maintain`, { method: 'POST', body: { action } }),
  exportToml: () => apiRequest('/api/v1/admin/projects/export-toml', { headers: { Accept: 'text/plain' } }),
  listRuns: (params = {}) => {
    const qs = new URLSearchParams();
    for (const [k, v] of Object.entries(params)) {
      if (v && v !== 'all') qs.set(k, String(v));
    }
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return apiRequest(`/api/v1/readonly/runs${suffix}`);
  },
  getRunDetail: (runId) => apiRequest(`/api/v1/readonly/runs/${encodeURIComponent(runId)}`),
  triggerRun: (body) => apiRequest('/api/v1/admin/runs/trigger', { method: 'POST', body }),
  cancelRun: (runId) => apiRequest(`/api/v1/admin/runs/${encodeURIComponent(runId)}/cancel`, { method: 'POST' }),
  listApprovals: (status) => {
    const qs = status ? `?status=${encodeURIComponent(status)}` : '';
    return apiRequest(`/api/v1/readonly/approvals${qs}`);
  },
  approveJob: (jobRunId, note = '') =>
    apiRequest(`/api/v1/admin/approvals/${encodeURIComponent(jobRunId)}/approve`, {
      method: 'POST',
      body: { note },
    }),
  rejectJob: (jobRunId, note = '') =>
    apiRequest(`/api/v1/admin/approvals/${encodeURIComponent(jobRunId)}/reject`, {
      method: 'POST',
      body: { note },
    }),
  getStorage: () => apiRequest('/api/v1/admin/storage'),
  pruneStorage: (body) => apiRequest('/api/v1/admin/storage/prune', { method: 'POST', body }),
  getRunnerConfig: () => apiRequest('/api/v1/admin/runner-config'),
  saveRunnerConfig: (labels) =>
    apiRequest('/api/v1/admin/runner-config', { method: 'PUT', body: { labels } }),
  resetRunnerConfig: () => apiRequest('/api/v1/admin/runner-config', { method: 'DELETE' }),
  setDrainMode: (draining = true) =>
    apiRequest('/api/v1/admin/drain', { method: 'POST', body: { draining: Boolean(draining) } }),
  checkVersion: () => apiRequest('/api/v1/admin/version-check'),
  runDoctor: () => apiRequest('/api/v1/admin/doctor', { method: 'POST' }),
  listHostSecrets: () => apiRequest('/api/v1/admin/secrets'),
  saveHostSecret: (key, body) =>
    apiRequest(`/api/v1/admin/secrets/${encodeURIComponent(key)}`, { method: 'PUT', body }),
  deleteHostSecret: (key) =>
    apiRequest(`/api/v1/admin/secrets/${encodeURIComponent(key)}`, { method: 'DELETE' }),
  listRuntimeEnv: () => apiRequest('/api/v1/admin/runtime-env'),
  saveRuntimeEnv: (key, body) =>
    apiRequest(`/api/v1/admin/runtime-env/${encodeURIComponent(key)}`, { method: 'PUT', body }),
  deleteRuntimeEnv: (key) =>
    apiRequest(`/api/v1/admin/runtime-env/${encodeURIComponent(key)}`, { method: 'DELETE' }),
  getGithubPat: () => apiRequest('/api/v1/admin/github-pat'),
  saveGithubPat: (body) => apiRequest('/api/v1/admin/github-pat', { method: 'PUT', body }),
  clearGithubPat: () => apiRequest('/api/v1/admin/github-pat', { method: 'DELETE' }),
  testGithubPat: (token) =>
    apiRequest('/api/v1/admin/github-pat/test', {
      method: 'POST',
      body: token ? { token } : {},
    }),
  listWebhooks: () => apiRequest('/api/v1/admin/webhooks'),
  saveWebhook: (id, body) =>
    apiRequest(`/api/v1/admin/webhooks/${encodeURIComponent(id)}`, { method: 'PUT', body }),
  deleteWebhook: (id) =>
    apiRequest(`/api/v1/admin/webhooks/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  testWebhook: (id) =>
    apiRequest(`/api/v1/admin/webhooks/${encodeURIComponent(id)}/test`, { method: 'POST' }),
  listWebhookDeliveries: (params = {}) => {
    const qs = new URLSearchParams();
    for (const [k, v] of Object.entries(params)) {
      if (v && v !== 'all') qs.set(k, String(v));
    }
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return apiRequest(`/api/v1/admin/webhooks/deliveries${suffix}`);
  },
  replayWebhookDelivery: (deliveryId) =>
    apiRequest(`/api/v1/admin/webhooks/deliveries/${encodeURIComponent(deliveryId)}/replay`, {
      method: 'POST',
    }),
};
