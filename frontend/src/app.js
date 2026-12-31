/* ActFlow Lightweight Web Management Console v2 — Production App
 * Zero-inline CSP compliant (zero inline event handlers, zero inline CSS attributes),
 * fixed-size modals with scrollTop/draft/focus reset, strictly read-only context drawer,
 * zero-focus-loss partial DOM refreshes, desktop (>=1120px) + narrow (<1120px) layout.
 */
import {
  WORKFLOW_STATUS_META,
  api,
  filterDrawerLogLines,
  formatBytes,
  formatClock,
  formatDurationMs,
  formatElapsedMs,
  formatRelativeMs,
  getStatusMeta,
  isWarnOrErrorLog,
  logSeverityClass,
  selectDefaultDrawerJob,
  stripAnsi,
} from './api.js';
import {
  BLOCKED_ENV_KEYS,
  checkGlobalEnvKeyWarning,
  createDraftStore,
  environmentsListToMap,
  environmentsMapToList,
  kvMapToList,
  normalizeRepoInput,
  parseKvLines,
  validateGithubPatDraft,
  validateGlobalEnvDraft,
  validateHostSecretDraft,
  validateProjectDraft,
  validateRunnerRoutesDraft,
  validateTriggerDraft,
  validateWebhookDraft,
} from './drafts.js';

const VALID_TABS = ['overview', 'projects', 'runs', 'secrets', 'storage', 'doctor'];

const state = {
  tab: 'overview',
  secretsSubtab: 'secrets',
  storageSubtab: 'caches',
  mode: 'readonly', // 'admin' | 'readonly' | 'offline'
  readonlyEnforced: false,
  autoRefresh: true,
  refreshing: false,
  refreshTimerId: null,
  lastSyncAtMs: null,
  componentsExpanded: false,
  runsVisibleLimit: 15,
  openRowMenuRepo: null,
  version: '0.1.0',
  overview: null,
  projects: [],
  runs: [],
  approvals: [],
  storage: { cache_max_bytes: 0, bare_repo_bytes: 0, caches: [], artifacts: [], orphan_repos: [] },
  runnerConfig: null,
  hostSecrets: [],
  hostSecretsError: null,
  runtimeEnvVars: [],
  runtimeEnvError: null,
  githubPat: null,
  webhooks: [],
  webhooksError: null,
  webhookDeliveries: [],
  webhookTestingId: null,
  patTesting: false,
  patClearing: false,
  patLastTest: null,
  doctorChecks: [],
  doctorRunning: false,
  doctorLastRunMs: null,
  versionCheck: null,
  versionChecking: false,
  triggerCatalog: null,
  triggerCatalogLoading: false,
  triggerCatalogRepo: '',
  triggerCatalogError: null,
  draftStore: createDraftStore(),
  filters: {
    projectQuery: '',
    projectEnabled: 'all',
    runQuery: '',
    runRepo: 'all',
    runStatus: 'all',
    runSource: 'all',
    secretQuery: '',
    secretStatus: 'all',
    envQuery: '',
    envScope: 'all',
    cacheRepo: 'all',
    cacheSort: 'size_desc',
  },
  drawer: {
    open: false,
    runId: null,
    detail: null,
    selectedJobId: null,
    followLogs: true,
    logLevel: 'all', // 'all' | 'warn_err'
    logSearch: '',
    streamState: 'eof', // 'live' | 'eof'
    logLines: [],
    matchedLogCount: 0,
    eventSource: null,
    triggerEl: null,
  },
  modal: {
    open: false,
    kind: null,
    payload: null,
    tomlText: '',
    triggerEl: null,
  },
};

const dom = {
  brandVersion: document.getElementById('brand-version'),
  connBadge: document.getElementById('conn-badge'),
  connBadgeText: document.getElementById('conn-badge-text'),
  btnAutoRefresh: document.getElementById('btn-auto-refresh'),
  autoRefreshText: document.getElementById('auto-refresh-text'),
  quotaValue: document.getElementById('quota-badge-value'),
  globalBanner: document.getElementById('global-banner'),
  btnAuthState: document.getElementById('btn-auth-state'),
  authStateText: document.getElementById('auth-state-text'),
  navCountProjects: document.getElementById('nav-count-projects'),
  navCountActiveRuns: document.getElementById('nav-count-active-runs'),
  navCountApprovals: document.getElementById('nav-count-approvals'),
  navCountMissingSecrets: document.getElementById('nav-count-missing-secrets'),
  sidebarLastSync: document.getElementById('sidebar-last-sync'),
  mainScroll: document.getElementById('main-scroll'),
  viewContainer: document.getElementById('view-container'),
  drawerBackdrop: document.getElementById('drawer-backdrop'),
  detailDrawer: document.getElementById('detail-drawer'),
  drawerRunDuration: document.getElementById('drawer-run-duration'),
  drawerTitle: document.getElementById('drawer-title'),
  drawerSubtitle: document.getElementById('drawer-subtitle'),
  drawerBody: document.getElementById('drawer-body'),
  modalBackdrop: document.getElementById('modal-backdrop'),
  modalDialog: document.getElementById('modal-dialog'),
  modalTitle: document.getElementById('modal-title'),
  modalBody: document.getElementById('modal-body'),
  modalFooter: document.getElementById('modal-footer'),
  toastContainer: document.getElementById('toast-container'),
};

function escapeHtml(raw) {
  return String(raw == null ? '' : raw)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function isWritable() {
  return state.mode === 'admin' && !state.readonlyEnforced;
}

function hasActiveRuns() {
  return state.runs.some((r) => r.status === 'Running' || r.status === 'Queued');
}

function toast(message, isError = false) {
  const el = document.createElement('div');
  el.className = isError ? 'toast is-error' : 'toast';
  el.textContent = message;
  dom.toastContainer.appendChild(el);
  window.setTimeout(() => el.remove(), 3400);
}

function renderStatusBadge(kind, status) {
  const meta = getStatusMeta(kind, status);
  return `<span class="badge ${escapeHtml(meta.cls)}">${escapeHtml(meta.label)}</span>`;
}

function renderJobSummaryPills(summary) {
  if (!summary || !summary.total) return '<span class="cell-meta">-</span>';
  const parts = [];
  if (summary.succeeded) parts.push(`<span class="tag tag-ok">${summary.succeeded}✓</span>`);
  if (summary.failed) parts.push(`<span class="tag tag-danger">${summary.failed}✗</span>`);
  if (summary.running) parts.push(`<span class="tag tag-blue">${summary.running}●</span>`);
  if (summary.waiting_approval) parts.push(`<span class="tag tag-approval">${summary.waiting_approval}审</span>`);
  if (summary.skipped) parts.push(`<span class="tag">${summary.skipped}⊘</span>`);
  return `<div class="job-mini-group">${parts.join('')}</div>`;
}

function patSourceBadge(source) {
  if (source === 'ui_override') return '<span class="tag tag-ok">Web UI 托管</span>';
  if (source === 'env') return '<span class="tag tag-blue">环境变量</span>';
  return '<span class="tag tag-danger">未配置</span>';
}

function renderPatVerifyNotice(res) {
  if (!res) return '';
  const extras = [];
  if (res.scopes) extras.push(`Scopes: ${res.scopes}`);
  if (res.rate_limit_remaining != null) extras.push(`剩余配额: ${res.rate_limit_remaining}`);
  const detail = extras.length > 0 ? `（${extras.join(' · ')}）` : '';
  return `<div class="pat-notice ${res.valid ? 'is-ok' : 'is-error'}">${escapeHtml(res.message + detail)}</div>`;
}

function renderSecretSourceTag(source) {
  if (source === 'missing') return '<span class="tag tag-danger">缺失</span>';
  if (source === 'ui_override') return '<span class="tag tag-ok">Web UI 托管</span>';
  return '<span class="tag tag-blue">宿主机继承</span>';
}

function renderEnvScopeTag(scope) {
  if (scope === 'host') return '<span class="tag tag-blue">仅 Host</span>';
  if (scope === 'docker') return '<span class="tag">仅 Docker</span>';
  return '<span class="tag tag-ok">全部 (all)</span>';
}

function renderChrome() {
  dom.brandVersion.textContent = `v${state.version}`;
  dom.connBadge.classList.remove('status-online', 'status-offline', 'status-readonly');
  if (state.mode === 'offline') {
    dom.connBadge.classList.add('status-offline');
    dom.connBadgeText.textContent = 'Daemon 离线';
  } else if (isWritable()) {
    dom.connBadge.classList.add('status-online');
    dom.connBadgeText.textContent = 'Daemon 在线';
  } else {
    dom.connBadge.classList.add('status-readonly');
    dom.connBadgeText.textContent = '只读观测态';
  }

  const intervalLabel = hasActiveRuns() ? '3s' : '15s';
  dom.btnAutoRefresh.classList.toggle('is-active', state.autoRefresh && state.mode !== 'offline');
  dom.autoRefreshText.textContent =
    state.mode === 'offline' ? '轮询已中断' : state.autoRefresh ? `自动刷新 ${intervalLabel}` : '已暂停刷新';

  dom.quotaValue.textContent = state.overview ? String(state.overview.pending_operations) : '-';
  dom.authStateText.textContent = isWritable() ? '已解锁管理' : '解锁管理态';
  dom.btnAuthState.disabled = state.mode === 'offline' || state.readonlyEnforced;
  dom.sidebarLastSync.textContent = state.lastSyncAtMs ? formatClock(state.lastSyncAtMs) : '-';

  if (state.mode === 'offline') {
    dom.globalBanner.className = 'global-banner is-danger';
    dom.globalBanner.innerHTML =
      '<span>守护进程当前不可达（离线降级态）：写操作已锁定，自动刷新已暂停，请确认 actflow daemon 状态后重试。</span>' +
      '<button type="button" class="btn btn-xs" data-action="refresh-data">重新探测</button>';
  } else if (!isWritable()) {
    dom.globalBanner.className = 'global-banner is-warn';
    const note = state.readonlyEnforced
      ? '服务端已开启 ui_readonly = true：全局锁定为只读观测模式。'
      : '当前处于只读观测态：可浏览运行记录、实时日志与只读分享链接；点击右上角“解锁管理态”输入 admin_token 后启用维护与审批。';
    dom.globalBanner.innerHTML = `<span>${escapeHtml(note)}</span>`;
  } else if (state.overview && state.overview.draining) {
    dom.globalBanner.className = 'global-banner is-warn';
    const resumeBtn = isWritable()
      ? '<button type="button" class="btn btn-xs btn-primary" data-action="toggle-drain" data-draining="false">恢复调度</button>'
      : '';
    dom.globalBanner.innerHTML =
      `<span><strong>维护排空模式已启用</strong>：暂停自动轮询与新 Run 触发（活跃 Run: ${escapeHtml(state.overview.active_runs ?? 0)} / Job: ${escapeHtml(state.overview.active_jobs ?? 0)}）。</span>${resumeBtn}`;
  } else {
    dom.globalBanner.className = 'global-banner is-hidden';
    dom.globalBanner.innerHTML = '';
  }

  const activeRuns = state.runs.filter((r) => r.status === 'Running' || r.status === 'Queued').length;
  const pendingApprCount = state.approvals.filter((a) => a.status === 'Pending').length;
  const missingHostCount = state.hostSecrets.filter((s) => s.source === 'missing').length;
  const missingCredsTotal = (state.githubPat && !state.githubPat.configured ? 1 : 0) + missingHostCount;

  dom.navCountProjects.textContent = String(state.projects.length);
  dom.navCountActiveRuns.textContent = String(activeRuns);
  dom.navCountApprovals.textContent = `${pendingApprCount} 审`;
  dom.navCountApprovals.classList.toggle('is-hidden', pendingApprCount === 0);
  if (dom.navCountMissingSecrets) {
    dom.navCountMissingSecrets.textContent = `${missingCredsTotal} 缺`;
    dom.navCountMissingSecrets.classList.toggle('is-hidden', !isWritable() || missingCredsTotal === 0);
  }

  document.querySelectorAll('[data-action="switch-tab"]').forEach((btn) => {
    const active = btn.dataset.tab === state.tab;
    btn.classList.toggle('is-active', active);
    btn.setAttribute('aria-selected', active ? 'true' : 'false');
  });
}

/* ========================= TAB 1: OVERVIEW ========================= */
function renderOverviewHtml() {
  const ov = state.overview;
  const runs = state.runs || [];
  const activeRuns = runs.filter((r) => r.status === 'Running' || r.status === 'Queued').length;
  const finished = runs.filter((r) => r.status === 'Succeeded' || r.status === 'Failed');
  const successCount = finished.filter((r) => r.status === 'Succeeded').length;
  const successRate = finished.length > 0 ? Math.round((successCount / finished.length) * 100) : 0;
  const avgMs =
    finished.length > 0
      ? Math.round(
          finished.reduce(
            (sum, r) => sum + Math.max(0, (r.finished_at_ms || r.created_at_ms) - (r.started_at_ms || r.created_at_ms)),
            0
          ) / finished.length
        )
      : 0;
  const enabledProjects = state.projects.filter((p) => p.enabled).length;
  const pendingApprovals = state.approvals.filter((a) => a.status === 'Pending');
  const recentFailed = runs.filter((r) => r.status === 'Failed' && Date.now() - r.created_at_ms < 24 * 3600 * 1000);
  const missingHostSecrets = state.hostSecrets.filter((s) => s.source === 'missing');

  const cacheBytes = ov?.storage?.cache_bytes || 0;
  const artBytes = ov?.storage?.artifact_bytes || 0;
  const bareBytes = ov?.storage?.bare_repo_bytes || 0;
  const totalUsed = cacheBytes + artBytes + bareBytes;
  const cacheMax = ov?.storage?.cache_max_bytes || 20 * 1024 ** 3;
  const usedPct = Math.min(100, Math.max(totalUsed > 0 ? 2 : 0, Math.round((totalUsed / cacheMax) * 100)));

  const alerts = [];
  if (isWritable() && state.githubPat && !state.githubPat.configured) {
    alerts.push(`
      <div class="inline-alert is-warn">
        <span><strong>尚未配置 GitHub PAT</strong>：远端仓库轮询、私有库拉取与 Commit Status 回写暂不可用。</span>
        <div class="action-group">
          <button type="button" class="btn btn-primary btn-xs" data-action="open-github-pat-modal">立即配置 PAT</button>
          <button type="button" class="btn btn-xs" data-action="goto-secrets-tab" data-subtab="pat">前往凭据页</button>
        </div>
      </div>`);
  }
  if (isWritable() && missingHostSecrets.length > 0) {
    const previewKeys = missingHostSecrets.slice(0, 3).map((s) => s.key).join(', ');
    alerts.push(`
      <div class="inline-alert is-warn">
        <span><strong>${missingHostSecrets.length} 项宿主机 Secret 凭据待补齐</strong>：<code class="mono">${escapeHtml(previewKeys)}${missingHostSecrets.length > 3 ? '…' : ''}</code>（对应项目镜像登录/部署步骤将失败）。</span>
        <button type="button" class="btn btn-primary btn-xs" data-action="goto-secrets-tab" data-subtab="secrets">立即补齐</button>
      </div>`);
  }
  if (pendingApprovals.length > 0) {
    alerts.push(`
      <div class="inline-alert is-approval">
        <span><strong>${pendingApprovals.length} 项待人工审批门禁</strong>：${escapeHtml(pendingApprovals[0].repo)} · ${escapeHtml(pendingApprovals[0].environment_name)}（${escapeHtml(pendingApprovals[0].job_display_name)}）等待放行。</span>
        <button type="button" class="btn btn-xs" data-action="switch-tab" data-tab="runs">前往审批</button>
      </div>`);
  }
  if (recentFailed.length > 0) {
    alerts.push(`
      <div class="inline-alert is-danger">
        <span>近 24 小时有 <strong>${recentFailed.length} 次失败运行</strong>（如 ${escapeHtml(recentFailed[0].repo)}），点击快速排查。</span>
        <button type="button" class="btn btn-xs btn-danger" data-action="open-run-drawer" data-run-id="${escapeHtml(recentFailed[0].run_id)}">查看最近失败</button>
      </div>`);
  }

  const projectCards = !isWritable()
    ? '<div class="empty-state"><p class="empty-state-title">解锁管理态后显示托管项目健康卡片</p><p class="empty-state-desc">当前为只读观测态，可直接浏览下方运行流水与实时日志。</p></div>'
    : state.projects.length === 0
      ? '<div class="empty-state"><p class="empty-state-title">尚未纳管任何 Git 项目</p><p class="empty-state-desc">粘贴 git@github.com:org/repo.git 或 owner/repo 即可接入。</p><button type="button" class="btn btn-primary" data-action="open-project-modal">+ 新增托管项目</button></div>'
      : `<div class="project-card-grid">${state.projects
          .map((p) => {
            const missingSecrets = Object.keys(p.secret_refs || {}).filter(
              (k) => !(p.secret_env_present && p.secret_env_present[k])
            );
            return `
              <div class="project-health-card">
                <div class="project-health-top">
                  <span class="project-health-repo mono" title="${escapeHtml(p.repo)}">${escapeHtml(p.repo)}</span>
                  <span class="tag ${p.enabled ? 'tag-ok' : ''}">${p.enabled ? '轮询中' : '已暂停'}</span>
                </div>
                <div class="project-health-meta">
                  <span>分支：<code class="mono">${escapeHtml((p.branches || []).join(', ') || '-')}</code></span>
                  <span>裸库：${escapeHtml(formatBytes(p.bare_repo_bytes))} · 同步：${escapeHtml(formatRelativeMs(p.last_sync_at_ms))}</span>
                  ${
                    missingSecrets.length
                      ? `<span class="form-error">缺少 Secret：${escapeHtml(missingSecrets.join(', '))} <button type="button" class="btn btn-xs btn-ghost" data-action="goto-secrets-tab" data-subtab="secrets">去补齐 →</button></span>`
                      : '<span>凭据引用正常</span>'
                  }
                </div>
                <div class="project-health-foot">
                  ${p.last_run_status ? renderStatusBadge('workflow', p.last_run_status) : '<span class="cell-meta">无运行</span>'}
                  <div class="action-group">
                    <button type="button" class="btn btn-xs" data-action="open-trigger-modal" data-repo="${escapeHtml(p.repo)}">补跑</button>
                    <button type="button" class="btn btn-xs btn-ghost" data-action="filter-runs-by-repo" data-repo="${escapeHtml(p.repo)}">运行记录</button>
                  </div>
                </div>
              </div>`;
          })
          .join('')}</div>`;

  const recentRunsHtml =
    runs.length === 0
      ? '<div class="empty-state"><p class="empty-state-title">暂无运行记录</p><p class="empty-state-desc">触发定点补跑或开启轮询后在此展示。</p></div>'
      : `<div class="table-wrap"><table class="data-table"><thead><tr><th>Workflow / Run</th><th>仓库与引用</th><th>状态 / 耗时</th><th>Jobs 分布</th><th>触发源</th><th>时间</th></tr></thead><tbody>
          ${runs
            .slice(0, 6)
            .map(
              (r) => `
            <tr class="is-clickable" data-action="open-run-drawer" data-run-id="${escapeHtml(r.run_id)}">
              <td>
                <div class="cell-primary">${escapeHtml(r.workflow_name)} <span class="tag">#${escapeHtml(r.run_attempt)}</span></div>
                <div class="cell-meta mono">${escapeHtml(r.run_id.slice(0, 18))}…</div>
              </td>
              <td>
                <div class="mono cell-primary">${escapeHtml(r.repo)}</div>
                <div class="cell-meta mono">${escapeHtml(r.ref_name)} · ${escapeHtml((r.head_sha || '').slice(0, 7))}</div>
              </td>
              <td>
                <div>${renderStatusBadge('workflow', r.status)}</div>
                <div class="cell-meta mono">${escapeHtml(formatDurationMs(r.started_at_ms, r.finished_at_ms))}</div>
              </td>
              <td>${renderJobSummaryPills(r.job_summary)}</td>
              <td><span class="tag">${escapeHtml(r.trigger_source)}</span></td>
              <td class="cell-meta">${escapeHtml(formatRelativeMs(r.created_at_ms))}</td>
            </tr>`
            )
            .join('')}
        </tbody></table></div>`;

  const componentsPanel = ov
    ? `<section class="panel">
         <button type="button" class="accordion-trigger" data-action="toggle-components-panel" aria-expanded="${state.componentsExpanded || !ov.ready ? 'true' : 'false'}">
           <div>
             <span class="panel-title">modorch 0.0.4 运行时组件健康矩阵（${ov.components.filter((c) => c.state === 'Ready').length}/${ov.components.length} Ready）</span>
             <div class="panel-subtitle">低频排障信息默认折叠；发现异常组件时自动高亮展开 · EventHub 准入 ${escapeHtml(ov.hub_accepted)}（拒绝 ${escapeHtml(ov.hub_rejected)}）</div>
           </div>
           <span class="accordion-meta">
             <span class="tag ${ov.ready ? 'tag-ok' : 'tag-danger'}">${ov.ready ? '全部就绪' : '存在降级'}</span>
             <span class="accordion-caret">${state.componentsExpanded || !ov.ready ? '收起 ▲' : '展开 ▼'}</span>
           </span>
         </button>
         ${
           state.componentsExpanded || !ov.ready
             ? `<div class="table-wrap"><table class="data-table"><thead><tr><th>组件 ID</th><th>角色</th><th>状态</th><th>代际 / 重启</th><th>最近故障</th></tr></thead><tbody>
                  ${ov.components
                    .map(
                      (c) => `<tr><td class="mono cell-primary">${escapeHtml(c.id)}</td><td><span class="tag ${c.kind === 'Initiator' ? 'tag-blue' : ''}">${escapeHtml(c.kind)}</span></td><td><span class="badge ${c.state === 'Ready' ? 'badge-succeeded' : 'badge-failed'}">${escapeHtml(c.state)}</span></td><td class="mono">gen ${escapeHtml(c.generation)} / restarts ${escapeHtml(c.restarts)}</td><td class="cell-meta">${escapeHtml(c.last_failure || '健康')}</td></tr>`
                    )
                    .join('')}
                </tbody></table></div>`
             : ''
         }
       </section>`
    : '';

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">总览与业务健康</h1>
        <p class="page-desc">业务状态优先：先看需介入事项、成功率与项目健康，内部组件健康矩阵按需折叠。</p>
      </div>
      <div class="action-group">
        ${isWritable() ? '<button type="button" class="btn btn-primary" data-action="open-trigger-modal">定点补跑 / 触发</button>' : ''}
        <button type="button" class="btn" data-action="refresh-data">立即刷新</button>
      </div>
    </div>

    ${alerts.length ? `<div class="action-strip">${alerts.join('')}</div>` : ''}

    <section class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">活跃 / 排队运行</div>
        <div class="kpi-value">${escapeHtml(activeRuns)}</div>
        <div class="kpi-sub">待审批门禁 ${escapeHtml(pendingApprovals.length)} · 总记录 ${escapeHtml(runs.length)}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">近期成功率 / 平均耗时</div>
        <div class="kpi-value">${finished.length ? `${successRate}%` : '-'}</div>
        <progress class="meter-bar ${successRate >= 70 ? 'is-ok' : 'is-warn'}" value="${escapeHtml(successRate)}" max="100" aria-label="近期成功率"></progress>
        <div class="kpi-sub">成功 ${successCount} / 已终态 ${finished.length} · 平均 ${escapeHtml(avgMs > 0 ? formatElapsedMs(avgMs) : '-')}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">托管 Git 项目</div>
        <div class="kpi-value">${isWritable() ? `${enabledProjects} / ${state.projects.length}` : '-'}</div>
        <div class="kpi-sub">已启用自动轮询 / 总托管项目数</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">本地磁盘水位</div>
        <div class="kpi-value">${escapeHtml(ov ? formatBytes(totalUsed) : '-')}</div>
        <progress class="meter-bar ${usedPct > 80 ? 'is-warn' : ''}" value="${escapeHtml(usedPct)}" max="100" aria-label="磁盘配额占比"></progress>
        <div class="kpi-sub">Cache ${escapeHtml(formatBytes(cacheBytes))} · 裸库 ${escapeHtml(formatBytes(bareBytes))}</div>
      </div>
    </section>

    <section class="panel">
      <div class="panel-header">
        <h2 class="panel-title">托管项目健康卡片</h2>
        ${isWritable() ? '<button type="button" class="btn btn-sm" data-action="switch-tab" data-tab="projects">管理全部项目</button>' : ''}
      </div>
      ${projectCards}
    </section>

    <section class="panel">
      <div class="panel-header">
        <h2 class="panel-title">最近 Workflow 运行（点击行打开只读详情抽屉）</h2>
        <button type="button" class="btn btn-sm" data-action="switch-tab" data-tab="runs">查看全部运行</button>
      </div>
      ${recentRunsHtml}
    </section>

    ${componentsPanel}
  `;
}

/* ========================= TAB 2: PROJECTS (ZERO-FOCUS-LOSS) ========================= */
function renderProjectsTableInner() {
  const rawQ = state.filters.projectQuery.trim();
  const q = rawQ.toLowerCase();
  const normQ = q ? normalizeRepoInput(rawQ) : null;
  const filtered = state.projects.filter((p) => {
    const rl = p.repo.toLowerCase();
    if (q && !rl.includes(q) && !(normQ && normQ.ok && rl.includes(normQ.repo.toLowerCase()))) return false;
    if (state.filters.projectEnabled === 'enabled' && !p.enabled) return false;
    if (state.filters.projectEnabled === 'disabled' && p.enabled) return false;
    return true;
  });

  if (filtered.length === 0) {
    return `<div class="empty-state"><p class="empty-state-title">没有匹配的托管 Git 项目</p><p class="empty-state-desc">支持粘贴 owner/repo、git@github.com:org/repo.git 或 HTTPS URL 搜索与添加。</p>${isWritable() ? '<button type="button" class="btn btn-primary" data-action="open-project-modal">+ 新增托管项目</button>' : ''}</div>`;
  }

  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>仓库 / 来源</th><th>启停</th><th>监听规则</th><th>Environments / Secrets</th><th>裸库 / 最近同步</th><th>最近状态</th>${isWritable() ? '<th>操作</th>' : ''}</tr></thead><tbody>
    ${filtered
      .map((p) => {
        const envNames = Object.keys(p.environments || {});
        const envHtml = envNames.length
          ? envNames
              .map(
                (en) =>
                  `<span class="tag ${p.environments[en].require_approval ? 'tag-approval' : 'tag-blue'}">${escapeHtml(en)}${p.environments[en].require_approval ? ' (审批)' : ''}</span>`
              )
              .join(' ')
          : '';
        const secKeys = Object.keys(p.secret_refs || {});
        const secHtml = secKeys
          .map((k) => {
            const refVal = String(p.secret_refs[k] || '');
            const hostKey = refVal.startsWith('env:') ? refVal.slice(4).trim() : '';
            const ok = p.secret_env_present && p.secret_env_present[k];
            if (!ok && isWritable() && hostKey) {
              return `<button type="button" class="tag tag-warn tag-clickable" data-action="open-host-secret-modal" data-key="${escapeHtml(hostKey)}" data-mode="fill" title="点击直接补齐 ${escapeHtml(refVal)}">${escapeHtml(k)} 缺</button>`;
            }
            return `<span class="tag ${ok ? 'tag-ok' : 'tag-warn'}" title="${escapeHtml(refVal)}${ok ? '（已就绪）' : '（缺失）'}">${escapeHtml(k)} ${ok ? '✓' : '缺'}</span>`;
          })
          .join(' ');
        const menuOpen = state.openRowMenuRepo === p.repo;
        return `
          <tr>
            <td>
              <div class="mono cell-primary">${escapeHtml(p.repo)}</div>
              <div class="cell-meta"><span class="tag ${p.source === 'web' ? 'tag-blue' : ''}">${p.source === 'web' ? 'Web 托管' : 'TOML 引导'}</span> <span class="mono">v${escapeHtml(p.config_version)}</span></div>
            </td>
            <td>
              <button type="button" class="toggle-btn ${p.enabled ? 'is-on' : ''}" data-action="toggle-project" data-repo="${escapeHtml(p.repo)}" ${isWritable() ? '' : 'disabled'}>
                <span class="toggle-dot"></span><span>${p.enabled ? '已启用' : '已暂停'}</span>
              </button>
            </td>
            <td>
              <div class="mono">${escapeHtml((p.branches || []).join(', ') || '-')}</div>
              <div class="cell-meta">Tag: ${escapeHtml((p.tags || []).join(', ') || '-')} · PR: ${p.poll_prs ? '开' : '关'} · Fork: ${escapeHtml(p.fork_pr_policy)}</div>
            </td>
            <td><div class="job-mini-group">${envHtml}${secHtml || (!envHtml ? '<span class="cell-meta">无</span>' : '')}</div></td>
            <td>
              <div class="mono">${escapeHtml(formatBytes(p.bare_repo_bytes))}</div>
              <div class="cell-meta mono">${escapeHtml((p.cursor_sha || '--------').slice(0, 7))} · ${escapeHtml(formatRelativeMs(p.last_sync_at_ms))}</div>
            </td>
            <td>${p.last_run_status ? renderStatusBadge('workflow', p.last_run_status) : '<span class="cell-meta">-</span>'}</td>
            ${
              isWritable()
                ? `<td><div class="action-group">
                     <button type="button" class="btn btn-xs" data-action="open-trigger-modal" data-repo="${escapeHtml(p.repo)}">补跑</button>
                     <button type="button" class="btn btn-xs" data-action="open-project-modal" data-repo="${escapeHtml(p.repo)}">编辑</button>
                     <div class="row-menu">
                       <button type="button" class="btn btn-xs btn-ghost" data-action="toggle-row-menu" data-repo="${escapeHtml(p.repo)}" aria-label="更多操作">更多 ▾</button>
                       ${
                         menuOpen
                           ? `<div class="row-menu-popover">
                                <button type="button" class="menu-item" data-action="poll-now" data-repo="${escapeHtml(p.repo)}">立即轮询</button>
                                <button type="button" class="menu-item" data-action="maintain-repo" data-repo="${escapeHtml(p.repo)}">裸库 GC 维护</button>
                                <button type="button" class="menu-item is-danger" data-action="open-delete-project-modal" data-repo="${escapeHtml(p.repo)}">下线删除…</button>
                              </div>`
                           : ''
                       }
                     </div>
                   </div></td>`
                : ''
            }
          </tr>`;
      })
      .join('')}
  </tbody></table></div>`;
}

function renderProjectsShellHtml() {
  if (!isWritable()) {
    const offline = state.mode === 'offline';
    return `
      <div class="page-header">
        <div>
          <h1 class="page-title">Git 项目与裸库管理</h1>
          <p class="page-desc">此视图包含托管项目配置与 Secret 引用信息，需解锁管理态后访问。</p>
        </div>
      </div>
      <section class="panel"><div class="empty-state"><p class="empty-state-title">${offline ? '守护进程离线' : '需要管理权限'}</p><p class="empty-state-desc">${offline ? '守护进程不可达，无法加载或维护托管项目。' : '请点击右上角“解锁管理态”输入 admin_token。'}</p>${offline ? '' : '<button type="button" class="btn btn-primary" data-action="open-auth-modal">解锁管理态</button>'}</div></section>
    `;
  }
  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">Git 项目与裸库管理</h1>
        <p class="page-desc">声明式管理被接管仓库、可视化 Vars/Secrets 行映射与受保护环境；变更经 EventHub 热生效至 ci.poller。</p>
      </div>
      <div class="action-group">
        <button type="button" class="btn" data-action="open-export-toml-modal">导出 TOML</button>
        <button type="button" class="btn btn-primary" data-action="open-project-modal">+ 新增托管项目</button>
      </div>
    </div>
    <section class="panel">
      <div class="toolbar">
        <input type="search" id="inp-project-search" class="input input-search" placeholder="输入 owner/repo 或 SSH/HTTPS 地址实时搜索…" value="${escapeHtml(state.filters.projectQuery)}" data-filter="projectQuery" aria-label="按仓库搜索">
        <select class="select" data-filter="projectEnabled" aria-label="启停筛选">
          <option value="all" ${state.filters.projectEnabled === 'all' ? 'selected' : ''}>全部启停态</option>
          <option value="enabled" ${state.filters.projectEnabled === 'enabled' ? 'selected' : ''}>仅已启用</option>
          <option value="disabled" ${state.filters.projectEnabled === 'disabled' ? 'selected' : ''}>仅已暂停</option>
        </select>
        <button type="button" class="btn btn-xs btn-ghost" data-action="clear-project-filters">清空筛选</button>
      </div>
      <div id="projects-table-region">${renderProjectsTableInner()}</div>
    </section>
  `;
}

/* ========================= TAB 3: RUNS (ZERO-FOCUS-LOSS + APPROVALS) ========================= */
function renderRunsTableInner() {
  const q = state.filters.runQuery.trim().toLowerCase();
  const filtered = state.runs.filter((r) => {
    if (state.filters.runRepo !== 'all' && r.repo !== state.filters.runRepo) return false;
    if (state.filters.runStatus !== 'all' && r.status !== state.filters.runStatus) return false;
    if (state.filters.runSource !== 'all' && r.trigger_source !== state.filters.runSource) return false;
    if (q) {
      const hay = `${r.workflow_name} ${r.workflow_path} ${r.run_id} ${r.head_sha} ${r.ref_name} ${r.repo}`.toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });

  if (filtered.length === 0) {
    return '<div class="empty-state"><p class="empty-state-title">没有符合条件的运行记录</p><p class="empty-state-desc">可放宽筛选条件或手动发起定点补跑。</p></div>';
  }

  const shown = filtered.slice(0, state.runsVisibleLimit);
  const hasMore = filtered.length > shown.length;

  return `
    <div class="table-wrap"><table class="data-table"><thead><tr><th>Workflow / 失败摘要</th><th>仓库与 Ref / SHA</th><th>状态 / 耗时</th><th>Jobs 分布</th><th>触发源</th><th>创建时间</th>${isWritable() ? '<th>行操作</th>' : ''}</tr></thead><tbody>
      ${shown
        .map((r) => {
          const canCancel = r.status === 'Queued' || r.status === 'Running';
          const firstErr = (r.job_summary && r.job_summary.first_error) || '';
          return `
            <tr class="is-clickable" data-action="open-run-drawer" data-run-id="${escapeHtml(r.run_id)}">
              <td>
                <div class="cell-primary">${escapeHtml(r.workflow_name)} <span class="tag">#${escapeHtml(r.run_attempt)}</span></div>
                ${firstErr ? `<div class="cell-error-preview" title="${escapeHtml(firstErr)}">${escapeHtml(firstErr)}</div>` : `<div class="cell-meta mono">${escapeHtml(r.run_id.slice(0, 18))}…</div>`}
              </td>
              <td>
                <div class="mono cell-primary">${escapeHtml(r.repo)}</div>
                <div class="cell-meta mono">${escapeHtml(r.ref_name)} · ${escapeHtml((r.head_sha || '').slice(0, 7))}</div>
              </td>
              <td>
                <div>${renderStatusBadge('workflow', r.status)}</div>
                <div class="cell-meta mono">${escapeHtml(formatDurationMs(r.started_at_ms, r.finished_at_ms))}</div>
              </td>
              <td>${renderJobSummaryPills(r.job_summary)}</td>
              <td><span class="tag">${escapeHtml(r.trigger_source)}</span> <span class="tag">${escapeHtml(r.event_name)}</span></td>
              <td class="cell-meta">${escapeHtml(formatRelativeMs(r.created_at_ms))}</td>
              ${
                isWritable()
                  ? `<td data-stop-row-click="true"><div class="action-group">
                       ${canCancel ? `<button type="button" class="btn btn-xs btn-danger" data-action="cancel-run" data-run-id="${escapeHtml(r.run_id)}">取消</button>` : ''}
                       <button type="button" class="btn btn-xs" data-action="rerun-from-row" data-run-id="${escapeHtml(r.run_id)}" title="预填该次运行的仓库、分支与 Workflow">重跑</button>
                     </div></td>`
                  : ''
              }
            </tr>`;
        })
        .join('')}
    </tbody></table></div>
    <div class="table-footer">
      <span>显示 ${shown.length} / ${filtered.length} 条记录</span>
      ${hasMore ? '<button type="button" class="btn btn-xs" data-action="load-more-runs">加载更多 (+15)</button>' : '<span>已加载全部</span>'}
    </div>
  `;
}

function renderRunsShellHtml() {
  const repoOptions = Array.from(new Set(state.runs.map((r) => r.repo).concat(state.projects.map((p) => p.repo))));
  const statusOptions = Object.keys(WORKFLOW_STATUS_META)
    .map((s) => `<option value="${escapeHtml(s)}" ${state.filters.runStatus === s ? 'selected' : ''}>${escapeHtml(WORKFLOW_STATUS_META[s].label)} (${escapeHtml(s)})</option>`)
    .join('');
  const pendingApprovals = state.approvals.filter((a) => a.status === 'Pending');

  const approvalsHtml = pendingApprovals.length
    ? `<section class="panel">
         <div class="panel-header">
           <h2 class="panel-title">待人工审批门禁 (${pendingApprovals.length})</h2>
           <span class="cell-meta">点击批准/拒绝会弹出确认弹窗并支持填写审批备注</span>
         </div>
         <div class="table-wrap"><table class="data-table"><thead><tr><th>环境</th><th>仓库 / Workflow</th><th>Job</th><th>等待时长</th>${isWritable() ? '<th>审批操作</th>' : ''}</tr></thead><tbody>
           ${pendingApprovals
             .map(
               (a) => `<tr>
                 <td><span class="badge badge-waiting-approval">${escapeHtml(a.environment_name)}</span></td>
                 <td><div class="mono cell-primary">${escapeHtml(a.repo)}</div><div class="cell-meta">${escapeHtml(a.workflow_name)}</div></td>
                 <td><div class="cell-primary">${escapeHtml(a.job_display_name)}</div><div class="cell-meta mono">${escapeHtml(a.job_run_id)}</div></td>
                 <td class="cell-meta">${escapeHtml(formatRelativeMs(a.created_at_ms))}</td>
                 ${
                   isWritable()
                     ? `<td><div class="action-group">
                          <button type="button" class="btn btn-xs btn-primary" data-action="open-approval-modal" data-job-id="${escapeHtml(a.job_run_id)}" data-decision="approve">批准放行…</button>
                          <button type="button" class="btn btn-xs btn-danger" data-action="open-approval-modal" data-job-id="${escapeHtml(a.job_run_id)}" data-decision="reject">拒绝…</button>
                        </div></td>`
                     : ''
                 }
               </tr>`
             )
             .join('')}
         </tbody></table></div>
       </section>`
    : '';

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">运行队列与实时日志</h1>
        <p class="page-desc">点击任意运行行滑出右侧严格只读详情抽屉（支持实时 SSE、级别筛选、关键字高亮与 .log 导出）。</p>
      </div>
      <div class="action-group">
        ${isWritable() ? '<button type="button" class="btn btn-primary" data-action="open-trigger-modal">定点补跑 / 触发</button>' : ''}
        <button type="button" class="btn" data-action="refresh-data">刷新列表</button>
      </div>
    </div>
    ${approvalsHtml}
    <section class="panel">
      <div class="toolbar">
        <input type="search" id="inp-run-search" class="input input-search" placeholder="搜索 Workflow / SHA / Run ID…" value="${escapeHtml(state.filters.runQuery)}" data-filter="runQuery" aria-label="搜索运行记录">
        <select class="select" data-filter="runRepo" aria-label="仓库筛选">
          <option value="all">全部仓库</option>
          ${repoOptions.map((rp) => `<option value="${escapeHtml(rp)}" ${state.filters.runRepo === rp ? 'selected' : ''}>${escapeHtml(rp)}</option>`).join('')}
        </select>
        <select class="select" data-filter="runStatus" aria-label="状态筛选">
          <option value="all">全部状态</option>
          ${statusOptions}
        </select>
        <select class="select" data-filter="runSource" aria-label="触发源筛选">
          <option value="all">全部触发源</option>
          <option value="poller" ${state.filters.runSource === 'poller' ? 'selected' : ''}>poller</option>
          <option value="manual" ${state.filters.runSource === 'manual' ? 'selected' : ''}>manual</option>
          <option value="local" ${state.filters.runSource === 'local' ? 'selected' : ''}>local</option>
        </select>
        <button type="button" class="btn btn-xs btn-ghost" data-action="clear-run-filters">重置</button>
      </div>
      <div id="runs-table-region">${renderRunsTableInner()}</div>
    </section>
  `;
}

/* ========================= TAB 4: CREDENTIALS & ENV VARS ========================= */
function renderHostSecretsTableInner() {
  if (state.hostSecretsError) {
    return `<div class="panel-body"><div class="error-callout">读取托管 Secrets 池失败：${escapeHtml(state.hostSecretsError)}</div></div>`;
  }
  const q = state.filters.secretQuery.trim().toLowerCase();
  const list = state.hostSecrets.filter((s) => {
    if (state.filters.secretStatus !== 'all' && s.source !== state.filters.secretStatus) return false;
    if (q) {
      const refHay = (s.refs || []).map((r) => `${r.repo} ${r.environment || ''} ${r.secret_name}`).join(' ');
      const hay = `${s.key} ${s.description || ''} ${refHay}`.toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });

  if (!list.length) {
    return '<div class="empty-state"><p class="empty-state-title">没有匹配的托管 Secret</p><p class="empty-state-desc">调整筛选条件或点击“+ 新增托管 Secret”预先录入凭据。</p></div>';
  }

  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>宿主机键名 (env:KEY)</th><th>生效来源</th><th>脱敏预览</th><th>引用项目与环境</th><th>用途说明 / 更新时间</th><th>操作</th></tr></thead><tbody>
    ${list
      .map((s) => {
        const refsHtml =
          s.refs && s.refs.length
            ? `<div class="secret-ref-chips">${s.refs
                .map(
                  (r) =>
                    `<span class="tag ${s.source === 'missing' ? 'tag-warn' : 'tag-blue'}" title="${escapeHtml(r.secret_name)}">${escapeHtml(r.repo)}${r.environment ? `/${escapeHtml(r.environment)}` : ''} → ${escapeHtml(r.secret_name)}</span>`
                )
                .join('')}</div>`
            : s.source !== 'missing'
              ? `<div class="action-group"><span class="tag tag-warn" title="宿主机凭据默认隔离，需在目标项目设置中绑定 secret_refs 后才会注入">未绑定项目</span>${isWritable() && state.projects.length > 0 ? `<button type="button" class="btn btn-xs btn-ghost" data-action="goto-projects-bind-secret" data-key="${escapeHtml(s.key)}">去项目绑定</button>` : ''}</div>`
              : '<span class="cell-meta">未被项目引用</span>';
        const actionsHtml =
          s.source === 'missing'
            ? `<button type="button" class="btn btn-primary btn-xs" data-action="open-host-secret-modal" data-key="${escapeHtml(s.key)}" data-mode="fill">补齐密文</button>`
            : s.source === 'ui_override'
              ? `<button type="button" class="btn btn-xs" data-action="open-host-secret-modal" data-key="${escapeHtml(s.key)}" data-mode="edit">轮换值</button>
                 <button type="button" class="btn btn-xs btn-danger" data-action="open-clear-host-secret-modal" data-key="${escapeHtml(s.key)}">清除托管</button>`
              : `<button type="button" class="btn btn-xs" data-action="open-host-secret-modal" data-key="${escapeHtml(s.key)}" data-mode="edit">覆盖值</button>`;
        return `
          <tr>
            <td class="mono cell-primary">env:${escapeHtml(s.key)}</td>
            <td>${renderSecretSourceTag(s.source)}</td>
            <td class="mono">${s.masked_preview ? escapeHtml(s.masked_preview) : '<span class="form-error">未配置</span>'}</td>
            <td>${refsHtml}</td>
            <td>
              <div>${escapeHtml(s.description || '-')}</div>
              <div class="cell-meta">${s.updated_at_ms ? `更新于 ${escapeHtml(formatRelativeMs(s.updated_at_ms))}` : s.source === 'env' ? '宿主机环境变量' : '等待录入'}</div>
            </td>
            <td><div class="action-group">${actionsHtml}</div></td>
          </tr>`;
      })
      .join('')}
  </tbody></table></div>`;
}

function renderGlobalEnvsTableInner() {
  if (state.runtimeEnvError) {
    return `<div class="panel-body"><div class="error-callout">读取全局环境变量失败：${escapeHtml(state.runtimeEnvError)}</div></div>`;
  }
  const q = state.filters.envQuery.trim().toLowerCase();
  const list = state.runtimeEnvVars.filter((e) => {
    if (state.filters.envScope !== 'all' && e.scope !== state.filters.envScope) return false;
    if (q) {
      const hay = `${e.key} ${e.value} ${e.description || ''}`.toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });

  if (!list.length) {
    return '<div class="empty-state"><p class="empty-state-title">没有匹配的全局环境变量</p><p class="empty-state-desc">可配置 HTTPS_PROXY、NO_PROXY、GOPROXY、TZ 等非敏感运行时环境变量。</p></div>';
  }

  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>变量名</th><th>生效值</th><th>作用域</th><th>来源</th><th>说明 / 更新时间</th><th>操作</th></tr></thead><tbody>
    ${list
      .map(
        (e) => `
          <tr>
            <td class="mono cell-primary">${escapeHtml(e.key)}</td>
            <td class="mono">${escapeHtml(e.value)}</td>
            <td>${renderEnvScopeTag(e.scope)}</td>
            <td>${e.source === 'ui_override' ? '<span class="tag tag-ok">Web UI 托管</span>' : '<span class="tag tag-blue">宿主机继承</span>'}</td>
            <td>
              <div>${escapeHtml(e.description || '-')}</div>
              <div class="cell-meta">${e.updated_at_ms ? `更新于 ${escapeHtml(formatRelativeMs(e.updated_at_ms))}` : '宿主机当前环境'}</div>
            </td>
            <td>
              <div class="action-group">
                <button type="button" class="btn btn-xs" data-action="open-global-env-modal" data-key="${escapeHtml(e.key)}">${e.source === 'ui_override' ? '编辑' : '覆盖'}</button>
                ${e.source === 'ui_override' ? `<button type="button" class="btn btn-xs btn-danger" data-action="open-delete-global-env-modal" data-key="${escapeHtml(e.key)}">删除</button>` : ''}
              </div>
            </td>
          </tr>`
      )
      .join('')}
  </tbody></table></div>`;
}

function renderGithubPatSubtabHtml() {
  const pat = state.githubPat;
  if (!pat) {
    return '<div class="empty-state"><p class="empty-state-title">正在读取 PAT 状态…</p></div>';
  }
  return `
    <div class="panel-header">
      <div>
        <h2 class="panel-title">GitHub PAT 凭据配置</h2>
        <div class="panel-subtitle">持久化于 &lt;data_dir&gt;/github.pat.json（0600），热生效无需重启，仅提交写入不回显明文。</div>
      </div>
      <div class="action-group">
        <button type="button" class="btn btn-primary btn-sm" data-action="open-github-pat-modal">配置 / 更新 PAT</button>
        <button type="button" class="btn btn-sm" data-action="test-current-github-pat" ${state.patTesting || !pat.configured ? 'disabled' : ''}>${state.patTesting ? '测试中...' : '测试当前 PAT'}</button>
        ${pat.source === 'ui_override' ? `<button type="button" class="btn btn-sm btn-danger" data-action="open-clear-pat-modal" ${state.patClearing ? 'disabled' : ''}>清除 UI 托管</button>` : ''}
      </div>
    </div>
    <div class="pat-panel-body">
      <div class="pat-meta-grid">
        <div class="pat-meta-item"><div class="pat-meta-label">生效来源</div><div class="pat-meta-value">${patSourceBadge(pat.source)}</div></div>
        <div class="pat-meta-item"><div class="pat-meta-label">脱敏预览</div><div class="pat-meta-value mono">${escapeHtml(pat.masked_preview || '未配置')}</div></div>
        <div class="pat-meta-item"><div class="pat-meta-label">回退环境变量</div><div class="pat-meta-value mono">${escapeHtml(pat.token_env)} (${pat.env_present ? '已设置' : '未设置'})</div></div>
        <div class="pat-meta-item"><div class="pat-meta-label">GitHub API Base</div><div class="pat-meta-value mono">${escapeHtml(pat.api_base)}</div></div>
        <div class="pat-meta-item"><div class="pat-meta-label">最近更新时间</div><div class="pat-meta-value">${pat.updated_at_ms ? escapeHtml(formatRelativeMs(pat.updated_at_ms)) : '-'}</div></div>
        <div class="pat-meta-item"><div class="pat-meta-label">建议最小权限</div><div class="pat-meta-value">Contents: R · PR: R · Statuses: RW</div></div>
      </div>
      ${renderPatVerifyNotice(state.patLastTest)}
      <div class="credentials-notice-bar">提示：PAT 与托管 Secrets 均会自动注册进日志脱敏器（<code>SecretMasker</code>），所有实时流与导出 <code>.log</code> 文件均严格替换明文。</div>
    </div>
  `;
}

function renderCredentialsShellHtml() {
  if (!isWritable()) {
    const offline = state.mode === 'offline';
    return `
      <div class="page-header">
        <div>
          <h1 class="page-title">凭据与环境变量</h1>
          <p class="page-desc">统一管理宿主机托管 Secrets 池、全局非敏感环境变量与 GitHub PAT。</p>
        </div>
      </div>
      <section class="panel">
        <div class="empty-state">
          <p class="empty-state-title">${offline ? '守护进程离线' : '需要管理权限'}</p>
          <p class="empty-state-desc">${
            offline
              ? '守护进程当前不可达，已锁定凭据与环境变量读取和修改操作。'
              : '为防止未授权查看或篡改，托管 Secrets 池、全局环境变量与 GitHub PAT 仅在解锁管理态后可见并可维护。'
          }</p>
          ${offline ? '' : '<button type="button" class="btn btn-primary" data-action="open-auth-modal">解锁管理态</button>'}
        </div>
      </section>
    `;
  }

  const missingSecrets = state.hostSecrets.filter((s) => s.source === 'missing');
  const pat = state.githubPat;

  const alerts = [];
  if (pat && !pat.configured) {
    alerts.push(`
      <div class="inline-alert is-danger">
        <span><strong>GitHub PAT 尚未配置</strong>：无法轮询远端仓库或回写 Commit Status。</span>
        <button type="button" class="btn btn-primary btn-xs" data-action="open-github-pat-modal">立即配置 PAT</button>
      </div>`);
  }
  if (missingSecrets.length > 0) {
    alerts.push(`
      <div class="inline-alert is-warn">
        <span><strong>检测到 ${missingSecrets.length} 项被项目引用的缺失 Secret</strong>：${missingSecrets.map((s) => `<code class="mono">${escapeHtml(s.key)}</code>`).join('、')}</span>
        <div class="action-group">
          ${missingSecrets
            .slice(0, 2)
            .map(
              (s) =>
                `<button type="button" class="btn btn-primary btn-xs" data-action="open-host-secret-modal" data-key="${escapeHtml(s.key)}" data-mode="fill">立即补齐 ${escapeHtml(s.key)}</button>`
            )
            .join('')}
        </div>
      </div>`);
  }

  let primaryBtnHtml = '';
  if (state.secretsSubtab === 'secrets') {
    primaryBtnHtml = '<button type="button" class="btn btn-primary" data-action="open-host-secret-modal" data-mode="create">+ 新增托管 Secret</button>';
  } else if (state.secretsSubtab === 'env') {
    primaryBtnHtml = '<button type="button" class="btn btn-primary" data-action="open-global-env-modal">+ 新增环境变量</button>';
  } else if (state.secretsSubtab === 'webhooks') {
    primaryBtnHtml = `<button type="button" class="btn btn-primary" data-action="open-webhook-modal" ${!isWritable() ? 'disabled' : ''}>+ 新增 Webhook</button>`;
  } else {
    primaryBtnHtml = '<button type="button" class="btn btn-primary" data-action="open-github-pat-modal">配置 / 更新 PAT</button>';
  }

  let subtabBodyHtml = '';
  if (state.secretsSubtab === 'secrets') {
    const unreferencedSecrets = state.hostSecrets.filter((s) => s.source !== 'missing' && (!s.refs || !s.refs.length));
    const unboundBannerHtml =
      isWritable() && unreferencedSecrets.length > 0 && state.projects.length > 0
        ? `<div class="inline-alert is-warn">
            <span><strong>${unreferencedSecrets.length} 项已配置 Secret 尚未绑定到项目</strong>：<code class="mono">${escapeHtml(unreferencedSecrets.slice(0, 3).map((s) => `env:${s.key}`).join(', '))}${unreferencedSecrets.length > 3 ? '…' : ''}</code>（宿主机凭据默认隔离，须在目标项目编辑弹窗中显式映射后才会注入运行）。</span>
            <button type="button" class="btn btn-xs" data-action="switch-tab" data-tab="projects">前往项目管理</button>
          </div>`
        : '';
    subtabBodyHtml = `
      ${unboundBannerHtml}
      <div class="toolbar">
        <input type="search" id="inp-secret-search" class="input input-search" placeholder="搜索 Secret 键名、用途或引用项目…" value="${escapeHtml(state.filters.secretQuery)}" data-filter="secretQuery" aria-label="搜索托管 Secret">
        <select class="select" data-filter="secretStatus" aria-label="Secret 来源筛选">
          <option value="all" ${state.filters.secretStatus === 'all' ? 'selected' : ''}>全部状态 (${state.hostSecrets.length})</option>
          <option value="missing" ${state.filters.secretStatus === 'missing' ? 'selected' : ''}>仅缺失 (${missingSecrets.length})</option>
          <option value="ui_override" ${state.filters.secretStatus === 'ui_override' ? 'selected' : ''}>Web UI 托管</option>
          <option value="env" ${state.filters.secretStatus === 'env' ? 'selected' : ''}>宿主机继承</option>
        </select>
        <button type="button" class="btn btn-xs btn-ghost" data-action="clear-secret-filters">清空筛选</button>
        <span class="toolbar-spacer"></span>
        <span class="cell-meta">存储：<code>&lt;data_dir&gt;/secrets.store.json</code>（0600，绝不回显明文）</span>
      </div>
      <div id="secrets-table-region">${renderHostSecretsTableInner()}</div>
    `;
  } else if (state.secretsSubtab === 'env') {
    subtabBodyHtml = `
      <div class="toolbar">
        <input type="search" id="inp-env-search" class="input input-search" placeholder="搜索变量名、值或说明…" value="${escapeHtml(state.filters.envQuery)}" data-filter="envQuery" aria-label="搜索全局环境变量">
        <select class="select" data-filter="envScope" aria-label="环境变量作用域筛选">
          <option value="all" ${state.filters.envScope === 'all' ? 'selected' : ''}>全部作用域</option>
          <option value="host" ${state.filters.envScope === 'host' ? 'selected' : ''}>仅 Host</option>
          <option value="docker" ${state.filters.envScope === 'docker' ? 'selected' : ''}>仅 Docker</option>
        </select>
        <button type="button" class="btn btn-xs btn-ghost" data-action="clear-env-filters">清空筛选</button>
        <span class="toolbar-spacer"></span>
        <span class="cell-meta">存储：<code>&lt;data_dir&gt;/runtime.env.json</code>（非敏感配置）</span>
      </div>
      <div id="envs-table-region">${renderGlobalEnvsTableInner()}</div>
      <div class="panel-body">
        <div class="credentials-notice-bar">安全拦截清单（拒绝保存）：<code class="mono">${escapeHtml(BLOCKED_ENV_KEYS.join(', '))}</code> 及 <code>LD_*</code> / <code>DYLD_*</code> / <code>GITHUB_*</code> / <code>RUNNER_*</code> / <code>ACTIONS_*</code>。</div>
      </div>
    `;
  } else if (state.secretsSubtab === 'webhooks') {
    subtabBodyHtml = renderWebhooksSubtabHtml();
  } else {
    subtabBodyHtml = renderGithubPatSubtabHtml();
  }

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">凭据与环境变量</h1>
        <p class="page-desc">集中维护宿主机 <code>env:KEY</code> 托管 Secrets 池、全局运行时环境变量与 GitHub PAT，保存后热生效并自动联动就绪度与 Doctor 巡检。</p>
      </div>
      <div class="action-group">${primaryBtnHtml}</div>
    </div>

    ${alerts.length ? `<div class="action-strip">${alerts.join('')}</div>` : ''}

    <section class="panel">
      <div class="panel-header">
        <div class="subtabs" role="tablist">
          <button type="button" class="subtab-btn ${state.secretsSubtab === 'secrets' ? 'is-active' : ''}" data-action="switch-secrets-subtab" data-subtab="secrets">托管 Secrets 池${missingSecrets.length ? `<span class="tag tag-danger">${missingSecrets.length} 缺</span>` : `<span class="tag tag-ok">${state.hostSecrets.length}</span>`}</button>
          <button type="button" class="subtab-btn ${state.secretsSubtab === 'env' ? 'is-active' : ''}" data-action="switch-secrets-subtab" data-subtab="env">全局环境变量<span class="tag">${state.runtimeEnvVars.length}</span></button>
          <button type="button" class="subtab-btn ${state.secretsSubtab === 'pat' ? 'is-active' : ''}" data-action="switch-secrets-subtab" data-subtab="pat">GitHub PAT${pat && pat.configured ? '<span class="tag tag-ok">已配</span>' : '<span class="tag tag-danger">缺</span>'}</button>
          <button type="button" class="subtab-btn ${state.secretsSubtab === 'webhooks' ? 'is-active' : ''}" data-action="switch-secrets-subtab" data-subtab="webhooks">Webhook 集成<span class="tag">${state.webhooks.length}</span></button>
        </div>
      </div>
      ${subtabBodyHtml}
    </section>
  `;
}

/* ========================= WEBHOOK & OUTBOX SUBTAB ========================= */
function renderWebhooksSubtabHtml() {
  if (state.webhooksError) {
    return `<div class="panel-body"><div class="inline-alert is-danger"><span>读取 Webhook 配置失败：${escapeHtml(state.webhooksError)}</span></div></div>`;
  }
  const hookRows = (state.webhooks || []).length
    ? state.webhooks
        .map((w) => {
          const tokBadge =
            w.token_source === 'missing'
              ? '<span class="tag">未配 Token</span>'
              : `<span class="tag tag-ok">${escapeHtml(w.token_source)} · ${escapeHtml(w.token_masked || '••••')}</span>`;
          const stBadge = w.enabled
            ? '<span class="badge badge-succeeded">已启用</span>'
            : '<span class="badge badge-cancelled">已停用</span>';
          const testing = state.webhookTestingId === w.id;
          return `
            <tr>
              <td><code class="mono">${escapeHtml(w.id)}</code><div class="cell-meta">${escapeHtml(w.source)}</div></td>
              <td><span class="tag">${escapeHtml(w.adapter)}</span></td>
              <td class="mono cell-wrap">${escapeHtml(w.url)}</td>
              <td>${escapeHtml((w.events || []).join(', '))}<div class="cell-meta">${w.repos && w.repos.length ? escapeHtml(w.repos.join(', ')) : '全部仓库'}</div></td>
              <td>${stBadge}<div class="cell-meta">${tokBadge}</div></td>
              <td>
                <div class="action-group">
                  <button type="button" class="btn btn-xs" data-action="test-webhook" data-id="${escapeHtml(w.id)}" ${!isWritable() || testing ? 'disabled' : ''}>${testing ? '测试中…' : '测试'}</button>
                  <button type="button" class="btn btn-xs" data-action="open-webhook-modal" data-id="${escapeHtml(w.id)}" ${!isWritable() ? 'disabled' : ''}>编辑</button>
                  ${w.source === 'ui_override' ? `<button type="button" class="btn btn-xs btn-danger" data-action="open-delete-webhook-modal" data-id="${escapeHtml(w.id)}" ${!isWritable() ? 'disabled' : ''}>移除覆盖</button>` : ''}
                </div>
              </td>
            </tr>`;
        })
        .join('')
    : '<tr><td colspan="6" class="empty-cell">尚未配置出站 Webhook。点击右上角「+ 新增 Webhook」可快速对接 TaskFlow 草案箱（<code>taskflow_draft</code>）或审批单（<code>taskflow_todo</code>）。</td></tr>';

  const delRows = (state.webhookDeliveries || []).length
    ? state.webhookDeliveries
        .map((d) => {
          const stCls =
            d.status === 'Succeeded'
              ? 'badge-succeeded'
              : d.status === 'DeadLetter'
                ? 'badge-failed'
                : 'badge-preparing';
          const canReplay = isWritable() && ['DeadLetter', 'RetryWait', 'Succeeded'].includes(d.status);
          return `
            <tr>
              <td><code class="mono">${escapeHtml(d.webhook_id)}</code></td>
              <td>${escapeHtml(d.event_type)}<div class="cell-meta mono">${escapeHtml(d.repo)}</div></td>
              <td><span class="badge ${stCls}">${escapeHtml(d.status)}</span></td>
              <td class="mono">${d.attempts}/${d.max_attempts}${d.last_http_status ? ` · HTTP ${d.last_http_status}` : ''}</td>
              <td class="cell-meta cell-wrap">${escapeHtml(d.last_error || '-')}</td>
              <td>
                <div class="action-group">
                  <button type="button" class="btn btn-xs" data-action="replay-webhook-delivery" data-delivery-id="${escapeHtml(d.delivery_id)}" ${canReplay ? '' : 'disabled'}>重放</button>
                </div>
              </td>
            </tr>`;
        })
        .join('')
    : '<tr><td colspan="6" class="empty-cell">暂无 Outbox 投递记录。</td></tr>';

  return `
    <div class="panel-body">
      <div class="credentials-notice-bar">存储：<code>&lt;data_dir&gt;/webhooks.store.json</code>（0600，绝不回显明文 Token/HMAC）。失败事件默认 <code>dispatch_immediately: false</code> 防风暴，并经 SQLite Outbox 指数退避重试。</div>
      <div class="table-wrap">
        <table class="data-table">
          <thead>
            <tr><th>ID</th><th>适配器</th><th>目标 URL</th><th>订阅事件 / 仓库</th><th>状态 / 鉴权</th><th>操作</th></tr>
          </thead>
          <tbody>${hookRows}</tbody>
        </table>
      </div>
      <h3 class="section-subtitle">最近 Outbox 投递记录</h3>
      <div class="table-wrap">
        <table class="data-table">
          <thead>
            <tr><th>Webhook</th><th>事件 / 仓库</th><th>状态</th><th>尝试 / HTTP</th><th>最近错误</th><th>操作</th></tr>
          </thead>
          <tbody>${delRows}</tbody>
        </table>
      </div>
    </div>
  `;
}

/* ========================= TAB 5: STORAGE ========================= */
function renderStorageTableInner() {
  const st = state.storage;
  if (state.storageSubtab === 'caches') {
    let list = (st.caches || []).slice();
    if (state.filters.cacheRepo !== 'all') list = list.filter((c) => c.repo === state.filters.cacheRepo);
    if (state.filters.cacheSort === 'size_desc') list.sort((a, b) => b.size_bytes - a.size_bytes);
    else if (state.filters.cacheSort === 'hit_asc') list.sort((a, b) => a.last_hit_at_ms - b.last_hit_at_ms);
    else list.sort((a, b) => b.last_hit_at_ms - a.last_hit_at_ms);

    if (list.length === 0) {
      return '<div class="empty-state"><p class="empty-state-title">没有匹配的 Cache 记录</p></div>';
    }
    return `<div class="table-wrap"><table class="data-table"><thead><tr><th>仓库</th><th>分支作用域</th><th>Cache Key</th><th>体积</th><th>最近命中</th></tr></thead><tbody>
      ${list
        .map(
          (c) => `<tr>
            <td class="mono cell-primary">${escapeHtml(c.repo)}</td>
            <td><span class="tag tag-blue">${escapeHtml(c.scope_branch)}</span></td>
            <td class="mono">${escapeHtml(c.cache_key)}</td>
            <td class="mono">${escapeHtml(formatBytes(c.size_bytes))}</td>
            <td class="cell-meta">${escapeHtml(formatRelativeMs(c.last_hit_at_ms))}</td>
          </tr>`
        )
        .join('')}
    </tbody></table></div>`;
  }
  if (state.storageSubtab === 'artifacts') {
    const arts = st.artifacts || [];
    if (!arts.length) return '<div class="empty-state"><p class="empty-state-title">暂无 Artifact 归档</p></div>';
    return `<div class="table-wrap"><table class="data-table"><thead><tr><th>产物名</th><th>Run ID</th><th>体积</th><th>创建时间</th><th>下载</th></tr></thead><tbody>
      ${arts
        .map(
          (a) => `<tr><td class="cell-primary">${escapeHtml(a.name)}</td><td class="mono">${escapeHtml(a.run_id)}</td><td class="mono">${escapeHtml(formatBytes(a.size_bytes))}</td><td class="cell-meta">${escapeHtml(formatRelativeMs(a.created_at_ms))}</td><td><a class="btn btn-xs" href="/api/v1/readonly/artifacts/${escapeHtml(a.artifact_id)}/download">下载</a></td></tr>`
        )
        .join('')}
    </tbody></table></div>`;
  }
  const orphans = st.orphan_repos || [];
  if (!orphans.length) return '<div class="empty-state"><p class="empty-state-title">无孤儿裸库目录</p></div>';
  return `<div class="table-wrap"><table class="data-table"><thead><tr><th>仓库</th><th>体积</th>${isWritable() ? '<th>操作</th>' : ''}</tr></thead><tbody>
    ${orphans
      .map(
        (o) => `<tr><td class="mono cell-primary">${escapeHtml(o.repo)}</td><td class="mono">${escapeHtml(formatBytes(o.size_bytes))}</td>${isWritable() ? `<td><button type="button" class="btn btn-xs btn-danger" data-action="purge-orphan-repo" data-repo="${escapeHtml(o.repo)}">回收</button></td>` : ''}</tr>`
      )
      .join('')}
  </tbody></table></div>`;
}

function renderStorageShellHtml() {
  if (!isWritable()) {
    const offline = state.mode === 'offline';
    return `
      <div class="page-header">
        <div>
          <h1 class="page-title">存储与缓存治理</h1>
          <p class="page-desc">观测分支作用域 Cache、Artifact 归档与孤儿裸库回收。</p>
        </div>
      </div>
      <section class="panel"><div class="empty-state"><p class="empty-state-title">${offline ? '守护进程离线' : '需要管理权限'}</p><p class="empty-state-desc">${offline ? '守护进程不可达，无法获取存储统计。' : '解锁管理态后可查看存储水位并执行精细化清理。'}</p>${offline ? '' : '<button type="button" class="btn btn-primary" data-action="open-auth-modal">解锁管理态</button>'}</div></section>
    `;
  }
  const st = state.storage;
  const cacheBytes = (st.caches || []).reduce((s, c) => s + (c.size_bytes || 0), 0);
  const artBytes = (st.artifacts || []).reduce((s, a) => s + (a.size_bytes || 0), 0);
  const bareBytes = st.bare_repo_bytes || state.projects.reduce((s, p) => s + (p.bare_repo_bytes || 0), 0);
  const orphanBytes = (st.orphan_repos || []).reduce((s, o) => s + (o.size_bytes || 0), 0);
  const maxBytes = st.cache_max_bytes || state.overview?.storage?.cache_max_bytes || 20 * 1024 ** 3;
  const pct = (val) => Math.min(100, Math.max(val > 0 ? 2 : 0, Math.round((val / maxBytes) * 100)));
  const cacheRepos = Array.from(new Set((st.caches || []).map((c) => c.repo)));

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">存储与缓存治理</h1>
        <p class="page-desc">可视化展示 Cache / Artifacts / 裸库池占用，支持按仓库筛选排序与精细化参数清理（自动回收孤儿 *.bin）。</p>
      </div>
      <div class="action-group"><button type="button" class="btn btn-danger" data-action="open-prune-modal">精细化清理…</button></div>
    </div>

    <section class="panel">
      <div class="storage-breakdown-grid">
        <div class="breakdown-card">
          <div class="breakdown-head"><span>Actions Cache</span><span>${escapeHtml(pct(cacheBytes))}%</span></div>
          <div class="breakdown-val">${escapeHtml(formatBytes(cacheBytes))}</div>
          <progress class="meter-bar" value="${escapeHtml(pct(cacheBytes))}" max="100" aria-label="Cache 占比"></progress>
          <div class="breakdown-note">配额上限 ${escapeHtml(formatBytes(maxBytes))}</div>
        </div>
        <div class="breakdown-card">
          <div class="breakdown-head"><span>Artifacts</span><span>${escapeHtml(st.artifacts.length)} 个</span></div>
          <div class="breakdown-val">${escapeHtml(formatBytes(artBytes))}</div>
          <progress class="meter-bar is-ok" value="${escapeHtml(pct(artBytes))}" max="100" aria-label="Artifacts 占比"></progress>
          <div class="breakdown-note">持久化 zip 产物</div>
        </div>
        <div class="breakdown-card">
          <div class="breakdown-head"><span>托管裸库池</span><span>${escapeHtml(state.projects.length)} 仓</span></div>
          <div class="breakdown-val">${escapeHtml(formatBytes(bareBytes))}</div>
          <progress class="meter-bar is-purple" value="${escapeHtml(pct(bareBytes))}" max="100" aria-label="裸库池占比"></progress>
          <div class="breakdown-note">共享 Git bare repo</div>
        </div>
        <div class="breakdown-card">
          <div class="breakdown-head"><span>待回收孤儿</span><span>${escapeHtml(st.orphan_repos.length)} 项</span></div>
          <div class="breakdown-val">${escapeHtml(formatBytes(orphanBytes))}</div>
          <progress class="meter-bar is-warn" value="${escapeHtml(pct(orphanBytes))}" max="100" aria-label="孤儿占比"></progress>
          <div class="breakdown-note">孤儿 *.bin 会在清理时一并回收</div>
        </div>
      </div>
    </section>

    <section class="panel">
      <div class="panel-header">
        <div class="subtabs" role="tablist">
          <button type="button" class="subtab-btn ${state.storageSubtab === 'caches' ? 'is-active' : ''}" data-action="switch-storage-subtab" data-subtab="caches">Cache (${st.caches.length})</button>
          <button type="button" class="subtab-btn ${state.storageSubtab === 'artifacts' ? 'is-active' : ''}" data-action="switch-storage-subtab" data-subtab="artifacts">Artifacts (${st.artifacts.length})</button>
          <button type="button" class="subtab-btn ${state.storageSubtab === 'repos' ? 'is-active' : ''}" data-action="switch-storage-subtab" data-subtab="repos">孤儿裸库 (${st.orphan_repos.length})</button>
        </div>
        ${
          state.storageSubtab === 'caches'
            ? `<div class="action-group">
                 <select class="select input-sm" data-filter="cacheRepo" aria-label="按仓库筛选缓存">
                   <option value="all">全部仓库</option>
                   ${cacheRepos.map((rp) => `<option value="${escapeHtml(rp)}" ${state.filters.cacheRepo === rp ? 'selected' : ''}>${escapeHtml(rp)}</option>`).join('')}
                 </select>
                 <select class="select input-sm" data-filter="cacheSort" aria-label="缓存排序">
                   <option value="size_desc" ${state.filters.cacheSort === 'size_desc' ? 'selected' : ''}>按体积降序</option>
                   <option value="hit_desc" ${state.filters.cacheSort === 'hit_desc' ? 'selected' : ''}>按最近命中</option>
                   <option value="hit_asc" ${state.filters.cacheSort === 'hit_asc' ? 'selected' : ''}>按最久未用</option>
                 </select>
               </div>`
            : ''
        }
      </div>
      <div id="storage-table-region">${renderStorageTableInner()}</div>
    </section>
  `;
}

/* ========================= TAB 6: DOCTOR & HOST PROFILES ========================= */
function renderDoctorHtml() {
  const pat = state.githubPat;
  const readySecrets = state.hostSecrets.filter((s) => s.source !== 'missing').length;
  const missingSecrets = state.hostSecrets.length - readySecrets;
  const labels = state.runnerConfig ? Object.entries(state.runnerConfig.labels || {}) : [];
  const profiles = state.runnerConfig ? Object.entries(state.runnerConfig.host_profiles || {}) : [];
  const rank = { FAIL: 0, WARN: 1, PASS: 2 };
  const sortedChecks = state.doctorChecks.slice().sort((a, b) => (rank[a.status] ?? 9) - (rank[b.status] ?? 9));

  const summaryBody = !isWritable()
    ? '<div class="cell-meta">解锁管理态后显示 GitHub PAT、托管 Secrets 池与全局环境变量就绪摘要。</div>'
    : `<div class="doctor-summary-strip">
         <div class="pat-meta-item">
           <div class="pat-meta-label">GitHub PAT</div>
           <div class="pat-meta-value">${pat ? patSourceBadge(pat.source) : '<span class="tag">读取中</span>'} <span class="meta-inline mono">${escapeHtml(pat?.masked_preview || (pat ? '未配置' : '-'))}</span></div>
         </div>
         <div class="pat-meta-item">
           <div class="pat-meta-label">托管 Secrets 就绪率</div>
           <div class="pat-meta-value mono">${readySecrets} / ${state.hostSecrets.length} ${missingSecrets > 0 ? `<span class="tag tag-danger">${missingSecrets} 缺</span>` : '<span class="tag tag-ok">全部就绪</span>'}</div>
         </div>
         <div class="pat-meta-item">
           <div class="pat-meta-label">全局环境变量</div>
           <div class="pat-meta-value mono">${state.runtimeEnvVars.length} 项</div>
         </div>
       </div>`;

  const checksHtml =
    sortedChecks.length === 0
      ? '<div class="empty-state"><p class="empty-state-title">尚未执行巡检</p><p class="empty-state-desc">点击“重新运行巡检”核验 Git、Node、Docker、网桥连通性、PAT 与 Secrets 引用。</p></div>'
      : `<div class="check-list">${sortedChecks
          .map(
            (c) => `<div class="check-row ${c.status === 'FAIL' ? 'is-fail' : c.status === 'WARN' ? 'is-warn' : ''}">
              <div><div class="cell-primary">${escapeHtml(c.name)}</div><div class="cell-meta mono">${escapeHtml(c.detail)}</div></div>
              <div class="action-group">
                ${
                  c.action_tab && isWritable()
                    ? `<button type="button" class="btn btn-xs btn-primary" data-action="goto-secrets-tab" data-subtab="${escapeHtml(c.action_subtab || 'secrets')}">${escapeHtml(c.action_label || '去处理')}</button>`
                    : ''
                }
                <span class="tag ${c.status === 'PASS' ? 'tag-ok' : c.status === 'FAIL' ? 'tag-danger' : 'tag-warn'}">${escapeHtml(c.status)}</span>
              </div>
            </div>`
          )
          .join('')}</div>`;

  const labelRows =
    labels.length === 0
      ? '<tr><td colspan="3" class="cell-meta">解锁管理态后显示生效标签路由表</td></tr>'
      : labels
          .map(
            ([lbl, route]) => `<tr><td class="mono cell-primary">${escapeHtml(lbl)}</td><td><span class="tag tag-blue">${escapeHtml(route.backend)}</span></td><td class="mono">${escapeHtml(route.profile || route.image || `skipped_as_success=${route.skipped_as_success}`)}</td></tr>`
          )
          .join('');

  const profilesHtml =
    profiles.length === 0
      ? '<div class="cell-meta">解锁管理态后显示 Host Profile 工具链配置</div>'
      : profiles
          .map(
            ([name, cfg]) => `
              <div class="profile-grid">
                <div class="profile-card">
                  <div class="pat-meta-label">Profile 名称</div>
                  <div class="pat-meta-value mono">${escapeHtml(name)} (shell: ${escapeHtml(cfg.shell)})</div>
                </div>
                <div class="profile-card">
                  <div class="pat-meta-label">extra_path</div>
                  ${
                    cfg.extra_path && cfg.extra_path.length
                      ? `<ul class="path-list mono">${cfg.extra_path.map((p) => `<li>${escapeHtml(p)}</li>`).join('')}</ul>`
                      : '<div class="cell-meta">默认系统 PATH</div>'
                  }
                </div>
                <div class="profile-card">
                  <div class="pat-meta-label">环境变量白名单（inherit=${cfg.inherit_host_env}）</div>
                  <div class="job-mini-group">${(cfg.allow_env_keys || []).map((k) => `<span class="tag mono">${escapeHtml(k)}</span>`).join('')}</div>
                </div>
              </div>`
          )
          .join('');

  const draining = Boolean(state.overview && state.overview.draining);
  const overrideActive = Boolean(state.runnerConfig && state.runnerConfig.override_active);
  const vc = state.versionCheck;
  let versionAlertHtml = '';
  if (vc) {
    if (vc.error) {
      versionAlertHtml = `<div class="inline-alert is-warn"><span>版本检查失败（当前 v${escapeHtml(vc.current_version)}）：${escapeHtml(vc.error)}</span></div>`;
    } else if (vc.update_available && vc.latest_tag) {
      const safeLink =
        typeof vc.release_url === 'string' && vc.release_url.startsWith('https://')
          ? `<a class="btn btn-xs btn-primary" href="${escapeHtml(vc.release_url)}" target="_blank" rel="noopener noreferrer">查看 Release</a>`
          : '';
      versionAlertHtml = `<div class="inline-alert is-warn"><span>发现新版本：<code class="mono">${escapeHtml(vc.latest_tag)}</code>${vc.prerelease ? '（预发布）' : ''}，当前运行 <code class="mono">v${escapeHtml(vc.current_version)}</code></span>${safeLink}</div>`;
    } else {
      versionAlertHtml = `<div class="inline-alert is-ok"><span>当前已是最新版本：<code class="mono">v${escapeHtml(vc.current_version)}</code>${vc.latest_tag ? `（远端 ${escapeHtml(vc.latest_tag)}）` : ''}</span></div>`;
    }
  }

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">环境诊断、Host Profile 与标签路由</h1>
        <p class="page-desc">展示只读凭据摘要、Host Profile 工具链配置、热生效 Runner 标签路由覆盖、维护排空开关及巡检结果。</p>
      </div>
      <div class="action-group">
        ${isWritable() ? `<button type="button" class="btn" data-action="check-version" ${state.versionChecking ? 'disabled' : ''}>${state.versionChecking ? '检查中…' : '检查版本更新'}</button>` : ''}
        ${isWritable() ? `<button type="button" class="btn ${draining ? 'btn-primary' : 'btn-danger'}" data-action="toggle-drain" data-draining="${draining ? 'false' : 'true'}">${draining ? '恢复调度' : '进入维护排空'}</button>` : ''}
        ${isWritable() ? `<button type="button" class="btn btn-primary" data-action="run-doctor" ${state.doctorRunning ? 'disabled' : ''}>${state.doctorRunning ? '巡检中...' : '重新运行巡检'}</button>` : ''}
      </div>
    </div>

    ${versionAlertHtml ? `<div class="action-strip">${versionAlertHtml}</div>` : ''}

    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">凭据与环境变量就绪摘要（只读）</h2>
          <div class="panel-subtitle">统一维护入口已收归「凭据与环境变量」页签，避免重复表单</div>
        </div>
        ${isWritable() ? '<button type="button" class="btn btn-sm btn-primary" data-action="goto-secrets-tab" data-subtab="secrets">前往凭据与环境变量管理</button>' : ''}
      </div>
      <div class="panel-body">${summaryBody}</div>
    </section>

    <section class="panel">
      <div class="panel-header">
        <h2 class="panel-title">环境巡检结果（异常优先排序）</h2>
        <span class="cell-meta">上次巡检：${state.doctorLastRunMs ? escapeHtml(formatRelativeMs(state.doctorLastRunMs)) : '尚未运行'}</span>
      </div>
      ${checksHtml}
    </section>

    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Runner 标签路由表 ${overrideActive ? '<span class="tag tag-warn">UI 覆盖生效</span>' : '<span class="tag">TOML 默认</span>'}</h2>
          <div class="panel-subtitle">支持热覆盖 <code>runner.override.json</code>，保存后立即影响后续调度</div>
        </div>
        <div class="action-group">
          <button type="button" class="btn btn-sm" data-action="open-runner-routes-modal" ${!isWritable() ? 'disabled' : ''}>编辑标签路由</button>
          ${overrideActive ? `<button type="button" class="btn btn-sm btn-danger" data-action="reset-runner-routes" ${!isWritable() ? 'disabled' : ''}>恢复 TOML 默认</button>` : ''}
        </div>
      </div>
      <div class="table-wrap"><table class="data-table"><thead><tr><th>runs-on 标签</th><th>后端</th><th>目标配置</th></tr></thead><tbody>${labelRows}</tbody></table></div>
    </section>

    <section class="panel">
      <div class="panel-header"><h2 class="panel-title">Host Profile 工具链配置（只读）</h2><span class="cell-meta">核对 nvm Node / Cargo / Go 是否已加入 extra_path</span></div>
      <div class="panel-body">${profilesHtml}</div>
    </section>
  `;
}

function renderMainView() {
  renderChrome();
  let html = '';
  if (state.tab === 'overview') html = renderOverviewHtml();
  else if (state.tab === 'projects') html = renderProjectsShellHtml();
  else if (state.tab === 'runs') html = renderRunsShellHtml();
  else if (state.tab === 'secrets') html = renderCredentialsShellHtml();
  else if (state.tab === 'storage') html = renderStorageShellHtml();
  else html = renderDoctorHtml();
  dom.viewContainer.innerHTML = html;
}

/* ========================= STRICTLY READ-ONLY DETAIL DRAWER ========================= */
function closeSse() {
  if (state.drawer.eventSource) {
    state.drawer.eventSource.close();
    state.drawer.eventSource = null;
  }
}

async function copyTextToClipboard(text) {
  if (navigator.clipboard?.writeText) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch (_err) {
      // Fall through to execCommand fallback (e.g., plain HTTP LAN origin).
    }
  }
  try {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.className = 'sr-only';
    document.body.appendChild(ta);
    ta.select();
    const ok = typeof document.execCommand === 'function' ? document.execCommand('copy') : false;
    ta.remove();
    return Boolean(ok);
  } catch (_err) {
    return false;
  }
}

function classifyLogLine(line) {
  return logSeverityClass(line);
}

function renderHighlightedText(text, query) {
  const clean = stripAnsi(text);
  if (!query) return escapeHtml(clean);
  const lower = clean.toLowerCase();
  const ql = query.toLowerCase();
  let out = '';
  let pos = 0;
  while (pos < clean.length) {
    const idx = lower.indexOf(ql, pos);
    if (idx === -1) {
      out += escapeHtml(clean.slice(pos));
      break;
    }
    out += escapeHtml(clean.slice(pos, idx));
    out += `<mark>${escapeHtml(clean.slice(idx, idx + query.length))}</mark>`;
    pos = idx + query.length;
  }
  return out;
}

function formatLogHitText(matched, total, isFiltered) {
  return isFiltered ? `${matched} / ${total} 行` : `${total} 行`;
}

function updateDrawerStreamPill() {
  const pill = document.getElementById('drawer-stream-pill');
  if (!pill) return;
  const isLive = state.drawer.streamState === 'live';
  pill.className = `log-stream-pill ${isLive ? 'is-live' : 'is-eof'}`;
  pill.textContent = isLive ? '● 实时推流中' : '■ 已收敛 (EOF)';
}

function rerenderDrawerLogStream() {
  const box = document.getElementById('drawer-log-stream');
  const hitEl = document.getElementById('drawer-log-hits');
  if (!box) return;
  const rawLines = state.drawer.logLines || [];
  const q = state.drawer.logSearch.trim();
  const res = filterDrawerLogLines(rawLines, state.drawer.logLevel, q);
  state.drawer.matchedLogCount = res.matches.length;

  const html = res.matches.map((m) => {
    const cls = classifyLogLine(m.cleanLine);
    return `<div class="log-line ${cls}"><span class="log-line-num">${String(m.index + 1).padStart(3, ' ')}</span><span class="log-line-text">${renderHighlightedText(m.cleanLine, q)}</span></div>`;
  });

  box.innerHTML = html.length
    ? html.join('')
    : rawLines.length === 0
      ? '<div class="log-empty">等待日志输出…</div>'
      : '<div class="log-empty">无匹配日志行（可切换“全部日志”或清空搜索词）</div>';
  if (hitEl) {
    hitEl.textContent = formatLogHitText(res.matches.length, res.total, res.filtered);
  }
  if (state.drawer.followLogs) {
    box.scrollTop = box.scrollHeight;
  }
}

function connectJobSse(runId, jobRunId, isAlreadyTerminal) {
  closeSse();
  state.drawer.logLines = [];
  state.drawer.matchedLogCount = 0;
  state.drawer.streamState = isAlreadyTerminal ? 'eof' : 'live';
  updateDrawerStreamPill();
  rerenderDrawerLogStream();
  if (!runId || !jobRunId || typeof EventSource === 'undefined') return;
  const es = new EventSource(`/runs/${encodeURIComponent(runId)}/jobs/${encodeURIComponent(jobRunId)}/events`);
  es.onmessage = (ev) => {
    const line = String(ev.data ?? '');
    state.drawer.logLines.push(line);
    const box = document.getElementById('drawer-log-stream');
    const hitEl = document.getElementById('drawer-log-hits');
    const q = state.drawer.logSearch.trim();
    const ql = q.toLowerCase();
    const clean = stripAnsi(line);
    const isFiltered = state.drawer.logLevel === 'warn_err' || Boolean(ql);
    const passesLevel = state.drawer.logLevel !== 'warn_err' || isWarnOrErrorLog(clean);
    const passesQuery = !ql || clean.toLowerCase().includes(ql);
    if (passesLevel && passesQuery) {
      state.drawer.matchedLogCount += 1;
      if (box) {
        if (box.querySelector('.log-empty')) box.innerHTML = '';
        const row = document.createElement('div');
        row.className = `log-line ${classifyLogLine(clean)}`;
        row.innerHTML = `<span class="log-line-num">${String(state.drawer.logLines.length).padStart(3, ' ')}</span><span class="log-line-text">${renderHighlightedText(clean, q)}</span>`;
        box.appendChild(row);
        if (state.drawer.followLogs) box.scrollTop = box.scrollHeight;
      }
    }
    if (hitEl) {
      hitEl.textContent = formatLogHitText(
        state.drawer.matchedLogCount,
        state.drawer.logLines.length,
        isFiltered
      );
    }
  };
  es.addEventListener('done', () => {
    state.drawer.streamState = 'eof';
    updateDrawerStreamPill();
    closeSse();
    if (!isAlreadyTerminal && state.drawer.open && state.drawer.runId === runId) {
      const savedLines = state.drawer.logLines;
      const savedMatched = state.drawer.matchedLogCount;
      api
        .getRunDetail(runId)
        .then((detail) => {
          if (!state.drawer.open || state.drawer.runId !== runId) return;
          state.drawer.detail = detail;
          state.drawer.logLines = savedLines;
          state.drawer.matchedLogCount = savedMatched;
          renderDrawerContent();
        })
        .catch(() => {});
    }
  });
  es.onerror = () => {
    state.drawer.streamState = 'eof';
    updateDrawerStreamPill();
    closeSse();
  };
  state.drawer.eventSource = es;
}

function getSelectedDrawerJobDetail() {
  const detail = state.drawer.detail;
  if (!detail) return null;
  const jobs = detail.jobs || [];
  return jobs.find((j) => j.job.job_run_id === state.drawer.selectedJobId) || jobs[0] || null;
}

function renderDrawerContent() {
  const detail = state.drawer.detail;
  if (!detail) {
    dom.drawerTitle.textContent = '运行详情';
    dom.drawerRunDuration.textContent = '';
    dom.drawerSubtitle.innerHTML = '';
    dom.drawerBody.innerHTML = '<div class="empty-state"><p class="empty-state-title">正在加载运行详情…</p></div>';
    return;
  }
  const run = detail.run;
  const jobs = detail.jobs || [];
  const selected = getSelectedDrawerJobDetail();
  const job = selected?.job || null;

  dom.drawerTitle.textContent = `${run.workflow_name} (#${run.run_attempt})`;
  dom.drawerRunDuration.textContent = `总耗时 ${formatDurationMs(run.started_at_ms, run.finished_at_ms)}`;
  dom.drawerSubtitle.innerHTML = `${renderStatusBadge('workflow', run.status)} <span class="mono">${escapeHtml(run.repo)}</span> <span class="mono">${escapeHtml(run.ref_name)}</span>`;

  const jobsHtml =
    jobs.length === 0
      ? '<p class="cell-meta">暂无 Job 实例</p>'
      : `<div class="job-pill-list">${jobs
          .map(
            (jd) => `<button type="button" class="job-pill ${job && jd.job.job_run_id === job.job_run_id ? 'is-selected' : ''}" data-action="select-drawer-job" data-job-id="${escapeHtml(jd.job.job_run_id)}">
              ${renderStatusBadge('job', jd.job.status)}
              <span>${escapeHtml(jd.job.display_name)}</span>
              <span class="tag">${escapeHtml(jd.job.resolved_backend)}</span>
              <span class="meta-inline mono">${escapeHtml(formatDurationMs(jd.job.started_at_ms, jd.job.finished_at_ms))}</span>
            </button>`
          )
          .join('')}</div>`;

  const errorCallout =
    job && job.error_message
      ? `<div class="error-callout"><strong>异常摘要：</strong><span class="mono">${escapeHtml(job.error_message)}</span></div>`
      : '';

  const stepsHtml =
    !selected || !selected.steps.length
      ? '<p class="cell-meta">暂无 Step 执行明细</p>'
      : `<div class="step-list">${selected.steps
          .map(
            (s) => `<div class="step-row">
              <div class="step-row-left"><span class="tag">${escapeHtml(s.phase)}</span><span class="mono">${escapeHtml(s.step_name)}</span></div>
              <div class="step-row-right">
                <span class="meta-inline mono">${s.started_at_ms ? escapeHtml(formatDurationMs(s.started_at_ms, s.finished_at_ms)) : '-'}</span>
                ${s.exit_code != null ? `<span class="tag ${s.exit_code === 0 ? 'tag-ok' : 'tag-danger'} mono">exit ${s.exit_code}</span>` : ''}
                ${renderStatusBadge('job', s.status)}
              </div>
            </div>`
          )
          .join('')}</div>`;

  const artifactsHtml =
    !(detail.artifacts || []).length
      ? '<p class="cell-meta">本次运行未上传 Artifact。</p>'
      : `<div class="step-list">${detail.artifacts
          .map(
            (a) => `<div class="step-row"><span>${escapeHtml(a.name)} <span class="meta-inline mono">(${escapeHtml(formatBytes(a.size_bytes))})</span></span><a class="btn btn-xs" href="/api/v1/readonly/artifacts/${escapeHtml(a.artifact_id)}/download">下载</a></div>`
          )
          .join('')}</div>`;

  const isLive = state.drawer.streamState === 'live';
  dom.drawerBody.innerHTML = `
    <div class="run-meta-grid">
      <div class="run-meta-box"><div class="run-meta-k">Run ID</div><div class="run-meta-v mono">${escapeHtml(run.run_id)}</div></div>
      <div class="run-meta-box"><div class="run-meta-k">Commit SHA</div><div class="run-meta-v mono">${escapeHtml((run.head_sha || '').slice(0, 12))}</div></div>
      <div class="run-meta-box"><div class="run-meta-k">触发源 / 事件</div><div class="run-meta-v">${escapeHtml(run.trigger_source)} / ${escapeHtml(run.event_name)}</div></div>
    </div>

    <div><h3 class="drawer-section-title">Job Matrix / DAG</h3>${jobsHtml}</div>
    ${errorCallout}
    <div><h3 class="drawer-section-title">Step 执行明细（含耗时与 Exit Code）</h3>${stepsHtml}</div>

    <div>
      <h3 class="drawer-section-title">SSE 实时脱敏日志流</h3>
      <div class="log-terminal">
        <div class="log-terminal-bar">
          <span class="mono">${job ? escapeHtml(job.log_rel_path || job.job_run_id) : '-'}</span>
          <span id="drawer-stream-pill" class="log-stream-pill ${isLive ? 'is-live' : 'is-eof'}">${isLive ? '● 实时推流中' : '■ 已收敛 (EOF)'}</span>
        </div>
        <div class="log-toolbar-row">
          <button type="button" class="log-filter-btn ${state.drawer.logLevel === 'all' ? 'is-active' : ''}" data-action="set-log-level" data-level="all">全部日志</button>
          <button type="button" class="log-filter-btn ${state.drawer.logLevel === 'warn_err' ? 'is-active' : ''}" data-action="set-log-level" data-level="warn_err">仅警告/错误</button>
          <input type="search" id="inp-log-search" class="log-search-input mono" placeholder="搜索高亮日志关键字…" value="${escapeHtml(state.drawer.logSearch)}" data-log-search="true" aria-label="搜索日志">
          <span id="drawer-log-hits" class="log-hit-count"></span>
          <label class="checkbox-row"><input type="checkbox" ${state.drawer.followLogs ? 'checked' : ''} data-action="toggle-follow-logs"><span>跟随</span></label>
          <button type="button" class="log-dark-btn" data-action="copy-drawer-logs">复制</button>
          <button type="button" class="log-dark-btn" data-action="download-drawer-logs">下载 .log</button>
        </div>
        <div id="drawer-log-stream" class="log-terminal-body"></div>
      </div>
    </div>

    <div>
      <h3 class="drawer-section-title">GITHUB_STEP_SUMMARY</h3>
      <div class="summary-box mono">${escapeHtml(selected?.summary_markdown || '无摘要输出')}</div>
    </div>
    <div><h3 class="drawer-section-title">Artifact 归档</h3>${artifactsHtml}</div>
  `;
  rerenderDrawerLogStream();
}

function isJobStatusTerminal(status) {
  return ['Succeeded', 'Failed', 'Cancelled', 'Skipped'].includes(status);
}

async function openDrawer(runId, triggerEl) {
  closeSse();
  state.openRowMenuRepo = null;
  state.drawer.open = true;
  state.drawer.runId = runId;
  state.drawer.detail = null;
  state.drawer.selectedJobId = null;
  state.drawer.logLevel = 'all';
  state.drawer.logSearch = '';
  state.drawer.logLines = [];
  state.drawer.matchedLogCount = 0;
  state.drawer.streamState = 'eof';
  state.drawer.triggerEl = triggerEl || document.activeElement;
  renderDrawerContent();
  dom.drawerBackdrop.classList.remove('is-hidden');
  dom.detailDrawer.classList.remove('is-hidden');
  dom.detailDrawer.setAttribute('aria-hidden', 'false');
  dom.drawerBody.scrollTop = 0;

  try {
    const detail = await api.getRunDetail(runId);
    if (!state.drawer.open || state.drawer.runId !== runId) return;
    state.drawer.detail = detail;
    const defaultEntry = selectDefaultDrawerJob(detail.jobs || []);
    const firstJob = defaultEntry?.job || null;
    state.drawer.selectedJobId = firstJob?.job_run_id || null;
    renderDrawerContent();
    if (firstJob) {
      connectJobSse(runId, firstJob.job_run_id, isJobStatusTerminal(firstJob.status));
    }
  } catch (err) {
    if (state.drawer.open && state.drawer.runId === runId) {
      dom.drawerBody.innerHTML = `<div class="error-callout">加载运行详情失败：${escapeHtml(err.message)}</div>`;
    }
    toast(err.message, true);
  }
}

function closeDrawer() {
  closeSse();
  if (!state.drawer.open) return;
  state.drawer.open = false;
  state.drawer.runId = null;
  state.drawer.detail = null;
  state.drawer.selectedJobId = null;
  state.drawer.logLevel = 'all';
  state.drawer.followLogs = true;
  state.drawer.logSearch = '';
  state.drawer.logLines = [];
  state.drawer.matchedLogCount = 0;
  dom.drawerBody.scrollTop = 0;
  dom.drawerBackdrop.classList.add('is-hidden');
  dom.detailDrawer.classList.add('is-hidden');
  dom.detailDrawer.setAttribute('aria-hidden', 'true');
  if (state.drawer.triggerEl && typeof state.drawer.triggerEl.focus === 'function') {
    state.drawer.triggerEl.focus();
  }
  state.drawer.triggerEl = null;
}

/* ========================= FIXED-DIMENSION MODALS ========================= */
async function loadTriggerCatalog(repo, preserveSelection = false) {
  if (!repo || !isWritable()) return;
  state.triggerCatalogRepo = repo;
  state.triggerCatalogLoading = true;
  state.triggerCatalogError = null;
  if (state.modal.open && state.modal.kind === 'trigger') renderModalContent();
  try {
    const cat = await api.getProjectCatalog(repo);
    if (!state.modal.open || state.modal.kind !== 'trigger' || state.triggerCatalogRepo !== repo) return;
    state.triggerCatalog = cat;
    const trig = state.draftStore.getState().trigger;
    if (trig && !preserveSelection) {
      if (trig.target_kind === 'branch' && cat.branches.length && !cat.branches.includes(trig.target_value)) {
        trig.target_value = cat.default_branch || cat.branches[0];
      } else if (trig.target_kind === 'tag' && cat.tags.length && !cat.tags.includes(trig.target_value)) {
        trig.target_value = cat.tags[0];
      }
      if (!trig.workflow && cat.workflows.length) {
        trig.workflow = cat.workflows[0].file;
      }
      const wfObj = cat.workflows.find((w) => w.file === trig.workflow);
      if (wfObj && Object.keys(trig.inputs || {}).length === 0) {
        wfObj.inputs.forEach((inp) => {
          trig.inputs[inp.name] = String(inp.default_value ?? '');
        });
      }
    }
  } catch (err) {
    if (state.modal.open && state.modal.kind === 'trigger' && state.triggerCatalogRepo === repo) {
      state.triggerCatalog = null;
      state.triggerCatalogError = err.message;
    }
  } finally {
    if (state.modal.open && state.modal.kind === 'trigger' && state.triggerCatalogRepo === repo) {
      state.triggerCatalogLoading = false;
      renderModalContent();
    }
  }
}

function openModal(kind, payload, triggerEl) {
  state.openRowMenuRepo = null;
  state.modal.open = true;
  state.modal.kind = kind;
  state.modal.payload = payload || null;
  state.modal.triggerEl = triggerEl || document.activeElement;

  dom.modalDialog.classList.toggle(
    'is-compact',
    kind === 'auth' ||
      kind === 'delete-project' ||
      kind === 'clear-pat' ||
      kind === 'clear-host-secret' ||
      kind === 'delete-global-env' ||
      kind === 'delete-webhook'
  );
  dom.modalDialog.classList.toggle('is-project', kind === 'project');
  dom.modalDialog.classList.toggle('is-pat', kind === 'github-pat');
  dom.modalDialog.classList.toggle('is-secret', kind === 'host-secret');
  dom.modalDialog.classList.toggle('is-env', kind === 'global-env');
  dom.modalDialog.classList.toggle('is-prune', kind === 'prune-storage');
  dom.modalDialog.classList.toggle('is-approval', kind === 'approval');

  if (kind === 'project') {
    const existing = payload?.repo ? state.projects.find((p) => p.repo === payload.repo) : null;
    state.draftStore.openProject(existing);
  } else if (kind === 'trigger') {
    state.triggerCatalog = null;
    state.triggerCatalogError = null;
    const repo = payload?.repo || state.projects[0]?.repo || '';
    state.draftStore.openTrigger({
      repo,
      target_kind: payload?.target_kind || 'branch',
      target_value: payload?.target_value || 'main',
      workflow: payload?.workflow || '',
      job: payload?.job || '',
      inputs: payload?.inputs || {},
      report_status: Boolean(payload?.report_status),
    });
    loadTriggerCatalog(repo, Boolean(payload?.workflow || payload?.target_value));
  } else if (kind === 'approval') {
    state.draftStore.openApproval(payload.approval, payload.decision);
  } else if (kind === 'prune-storage') {
    state.draftStore.openPrune();
  } else if (kind === 'github-pat') {
    state.draftStore.openGithubPat();
  } else if (kind === 'host-secret') {
    const existing = payload?.key ? state.hostSecrets.find((s) => s.key === payload.key) : null;
    const target = existing || (payload?.key ? { key: payload.key, source: 'missing' } : null);
    state.draftStore.openHostSecret(target, payload?.mode);
  } else if (kind === 'global-env') {
    const existing = payload?.key ? state.runtimeEnvVars.find((e) => e.key === payload.key) : null;
    state.draftStore.openGlobalEnv(existing);
  } else if (kind === 'webhook') {
    const existing = payload?.id ? state.webhooks.find((w) => w.id === payload.id) : null;
    state.draftStore.openWebhook(existing);
  } else if (kind === 'runner-routes') {
    state.draftStore.openRunnerRoutes(
      state.runnerConfig?.labels || {},
      state.runnerConfig?.host_profiles || {}
    );
  }

  renderModalContent();
  dom.modalBackdrop.classList.remove('is-hidden');
  dom.modalDialog.classList.remove('is-hidden');
  dom.modalDialog.setAttribute('aria-hidden', 'false');
  dom.modalBody.scrollTop = 0;
  const firstInput = dom.modalBody.querySelector('input:not([disabled]), select:not([disabled]), textarea:not([disabled]), button:not([disabled])');
  if (firstInput) firstInput.focus();
}

function closeModal() {
  if (!state.modal.open) return;
  state.modal.open = false;
  state.modal.kind = null;
  state.modal.payload = null;
  state.triggerCatalog = null;
  state.triggerCatalogLoading = false;
  state.triggerCatalogError = null;
  state.draftStore.resetAll();
  dom.modalBody.scrollTop = 0;
  dom.modalBackdrop.classList.add('is-hidden');
  dom.modalDialog.classList.add('is-hidden');
  dom.modalDialog.setAttribute('aria-hidden', 'true');
  if (state.modal.triggerEl && typeof state.modal.triggerEl.focus === 'function') {
    state.modal.triggerEl.focus();
  }
  state.modal.triggerEl = null;
}

function describeRepoPreview(raw) {
  const trimmed = String(raw || '').trim();
  if (!trimmed) {
    return {
      text: '支持直接粘贴 owner/repo、git@github.com:owner/repo.git 或 https://github.com/owner/repo.git，保存时自动解析。',
      cls: 'form-hint',
    };
  }
  const parsed = normalizeRepoInput(trimmed);
  if (!parsed.ok) return { text: parsed.error, cls: 'form-hint is-error' };
  return {
    text: parsed.transformed ? `将自动识别为托管坐标：${parsed.repo}` : `有效仓库坐标：${parsed.repo}`,
    cls: 'form-hint is-ok',
  };
}

function getSecretRefStatus(refVal) {
  const raw = String(refVal || '').trim();
  if (!raw) return { label: '待填写', cls: 'tag' };
  if (!raw.startsWith('env:')) return { label: '需 env:', cls: 'tag tag-danger' };
  const target = raw.slice(4).trim();
  if (!target) return { label: '变量名为空', cls: 'tag tag-danger' };
  const found = state.hostSecrets.find((s) => s.key === target);
  if (found && found.source !== 'missing') return { label: '✓ 已就绪', cls: 'tag tag-ok' };
  return { label: '⚠ 缺失', cls: 'tag tag-warn' };
}

function renderEnvKeyWarnHtml(rawKey) {
  const info = checkGlobalEnvKeyWarning(rawKey);
  if (!info) return '<div class="form-hint">仅支持非敏感运行时变量；如为令牌或密码请改用「托管 Secrets 池」。</div>';
  return `<div class="form-hint ${info.level === 'error' ? 'is-error' : 'is-warn'}">${escapeHtml(info.message)}</div>`;
}

function estimatePruneBytes(prune) {
  const st = state.storage;
  let total = 0;
  if (prune.scope === 'all') {
    total += (st.caches || []).reduce((s, c) => s + (c.size_bytes || 0), 0);
    total += (st.artifacts || []).reduce((s, a) => s + (a.size_bytes || 0), 0);
  } else if (prune.scope === 'repo' && prune.repo !== 'all') {
    total += (st.caches || [])
      .filter((c) => c.repo === prune.repo)
      .reduce((s, c) => s + (c.size_bytes || 0), 0);
  } else if (prune.scope === 'expired') {
    const days = Math.max(1, Number(prune.max_age_days || 14));
    const cutoff = Date.now() - days * 86400000;
    total += (st.caches || [])
      .filter((c) => (c.last_hit_at_ms || 0) < cutoff)
      .reduce((s, c) => s + (c.size_bytes || 0), 0);
  }
  if (prune.purge_orphans || prune.scope === 'orphans') {
    total += (st.orphan_repos || []).reduce((s, o) => s + (o.size_bytes || 0), 0);
  }
  return total;
}

function renderModalContent() {
  const kind = state.modal.kind;
  const dState = state.draftStore.getState();

  if (kind === 'auth') {
    dom.modalTitle.textContent = isWritable() ? '管理会话状态' : '解锁管理控制面';
    if (isWritable()) {
      dom.modalBody.innerHTML = '<p>当前已解锁管理会话（HttpOnly; SameSite=Strict），所有写请求均携带 X-ActFlow-Admin CSRF 校验。</p>';
      dom.modalFooter.innerHTML =
        '<button type="button" class="btn" data-action="close-modal">关闭</button>' +
        '<button type="button" class="btn btn-danger" data-action="logout-admin">锁定为只读态</button>';
    } else {
      dom.modalBody.innerHTML = `
        <div class="form-field">
          <label class="form-label" for="fld-auth-token">admin_token</label>
          <input id="fld-auth-token" class="input mono" type="password" value="${escapeHtml(dState.authToken)}" data-draft="authToken" placeholder="输入 daemon.runtime.json 中的 admin_token">
          <div class="form-hint">提示：按下 Enter 可直接提交解锁。</div>
          <div class="form-error">${escapeHtml(dState.authError)}</div>
        </div>`;
      dom.modalFooter.innerHTML =
        '<button type="button" class="btn" data-action="close-modal">取消</button>' +
        '<button type="button" class="btn btn-primary" data-action="submit-login">验证并解锁</button>';
    }
    return;
  }

  if (kind === 'project') {
    const draft = dState.project;
    const isEdit = draft.mode === 'edit';
    const preview = describeRepoPreview(draft.repo);
    const envSection =
      draft.envEditorMode === 'visual'
        ? `<div class="env-card-list">
             ${
               draft.environmentsList.length === 0
                 ? '<div class="form-hint">尚未配置受保护环境；点击“+ 添加环境”可可视化设置审批门禁与环境级变量。</div>'
                 : draft.environmentsList
                     .map(
                       (env, idx) => `
                         <div class="env-card">
                           <div class="env-card-head">
                             <input class="input input-sm mono" type="text" placeholder="如 production" value="${escapeHtml(env.name)}" data-env-idx="${idx}" data-env-field="name">
                             <div class="action-group">
                               <label class="checkbox-row"><input type="checkbox" ${env.require_approval ? 'checked' : ''} data-env-idx="${idx}" data-env-check="require_approval"> 需要人工审批</label>
                               <button type="button" class="btn btn-xs btn-danger" data-action="remove-env-card" data-env-idx="${idx}">移除</button>
                             </div>
                           </div>
                           <div class="env-card-grid">
                             <div class="form-field">
                               <label class="form-label">Vars (KEY=VALUE)</label>
                               <textarea class="textarea mono" rows="2" data-env-idx="${idx}" data-env-field="varsText">${escapeHtml(env.varsText)}</textarea>
                             </div>
                             <div class="form-field">
                               <label class="form-label">Secrets (KEY=env:VAR)</label>
                               <textarea class="textarea mono" rows="2" data-env-idx="${idx}" data-env-field="secretRefsText">${escapeHtml(env.secretRefsText)}</textarea>
                             </div>
                           </div>
                         </div>`
                     )
                     .join('')
             }
           </div>`
        : `<textarea class="textarea mono" rows="5" data-draft="project.environmentsText" placeholder='{"production":{"require_approval":true,"vars":{},"secrets":{"KEY":"env:PROD_KEY"}}}'>${escapeHtml(draft.environmentsText)}</textarea>`;

    dom.modalTitle.textContent = isEdit ? `编辑托管项目 · ${draft.repo}` : '新增托管 Git 项目';
    dom.modalBody.innerHTML = `
      <div class="form-grid">
        <div class="form-field is-full">
          <label class="form-label" for="fld-proj-repo">GitHub 仓库地址或坐标</label>
          <input id="fld-proj-repo" class="input mono" type="text" autocomplete="off" spellcheck="false" placeholder="git@github.com:org/repo.git 或 owner/repo" value="${escapeHtml(draft.repo)}" data-draft="project.repo" ${isEdit ? 'disabled' : ''}>
          ${isEdit ? '<div class="form-hint">托管坐标创建后不可修改</div>' : `<div id="fld-proj-repo-preview" class="${preview.cls}">${escapeHtml(preview.text)}</div>`}
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-proj-branches">监听分支（逗号分隔）</label>
          <input id="fld-proj-branches" class="input mono" type="text" value="${escapeHtml(draft.branchesText)}" data-draft="project.branchesText">
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-proj-tags">监听 Tag（逗号分隔）</label>
          <input id="fld-proj-tags" class="input mono" type="text" value="${escapeHtml(draft.tagsText)}" data-draft="project.tagsText">
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-proj-fork">Fork PR 安全策略</label>
          <select id="fld-proj-fork" class="select" data-draft="project.fork_pr_policy">
            <option value="skip" ${draft.fork_pr_policy === 'skip' ? 'selected' : ''}>skip（推荐）</option>
            <option value="require_manual" ${draft.fork_pr_policy === 'require_manual' ? 'selected' : ''}>require_manual</option>
            <option value="allow_no_secrets" ${draft.fork_pr_policy === 'allow_no_secrets' ? 'selected' : ''}>allow_no_secrets</option>
          </select>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-proj-wf">Workflow 白名单（留空表示全部）</label>
          <input id="fld-proj-wf" class="input mono" type="text" value="${escapeHtml(draft.workflowsText)}" data-draft="project.workflowsText">
        </div>
        <div class="form-field is-full">
          <div class="action-group">
            <label class="checkbox-row"><input type="checkbox" ${draft.enabled ? 'checked' : ''} data-draft-check="project.enabled"> 立即启用轮询</label>
            <label class="checkbox-row"><input type="checkbox" ${draft.poll_prs ? 'checked' : ''} data-draft-check="project.poll_prs"> 轮询 PR</label>
            <label class="checkbox-row"><input type="checkbox" ${draft.cancel_in_progress ? 'checked' : ''} data-draft-check="project.cancel_in_progress"> 并发抢占取消</label>
          </div>
        </div>
        <div class="form-field is-full">
          <div class="env-editor-header">
            <span class="form-label">项目级 Vars 与 Secrets 映射（Secrets 仅允许 env:HOST_KEY 引用）</span>
            <div class="subtabs">
              <button type="button" class="subtab-btn ${draft.kvEditorMode === 'visual' ? 'is-active' : ''}" data-action="switch-kv-mode" data-mode="visual">可视化行</button>
              <button type="button" class="subtab-btn ${draft.kvEditorMode === 'text' ? 'is-active' : ''}" data-action="switch-kv-mode" data-mode="text">文本</button>
            </div>
          </div>
          ${
            draft.kvEditorMode === 'visual'
              ? `<datalist id="host-secret-keys-list">
                   ${state.hostSecrets
                     .map((s) => `<option value="env:${escapeHtml(s.key)}">${escapeHtml(s.source === 'missing' ? '缺失' : '已就绪')}</option>`)
                     .join('')}
                 </datalist>
                 <div class="env-card">
                   <div class="env-card-head">
                     <span class="form-label">Secrets 引用映射</span>
                     <button type="button" class="btn btn-xs" data-action="add-kv-row" data-kv-kind="secret">+ 添加 Secret 映射</button>
                   </div>
                   <div class="kv-editor-list">
                     ${
                       draft.secretRefsList.length === 0
                         ? '<div class="form-hint">暂无项目级 Secret 映射</div>'
                         : draft.secretRefsList
                             .map((row, idx) => {
                               const st = getSecretRefStatus(row.value);
                               return `<div class="kv-editor-row-secret">
                                 <input class="input input-sm mono" type="text" placeholder="如 DOCKER_USERNAME" value="${escapeHtml(row.key)}" data-kv-kind="secret" data-kv-idx="${idx}" data-kv-field="key">
                                 <input class="input input-sm mono" type="text" list="host-secret-keys-list" placeholder="env:LOCAL_DOCKER_USER" value="${escapeHtml(row.value)}" data-kv-kind="secret" data-kv-idx="${idx}" data-kv-field="value">
                                 <span id="sec-row-badge-${idx}" class="${st.cls} kv-status-pill">${escapeHtml(st.label)}</span>
                                 <button type="button" class="btn btn-xs btn-danger" data-action="remove-kv-row" data-kv-kind="secret" data-kv-idx="${idx}">移除</button>
                               </div>`;
                             })
                             .join('')
                     }
                   </div>
                 </div>
                 <div class="env-card">
                   <div class="env-card-head">
                     <span class="form-label">非敏感 Vars 变量</span>
                     <button type="button" class="btn btn-xs" data-action="add-kv-row" data-kv-kind="var">+ 添加 Var</button>
                   </div>
                   <div class="kv-editor-list">
                     ${
                       draft.varsList.length === 0
                         ? '<div class="form-hint">暂无项目级 Vars</div>'
                         : draft.varsList
                             .map(
                               (row, idx) => `<div class="kv-editor-row">
                                 <input class="input input-sm mono" type="text" placeholder="如 GO_CACHE_SCOPE" value="${escapeHtml(row.key)}" data-kv-kind="var" data-kv-idx="${idx}" data-kv-field="key">
                                 <input class="input input-sm mono" type="text" placeholder="如 master" value="${escapeHtml(row.value)}" data-kv-kind="var" data-kv-idx="${idx}" data-kv-field="value">
                                 <button type="button" class="btn btn-xs btn-danger" data-action="remove-kv-row" data-kv-kind="var" data-kv-idx="${idx}">移除</button>
                               </div>`
                             )
                             .join('')
                     }
                   </div>
                 </div>`
              : `<div class="form-grid">
                   <div class="form-field">
                     <label class="form-label">Secrets 引用（KEY=env:HOST_VAR）</label>
                     <textarea class="textarea mono" rows="3" data-draft="project.secretRefsText">${escapeHtml(draft.secretRefsText)}</textarea>
                   </div>
                   <div class="form-field">
                     <label class="form-label">Vars 变量（KEY=VALUE）</label>
                     <textarea class="textarea mono" rows="3" data-draft="project.varsText">${escapeHtml(draft.varsText)}</textarea>
                   </div>
                 </div>`
          }
        </div>
        <div class="form-field is-full">
          <div class="env-editor-header">
            <span class="form-label">受保护环境 Environments</span>
            <div class="action-group">
              <div class="subtabs">
                <button type="button" class="subtab-btn ${draft.envEditorMode === 'visual' ? 'is-active' : ''}" data-action="switch-env-mode" data-mode="visual">可视化表单</button>
                <button type="button" class="subtab-btn ${draft.envEditorMode === 'json' ? 'is-active' : ''}" data-action="switch-env-mode" data-mode="json">JSON 高级</button>
              </div>
              ${draft.envEditorMode === 'visual' ? '<button type="button" class="btn btn-xs" data-action="add-env-card">+ 添加环境</button>' : ''}
            </div>
          </div>
          ${envSection}
        </div>
        <div class="form-field is-full"><div class="form-error">${escapeHtml(draft.errors.join('；'))}</div></div>
      </div>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      `<button type="button" class="btn btn-primary" data-action="submit-project">${isEdit ? '保存并热生效' : '创建并热生效'}</button>`;
    return;
  }

  if (kind === 'trigger') {
    const draft = dState.trigger;
    const repos = state.projects.map((p) => p.repo);
    const cat = state.triggerCatalog && state.triggerCatalog.bare_exists ? state.triggerCatalog : null;
    const refSuggestions = cat
      ? draft.target_kind === 'tag'
        ? cat.tags || []
        : draft.target_kind === 'branch'
          ? cat.branches || []
          : []
      : [];
    const workflows = cat ? cat.workflows || [] : [];
    const wfObj = workflows.find((w) => w.file === draft.workflow);
    const jobOptions = wfObj ? wfObj.jobs || [] : [];
    const inputsDef = wfObj ? wfObj.inputs || [] : [];

    dom.modalTitle.textContent = '定点补跑 / 智能触发';
    dom.modalBody.innerHTML = `
      <div class="form-grid">
        <div class="form-field is-full">
          <label class="form-label" for="fld-trig-repo">目标仓库</label>
          <select id="fld-trig-repo" class="select mono" data-trigger-reload="repo" data-draft="trigger.repo">
            ${repos.map((rp) => `<option value="${escapeHtml(rp)}" ${draft.repo === rp ? 'selected' : ''}>${escapeHtml(rp)}</option>`).join('')}
          </select>
          ${
            state.triggerCatalogLoading
              ? '<div class="form-hint">正在从本地裸库扫描分支、Tag 与 Workflow…</div>'
              : state.triggerCatalogError
                ? `<div class="form-hint is-warn">裸库目录发现失败（已回退手填模式）：${escapeHtml(state.triggerCatalogError)}</div>`
                : state.triggerCatalog && !state.triggerCatalog.bare_exists
                  ? '<div class="form-hint">本地裸库尚未初始化（可直接手填分支/Workflow，触发时将自动拉取）</div>'
                  : ''
          }
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-kind">目标类型</label>
          <select id="fld-trig-kind" class="select" data-trigger-reload="target_kind" data-draft="trigger.target_kind">
            <option value="branch" ${draft.target_kind === 'branch' ? 'selected' : ''}>Branch</option>
            <option value="tag" ${draft.target_kind === 'tag' ? 'selected' : ''}>Tag</option>
            <option value="pr" ${draft.target_kind === 'pr' ? 'selected' : ''}>PR</option>
            <option value="sha" ${draft.target_kind === 'sha' ? 'selected' : ''}>SHA</option>
          </select>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-val">目标值</label>
          ${
            refSuggestions.length
              ? `<select id="fld-trig-val" class="select mono" data-draft="trigger.target_value">
                   ${refSuggestions.map((rv) => `<option value="${escapeHtml(rv)}" ${draft.target_value === rv ? 'selected' : ''}>${escapeHtml(rv)}</option>`).join('')}
                 </select>`
              : `<input id="fld-trig-val" class="input mono" type="text" placeholder="分支 / Tag / PR 号 / SHA" value="${escapeHtml(draft.target_value)}" data-draft="trigger.target_value">`
          }
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-wf">Workflow 文件（可选）</label>
          ${
            workflows.length
              ? `<select id="fld-trig-wf" class="select mono" data-trigger-reload="workflow" data-draft="trigger.workflow">
                   <option value="">自动匹配全部触发工作流</option>
                   ${workflows.map((w) => `<option value="${escapeHtml(w.file)}" ${draft.workflow === w.file ? 'selected' : ''}>${escapeHtml(w.name)} (${escapeHtml(w.file)})</option>`).join('')}
                 </select>`
              : `<input id="fld-trig-wf" class="input mono" type="text" placeholder="如 .github/workflows/ci.yml" value="${escapeHtml(draft.workflow)}" data-draft="trigger.workflow">`
          }
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-job">Job ID（可选，单跑自动解除 needs 阻塞）</label>
          ${
            jobOptions.length
              ? `<select id="fld-trig-job" class="select mono" data-draft="trigger.job">
                   <option value="">运行全部 Jobs</option>
                   ${jobOptions.map((jb) => `<option value="${escapeHtml(jb)}" ${draft.job === jb ? 'selected' : ''}>${escapeHtml(jb)}</option>`).join('')}
                 </select>`
              : `<input id="fld-trig-job" class="input mono" type="text" placeholder="留空表示全部 Jobs" value="${escapeHtml(draft.job)}" data-draft="trigger.job">`
          }
        </div>
        ${
          inputsDef.length
            ? `<div class="form-field is-full">
                 <div class="inputs-panel">
                   <span class="form-label">workflow_dispatch.inputs（自动填充 YAML 默认值）</span>
                   <div class="inputs-grid">
                     ${inputsDef
                       .map((inp) => {
                         const cur = draft.inputs[inp.name] ?? String(inp.default_value ?? '');
                         if (inp.input_type === 'choice' && inp.options && inp.options.length) {
                           return `<div class="form-field"><label class="form-label mono">${escapeHtml(inp.name)}</label><select class="select input-sm mono" data-trigger-input="${escapeHtml(inp.name)}">${inp.options.map((op) => `<option value="${escapeHtml(op)}" ${cur === op ? 'selected' : ''}>${escapeHtml(op)}</option>`).join('')}</select></div>`;
                         }
                         if (inp.input_type === 'boolean') {
                           return `<label class="checkbox-row"><input type="checkbox" ${cur === 'true' ? 'checked' : ''} data-trigger-input-bool="${escapeHtml(inp.name)}"><span class="mono">${escapeHtml(inp.name)}</span></label>`;
                         }
                         return `<div class="form-field"><label class="form-label mono">${escapeHtml(inp.name)}</label><input class="input input-sm mono" type="text" value="${escapeHtml(cur)}" data-trigger-input="${escapeHtml(inp.name)}" placeholder="${escapeHtml(inp.description || '')}"></div>`;
                       })
                       .join('')}
                   </div>
                 </div>
               </div>`
            : ''
        }
        <div class="form-field is-full">
          <label class="form-label" for="fld-trig-matrix">Matrix 过滤（可选，如 os=ubuntu-latest）</label>
          <input id="fld-trig-matrix" class="input mono" type="text" value="${escapeHtml(draft.matrixText)}" data-draft="trigger.matrixText">
        </div>
        <div class="form-field is-full">
          <label class="checkbox-row"><input type="checkbox" ${draft.report_status ? 'checked' : ''} data-draft-check="trigger.report_status"> 回写 GitHub Commit Status（演练时建议关闭）</label>
        </div>
        <div class="form-field is-full"><div class="form-error">${escapeHtml(draft.errors.join('；'))}</div></div>
      </div>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-primary" data-action="submit-trigger">派发执行</button>';
    return;
  }

  if (kind === 'approval') {
    const a = dState.approval;
    const isApprove = a.action === 'approve';
    dom.modalTitle.textContent = isApprove ? '确认批准放行' : '确认拒绝部署';
    dom.modalBody.innerHTML = `
      <p>${isApprove ? '即将批准放行' : '即将拒绝取消'} <code class="mono">${escapeHtml(a.repo)}</code> 的 <strong>${escapeHtml(a.environment_name)}</strong> 环境 Job <code class="mono">${escapeHtml(a.job_display_name)}</code>。</p>
      <div class="form-field">
        <label class="form-label" for="fld-appr-note">审批备注（可选，记入审计日志）</label>
        <input id="fld-appr-note" class="input" type="text" placeholder="例如：已核对预发布环境" value="${escapeHtml(a.note)}" data-draft="approval.note" ${a.submitting ? 'disabled' : ''}>
      </div>
      <div class="form-error">${escapeHtml(a.errors.join('；'))}</div>`;
    dom.modalFooter.innerHTML =
      `<button type="button" class="btn" data-action="close-modal" ${a.submitting ? 'disabled' : ''}>取消</button>` +
      `<button type="button" class="btn ${isApprove ? 'btn-primary' : 'btn-danger-solid'}" data-action="confirm-approval" ${a.submitting ? 'disabled' : ''}>${a.submitting ? '提交中…' : isApprove ? '确认批准放行' : '确认拒绝'}</button>`;
    return;
  }

  if (kind === 'prune-storage') {
    const p = dState.prune;
    const repos = Array.from(new Set((state.storage.caches || []).map((c) => c.repo)));
    const est = estimatePruneBytes(p);
    dom.modalTitle.textContent = '精细化清理存储与缓存';
    dom.modalBody.innerHTML = `
      <div class="form-grid">
        <div class="form-field is-full">
          <label class="form-label">清理范围</label>
          <select class="select" data-prune-reload="true" data-draft="prune.scope">
            <option value="expired" ${p.scope === 'expired' ? 'selected' : ''}>仅清理过期缓存（保留近期热缓存）</option>
            <option value="repo" ${p.scope === 'repo' ? 'selected' : ''}>仅清理指定仓库缓存</option>
            <option value="all" ${p.scope === 'all' ? 'selected' : ''}>清空全部缓存与产物</option>
            <option value="orphans" ${p.scope === 'orphans' ? 'selected' : ''}>仅回收孤儿裸库与孤儿 *.bin</option>
          </select>
        </div>
        ${
          p.scope === 'expired'
            ? `<div class="form-field is-full"><label class="form-label">保留最近命中天数（max_age_days）</label><input class="input mono" type="number" min="1" max="365" value="${escapeHtml(p.max_age_days)}" data-prune-reload="true" data-draft="prune.max_age_days"></div>`
            : ''
        }
        ${
          p.scope === 'repo'
            ? `<div class="form-field is-full"><label class="form-label">目标仓库</label><select class="select mono" data-prune-reload="true" data-draft="prune.repo"><option value="all">请选择仓库</option>${repos.map((rp) => `<option value="${escapeHtml(rp)}" ${p.repo === rp ? 'selected' : ''}>${escapeHtml(rp)}</option>`).join('')}</select></div>`
            : ''
        }
        <div class="form-field is-full">
          <label class="checkbox-row"><input type="checkbox" ${p.purge_orphans ? 'checked' : ''} data-prune-reload="true" data-draft-check="prune.purge_orphans"> 同时回收孤儿裸库目录与未引用 *.bin 缓存文件</label>
        </div>
        <div class="form-field is-full">
          <label class="checkbox-row"><input type="checkbox" ${p.prune_logs ? 'checked' : ''} data-prune-reload="true" data-draft-check="prune.prune_logs"> 同时清理过期终态运行日志与孤儿 work 目录</label>
        </div>
      </div>
      <div class="pat-notice is-ok">预估可释放空间：<strong class="mono">${escapeHtml(formatBytes(est))}</strong></div>
      <div class="form-error">${escapeHtml(p.errors.join('；'))}</div>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      `<button type="button" class="btn btn-danger-solid" data-action="confirm-prune-storage" ${p.submitting ? 'disabled' : ''}>${p.submitting ? '清理中…' : '确认执行清理'}</button>`;
    return;
  }

  if (kind === 'delete-project') {
    const repo = state.modal.payload.repo;
    dom.modalTitle.textContent = '确认下线托管项目';
    dom.modalBody.innerHTML = `<p>确认下线项目 <code class="mono">${escapeHtml(repo)}</code>？</p><label class="checkbox-row"><input type="checkbox" ${dState.confirmPurgeBareRepo ? 'checked' : ''} data-draft-check="confirmPurgeBareRepo"> 同时删除本地裸库目录与游标</label>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-danger-solid" data-action="confirm-delete-project">确认下线</button>';
    return;
  }

  if (kind === 'github-pat') {
    const draft = dState.githubPat;
    const pat = state.githubPat;
    const busy = draft.testing || draft.saving;
    const curPreview = pat?.configured ? pat.masked_preview || '已配置' : '尚未配置';
    dom.modalTitle.textContent = '配置 GitHub Personal Access Token';
    dom.modalBody.innerHTML = `
      <div class="pat-notice">当前状态：${patSourceBadge(pat?.source || 'none')} <span class="mono">${escapeHtml(curPreview)}</span></div>
      <div class="form-field">
        <label class="form-label" for="fld-github-pat">GitHub Personal Access Token</label>
        <input id="fld-github-pat" class="input mono" type="password" autocomplete="off" spellcheck="false" value="${escapeHtml(draft.token)}" data-draft="githubPat.token" placeholder="仅提交写入 0600 文件，绝不回显明文" ${busy ? 'disabled' : ''}>
        <div class="form-hint">建议最小权限：Contents: Read、Metadata: Read、Pull requests: Read、Commit statuses: Read and write。</div>
      </div>
      <label class="checkbox-row"><input type="checkbox" ${draft.verifyBeforeSave ? 'checked' : ''} data-draft-check="githubPat.verifyBeforeSave" ${busy ? 'disabled' : ''}> <span>保存前在线校验 GitHub API 权限（GET /rate_limit）</span></label>
      ${renderPatVerifyNotice(draft.testResult)}
      <div class="form-error">${escapeHtml(draft.errors.join('；'))}</div>`;
    dom.modalFooter.innerHTML =
      `<button type="button" class="btn" data-action="close-modal" ${draft.saving ? 'disabled' : ''}>取消</button>` +
      `<button type="button" class="btn" data-action="test-github-pat" ${busy ? 'disabled' : ''}>${draft.testing ? '校验中...' : '测试连通'}</button>` +
      `<button type="button" class="btn btn-primary" data-action="submit-github-pat" ${busy ? 'disabled' : ''}>${draft.saving ? '保存中...' : '保存并热生效'}</button>`;
    return;
  }

  if (kind === 'clear-pat') {
    const pat = state.githubPat;
    const fallbackNote = pat?.env_present
      ? `清除后将立即回退至宿主机环境变量 <code class="mono">${escapeHtml(pat.token_env)}</code>。`
      : '宿主机未设置回退环境变量，清除后将恢复为未配置状态。';
    dom.modalTitle.textContent = '确认清除 Web UI 托管 PAT';
    dom.modalBody.innerHTML = `<p>将删除本地 <code class="mono">github.pat.json</code> 凭据文件。</p><p class="cell-meta">${fallbackNote}</p>`;
    dom.modalFooter.innerHTML =
      `<button type="button" class="btn" data-action="close-modal" ${state.patClearing ? 'disabled' : ''}>取消</button>` +
      `<button type="button" class="btn btn-danger-solid" data-action="confirm-clear-github-pat" ${state.patClearing ? 'disabled' : ''}>${state.patClearing ? '清除中...' : '确认清除'}</button>`;
    return;
  }

  if (kind === 'host-secret') {
    const draft = dState.hostSecret;
    const titleMap = {
      fill: `补齐托管 Secret · ${draft.key}`,
      edit: `轮换 / 覆盖 Secret · ${draft.key}`,
      create: '新增托管 Secret',
    };
    dom.modalTitle.textContent = titleMap[draft.mode] || '托管 Secret 配置';
    dom.modalBody.innerHTML = `
      <div class="form-field">
        <label class="form-label" for="fld-sec-key">宿主机键名（被项目以 env:KEY 引用）</label>
        <input id="fld-sec-key" class="input mono" type="text" placeholder="如 LOCAL_DOCKER_USER" value="${escapeHtml(draft.key)}" data-draft="hostSecret.key" ${draft.isKeyLocked || draft.saving ? 'disabled' : ''}>
        <div class="form-hint">${draft.isKeyLocked ? '目标键名已锁定；新值保存后立即热生效。' : '命名规范：[A-Z_][A-Z0-9_]*'}</div>
      </div>
      <div class="form-field">
        <label class="form-label" for="fld-sec-val">密文值（绝不回显旧明文）</label>
        <input id="fld-sec-val" class="input mono" type="password" autocomplete="off" spellcheck="false" placeholder="输入新密文值（支持 Enter 提交）" value="${escapeHtml(draft.value)}" data-draft="hostSecret.value" ${draft.saving ? 'disabled' : ''}>
      </div>
      <div class="form-field">
        <label class="form-label" for="fld-sec-desc">用途说明（可选）</label>
        <input id="fld-sec-desc" class="input" type="text" placeholder="如 DockerHub 登录凭据" value="${escapeHtml(draft.description)}" data-draft="hostSecret.description" ${draft.saving ? 'disabled' : ''}>
      </div>
      <div class="modal-security-note">密文写入 <code>&lt;data_dir&gt;/secrets.store.json</code>（0600），接口仅返回脱敏预览并在执行前自动注册进 <code>SecretMasker</code>。</div>
      <div class="form-error">${escapeHtml(draft.errors.join('；'))}</div>`;
    dom.modalFooter.innerHTML =
      `<button type="button" class="btn" data-action="close-modal" ${draft.saving ? 'disabled' : ''}>取消</button>` +
      `<button type="button" class="btn btn-primary" data-action="submit-host-secret" ${draft.saving ? 'disabled' : ''}>${draft.saving ? '保存中…' : '保存并热生效'}</button>`;
    return;
  }

  if (kind === 'clear-host-secret') {
    const key = state.modal.payload.key;
    const item = state.hostSecrets.find((s) => s.key === key);
    const refs = (item && item.refs) || [];
    dom.modalTitle.textContent = '确认清除托管 Secret';
    dom.modalBody.innerHTML = `
      <p>确认从托管 Secrets 池中清除 <code class="mono">env:${escapeHtml(key)}</code>？</p>
      ${
        item && item.env_present
          ? '<div class="pat-notice is-ok">检测到宿主机环境变量仍存在该键名，清除 UI 覆盖后将自动回退至宿主机环境。</div>'
          : refs.length
            ? `<div class="warn-callout">注意：当前仍有 <strong>${refs.length} 处</strong>引用该键名（${refs.map((r) => `<code class="mono">${escapeHtml(r.repo)}${r.environment ? `/${escapeHtml(r.environment)}` : ''}</code>`).join('、')}），清除后相关项目将立即标记为缺失。</div>`
            : '<div class="form-hint">当前无项目引用该键名，可安全清除。</div>'
      }`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-danger-solid" data-action="confirm-clear-host-secret">确认清除</button>';
    return;
  }

  if (kind === 'global-env') {
    const draft = dState.globalEnv;
    const isEdit = draft.mode === 'edit';
    dom.modalTitle.textContent = isEdit ? `编辑全局环境变量 · ${draft.key}` : '新增全局环境变量';
    dom.modalBody.innerHTML = `
      <div class="form-grid">
        <div class="form-field is-full">
          <label class="form-label" for="fld-env-key">变量名</label>
          <input id="fld-env-key" class="input mono" type="text" placeholder="如 HTTPS_PROXY / GOPROXY / TZ" value="${escapeHtml(draft.key)}" data-draft="globalEnv.key" ${isEdit || draft.saving ? 'disabled' : ''}>
          <div id="fld-env-key-warn">${renderEnvKeyWarnHtml(draft.key)}</div>
        </div>
        <div class="form-field is-full">
          <label class="form-label" for="fld-env-val">变量值</label>
          <input id="fld-env-val" class="input mono" type="text" placeholder="非敏感环境变量值" value="${escapeHtml(draft.value)}" data-draft="globalEnv.value" ${draft.saving ? 'disabled' : ''}>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-env-scope">生效作用域</label>
          <select id="fld-env-scope" class="select" data-draft="globalEnv.scope" ${draft.saving ? 'disabled' : ''}>
            <option value="all" ${draft.scope === 'all' ? 'selected' : ''}>all（Host + Docker）</option>
            <option value="host" ${draft.scope === 'host' ? 'selected' : ''}>host（仅宿主机 Runner）</option>
            <option value="docker" ${draft.scope === 'docker' ? 'selected' : ''}>docker（仅容器 Job）</option>
          </select>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-env-desc">说明（可选）</label>
          <input id="fld-env-desc" class="input" type="text" placeholder="用途备注" value="${escapeHtml(draft.description)}" data-draft="globalEnv.description" ${draft.saving ? 'disabled' : ''}>
        </div>
        <div class="form-field is-full"><div class="form-error">${escapeHtml(draft.errors.join('；'))}</div></div>
      </div>`;
    dom.modalFooter.innerHTML =
      `<button type="button" class="btn" data-action="close-modal" ${draft.saving ? 'disabled' : ''}>取消</button>` +
      `<button type="button" class="btn btn-primary" data-action="submit-global-env" ${draft.saving ? 'disabled' : ''}>${draft.saving ? '保存中…' : isEdit ? '保存修改' : '创建并热生效'}</button>`;
    return;
  }

  if (kind === 'delete-global-env') {
    const key = state.modal.payload.key;
    dom.modalTitle.textContent = '确认删除全局环境变量';
    dom.modalBody.innerHTML = `<p>确认删除全局环境变量 <code class="mono">${escapeHtml(key)}</code>？删除后新触发的 Job 将不再注入此托管变量。</p>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-danger-solid" data-action="confirm-delete-global-env">确认删除</button>';
    return;
  }

  if (kind === 'webhook') {
    const d = dState.webhook;
    if (!d) return;
    dom.modalTitle.textContent = d.mode === 'edit' ? `编辑 Webhook：${d.id}` : '新增出站 Webhook';
    const errsHtml = d.errors.length
      ? `<div class="inline-alert is-danger"><span>${escapeHtml(d.errors.join('；'))}</span></div>`
      : '';
    dom.modalBody.innerHTML = `
      ${errsHtml}
      <div class="form-grid">
        <label class="form-field">
          <span class="form-label">Webhook ID</span>
          <input type="text" class="input mono" data-draft="webhook.id" value="${escapeHtml(d.id)}" placeholder="taskflow-issues" ${d.isIdLocked ? 'disabled' : ''}>
        </label>
        <label class="form-field">
          <span class="form-label">适配器</span>
          <select class="select" data-draft="webhook.adapter">
            <option value="taskflow_draft" ${d.adapter === 'taskflow_draft' ? 'selected' : ''}>taskflow_draft（TaskFlow 草案箱）</option>
            <option value="taskflow_todo" ${d.adapter === 'taskflow_todo' ? 'selected' : ''}>taskflow_todo（TaskFlow 审批 Todo）</option>
            <option value="generic" ${d.adapter === 'generic' ? 'selected' : ''}>generic（通用签名 JSON）</option>
          </select>
        </label>
        <label class="form-field is-full">
          <span class="form-label">目标 URL</span>
          <input type="url" class="input mono" data-draft="webhook.url" value="${escapeHtml(d.url)}" placeholder="http://127.0.0.1:8080/api/v1/ingest/drafts">
        </label>
        <label class="form-field">
          <span class="form-label">订阅事件（逗号分隔）</span>
          <input type="text" class="input mono" data-draft="webhook.eventsText" value="${escapeHtml(d.eventsText)}" placeholder="run.failed, job.waiting_approval">
        </label>
        <label class="form-field">
          <span class="form-label">仓库过滤（留空=全部）</span>
          <input type="text" class="input mono" data-draft="webhook.reposText" value="${escapeHtml(d.reposText)}" placeholder="muidea/act-flow, muidea/magicDataHub">
        </label>
        <label class="form-field">
          <span class="form-label">Bearer Token（留空保留旧值）</span>
          <input type="password" class="input mono" data-draft="webhook.token_value" value="${escapeHtml(d.token_value)}" placeholder="可选直填（0600 持久化，不回显）" autocomplete="new-password">
        </label>
        <label class="form-field">
          <span class="form-label">或引用环境变量 token_env</span>
          <input type="text" class="input mono" data-draft="webhook.token_env" value="${escapeHtml(d.token_env)}" placeholder="TASKFLOW_INGEST_TOKEN">
        </label>
        <label class="form-field">
          <span class="form-label">HMAC Secret（可选，generic 签名）</span>
          <input type="password" class="input mono" data-draft="webhook.hmac_secret_value" value="${escapeHtml(d.hmac_secret_value)}" placeholder="留空保留旧值" autocomplete="new-password">
        </label>
        <label class="form-field">
          <span class="form-label">默认 Workspace ID / Hint</span>
          <input type="text" class="input mono" data-draft="webhook.default_workspace_id" value="${escapeHtml(d.default_workspace_id)}" placeholder="WS-20261228-6CB04C">
        </label>
        <label class="form-field">
          <span class="form-label">超时（秒）</span>
          <input type="number" class="input mono" data-draft="webhook.timeout_secs" value="${escapeHtml(d.timeout_secs)}" min="1" max="120">
        </label>
        <label class="form-field">
          <span class="form-label">最大重试次数</span>
          <input type="number" class="input mono" data-draft="webhook.max_attempts" value="${escapeHtml(d.max_attempts)}" min="1" max="20">
        </label>
        <label class="checkbox-row is-full">
          <input type="checkbox" data-draft-check="webhook.enabled" ${d.enabled ? 'checked' : ''}>
          <span>启用此 Webhook 订阅</span>
        </label>
        <label class="checkbox-row is-full">
          <input type="checkbox" data-draft-check="webhook.dispatch_immediately" ${d.dispatch_immediately ? 'checked' : ''}>
          <span>taskflow_draft：直接派发 ACP（默认关闭防风暴）</span>
        </label>
      </div>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      `<button type="button" class="btn btn-primary" data-action="submit-webhook" ${d.saving ? 'disabled' : ''}>${d.saving ? '保存中…' : '保存 Webhook'}</button>`;
    return;
  }

  if (kind === 'delete-webhook') {
    const id = state.modal.payload.id;
    dom.modalTitle.textContent = '确认移除 Webhook UI 覆盖';
    dom.modalBody.innerHTML = `<p>确认删除 <code class="mono">${escapeHtml(id)}</code> 的 Web UI 托管配置？若 <code>takeover.toml</code> 中存在同名定义，将回退为 TOML 配置。</p>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-danger-solid" data-action="confirm-delete-webhook">确认移除</button>';
    return;
  }

  if (kind === 'runner-routes') {
    const d = dState.runnerRoute;
    if (!d) return;
    dom.modalTitle.textContent = '编辑 Runner 标签路由（热生效覆盖）';
    const errsHtml = d.errors.length
      ? `<div class="inline-alert is-danger"><span>${escapeHtml(d.errors.join('；'))}</span></div>`
      : '';
    const rowsHtml = d.rows
      .map((r, idx) => {
        const targetHtml =
          r.backend === 'host'
            ? `<select class="select" data-rr-idx="${idx}" data-rr-field="profile">
                ${d.profileNames.map((pn) => `<option value="${escapeHtml(pn)}" ${r.profile === pn ? 'selected' : ''}>${escapeHtml(pn)}</option>`).join('')}
               </select>`
            : r.backend === 'docker'
              ? `<input type="text" class="input mono" data-rr-idx="${idx}" data-rr-field="image" value="${escapeHtml(r.image)}" placeholder="catthehacker/ubuntu:act-24.04">`
              : `<label class="checkbox-row"><input type="checkbox" data-rr-idx="${idx}" data-rr-field="skipped_as_success" ${r.skipped_as_success ? 'checked' : ''}><span>视为成功</span></label>`;
        return `
          <div class="rr-editor-row">
            <input type="text" class="input mono" data-rr-idx="${idx}" data-rr-field="label" value="${escapeHtml(r.label)}" placeholder="ubuntu-latest">
            <select class="select" data-rr-idx="${idx}" data-rr-field="backend">
              <option value="host" ${r.backend === 'host' ? 'selected' : ''}>host</option>
              <option value="docker" ${r.backend === 'docker' ? 'selected' : ''}>docker</option>
              <option value="skip" ${r.backend === 'skip' ? 'selected' : ''}>skip</option>
            </select>
            ${targetHtml}
            <button type="button" class="btn btn-xs btn-danger" data-action="remove-runner-route-row" data-idx="${idx}">删除</button>
          </div>`;
      })
      .join('');
    dom.modalBody.innerHTML = `
      ${errsHtml}
      <div class="credentials-notice-bar">保存后写入 <code>&lt;data_dir&gt;/runner.override.json</code>，完整替换当前生效标签映射（可随时点击“恢复 TOML 默认”回滚）。</div>
      <div class="kv-editor-list">${rowsHtml}</div>
      <div><button type="button" class="btn btn-sm" data-action="add-runner-route-row">+ 添加标签路由</button></div>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      `<button type="button" class="btn btn-primary" data-action="submit-runner-routes" ${d.saving ? 'disabled' : ''}>${d.saving ? '保存中…' : '保存并热生效'}</button>`;
    return;
  }

  if (kind === 'export-toml') {
    dom.modalTitle.textContent = '导出 takeover.toml 快照';
    dom.modalBody.innerHTML = `<pre class="code-block" id="toml-export-pre">${escapeHtml(state.modal.tomlText)}</pre>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">关闭</button>' +
      '<button type="button" class="btn btn-primary" data-action="copy-toml">复制 TOML</button>';
  }
}

/* ========================= DATA SYNC, ROUTING & AUTO-REFRESH ========================= */
function updateRegionIfNotFocused(regionId, focusedId, html) {
  if (document.activeElement?.id === focusedId) return;
  const reg = document.getElementById(regionId);
  if (reg) reg.innerHTML = html;
}

function renderAfterRefresh(partialOnly) {
  renderChrome();
  if (!partialOnly) {
    renderMainView();
    return;
  }
  if (state.tab === 'overview') {
    if (!state.modal.open) renderMainView();
  } else if (state.tab === 'projects') {
    updateRegionIfNotFocused('projects-table-region', 'inp-project-search', renderProjectsTableInner());
  } else if (state.tab === 'runs') {
    updateRegionIfNotFocused('runs-table-region', 'inp-run-search', renderRunsTableInner());
  } else if (state.tab === 'secrets') {
    if (state.secretsSubtab === 'secrets') {
      updateRegionIfNotFocused('secrets-table-region', 'inp-secret-search', renderHostSecretsTableInner());
    } else if (state.secretsSubtab === 'env') {
      updateRegionIfNotFocused('envs-table-region', 'inp-env-search', renderGlobalEnvsTableInner());
    }
  } else if (state.tab === 'storage') {
    const reg = document.getElementById('storage-table-region');
    if (reg) reg.innerHTML = renderStorageTableInner();
  }
}

async function refreshAll(opts = {}) {
  const partialOnly = Boolean(opts.partialOnly);
  if (state.refreshing) return;
  state.refreshing = true;
  try {
    const ping = await api.ping();
    state.mode = ping.mode || 'readonly';
    state.readonlyEnforced = Boolean(ping.readonly_enforced);
    if (ping.version) state.version = ping.version;

    const [runs, approvals] = await Promise.all([
      api.listRuns({ limit: 100 }),
      api.listApprovals().catch(() => []),
    ]);
    state.runs = runs || [];
    state.approvals = approvals || [];

    if (isWritable()) {
      const [ov, projs, storage, runnerCfg, githubPat, hostSecretsRes, runtimeEnvRes, webhooksRes, deliveriesRes] = await Promise.all([
        api.overview().catch(() => null),
        api.listProjects().catch(() => []),
        api.getStorage().catch(() => ({ cache_max_bytes: 0, bare_repo_bytes: 0, caches: [], artifacts: [], orphan_repos: [] })),
        api.getRunnerConfig().catch(() => null),
        api.getGithubPat().catch(() => null),
        api.listHostSecrets().then((data) => ({ ok: true, data })).catch((err) => ({ ok: false, error: err.message })),
        api.listRuntimeEnv().then((data) => ({ ok: true, data })).catch((err) => ({ ok: false, error: err.message })),
        api.listWebhooks().then((data) => ({ ok: true, data })).catch((err) => ({ ok: false, error: err.message })),
        api.listWebhookDeliveries({ limit: 30 }).catch(() => []),
      ]);
      state.overview = ov;
      state.projects = projs || [];
      state.storage = storage || { cache_max_bytes: 0, bare_repo_bytes: 0, caches: [], artifacts: [], orphan_repos: [] };
      state.runnerConfig = runnerCfg;
      state.githubPat = githubPat;
      if (hostSecretsRes.ok) {
        state.hostSecrets = hostSecretsRes.data || [];
        state.hostSecretsError = null;
      } else {
        state.hostSecretsError = hostSecretsRes.error;
      }
      if (runtimeEnvRes.ok) {
        state.runtimeEnvVars = runtimeEnvRes.data || [];
        state.runtimeEnvError = null;
      } else {
        state.runtimeEnvError = runtimeEnvRes.error;
      }
      if (webhooksRes.ok) {
        state.webhooks = webhooksRes.data || [];
        state.webhooksError = null;
      } else {
        state.webhooksError = webhooksRes.error;
      }
      state.webhookDeliveries = deliveriesRes || [];
    } else {
      state.overview = null;
      state.projects = [];
      state.hostSecrets = [];
      state.hostSecretsError = null;
      state.runtimeEnvVars = [];
      state.runtimeEnvError = null;
      state.githubPat = null;
      state.webhooks = [];
      state.webhooksError = null;
      state.webhookDeliveries = [];
      state.patLastTest = null;
    }
    state.lastSyncAtMs = Date.now();
  } catch (_err) {
    state.mode = 'offline';
  } finally {
    state.refreshing = false;
  }
  renderAfterRefresh(partialOnly);
  scheduleAutoRefresh();
}

function scheduleAutoRefresh() {
  if (state.refreshTimerId) {
    window.clearTimeout(state.refreshTimerId);
    state.refreshTimerId = null;
  }
  if (!state.autoRefresh || state.mode === 'offline') return;
  const delayMs = hasActiveRuns() ? 3000 : 15000;
  state.refreshTimerId = window.setTimeout(() => {
    if (!state.autoRefresh || document.hidden || state.mode === 'offline') {
      scheduleAutoRefresh();
      return;
    }
    refreshAll({ partialOnly: true });
  }, delayMs);
}

function updateHash() {
  if (state.drawer.open && state.drawer.runId) {
    window.history.replaceState(null, '', `#runs/${encodeURIComponent(state.drawer.runId)}`);
  } else {
    window.history.replaceState(null, '', `#${state.tab}`);
  }
}

async function initRouteAndLoad() {
  const pathMatch = /^\/runs\/([^/?#]+)/.exec(window.location.pathname || '');
  const hash = (window.location.hash || '').replace(/^#/, '');
  let deepLinkRunId = null;

  if (pathMatch) {
    deepLinkRunId = decodeURIComponent(pathMatch[1]);
    state.tab = 'runs';
  } else if (hash.startsWith('runs/')) {
    deepLinkRunId = decodeURIComponent(hash.slice(5));
    state.tab = 'runs';
  } else if (VALID_TABS.includes(hash)) {
    state.tab = hash;
  }

  await refreshAll({ partialOnly: false });
  if (deepLinkRunId) {
    await openDrawer(deepLinkRunId);
  }
}

/* ========================= FORM SUBMISSION & EVENTS ========================= */
function updateDraftField(path, value) {
  const dState = state.draftStore.getState();
  const parts = path.split('.');
  if (parts.length === 1) {
    dState[parts[0]] = value;
  } else if (dState[parts[0]]) {
    dState[parts[0]][parts[1]] = value;
    dState[parts[0]].dirty = true;
  }
}

async function submitActiveModal() {
  const kind = state.modal.kind;
  const dState = state.draftStore.getState();

  if (kind === 'auth' && !isWritable()) {
    if (!String(dState.authToken || '').trim()) {
      dState.authError = '请输入 admin_token';
      renderModalContent();
      return;
    }
    try {
      await api.login(dState.authToken);
      closeModal();
      toast('管理会话已解锁');
      await refreshAll();
    } catch (err) {
      dState.authError = err.message;
      renderModalContent();
    }
  } else if (kind === 'approval') {
    const a = dState.approval;
    if (!a || a.submitting) return;
    a.submitting = true;
    a.errors = [];
    renderModalContent();
    try {
      if (a.action === 'approve') await api.approveJob(a.job_run_id, a.note);
      else await api.rejectJob(a.job_run_id, a.note);
      const label = a.action === 'approve' ? '已批准放行' : '已拒绝部署';
      closeModal();
      toast(label);
      await refreshAll();
    } catch (err) {
      if (state.modal.open && state.modal.kind === 'approval' && state.draftStore.getState().approval === a) {
        a.submitting = false;
        a.errors = [err.message];
        renderModalContent();
      }
    }
  } else if (kind === 'trigger') {
    const draft = dState.trigger;
    const res = validateTriggerDraft(draft);
    if (!res.valid) {
      draft.errors = res.errors;
      renderModalContent();
      return;
    }
    try {
      const ack = await api.triggerRun(res.payload);
      closeModal();
      state.tab = 'runs';
      toast(`已派发运行 ${ack.run_id} (#${ack.run_attempt})`);
      await refreshAll();
      updateHash();
    } catch (err) {
      draft.errors = [err.message];
      renderModalContent();
    }
  } else if (kind === 'github-pat') {
    const draft = dState.githubPat;
    if (!draft || draft.testing || draft.saving) return;
    const res = validateGithubPatDraft(draft);
    if (!res.valid) {
      draft.errors = res.errors;
      renderModalContent();
      return;
    }
    draft.saving = true;
    draft.errors = [];
    renderModalContent();
    try {
      const out = await api.saveGithubPat(res.payload);
      state.githubPat = out.status;
      state.patLastTest = out.verify || null;
      closeModal();
      toast('GitHub PAT 已保存并热生效');
      await refreshAll();
    } catch (err) {
      if (state.modal.open && state.modal.kind === 'github-pat' && state.draftStore.getState().githubPat === draft) {
        draft.errors = [err.message];
        draft.saving = false;
        renderModalContent();
      }
    }
  } else if (kind === 'host-secret') {
    const draft = dState.hostSecret;
    if (!draft || draft.saving) return;
    const res = validateHostSecretDraft(draft);
    if (!res.valid) {
      draft.errors = res.errors;
      renderModalContent();
      return;
    }
    draft.saving = true;
    draft.errors = [];
    renderModalContent();
    try {
      await api.saveHostSecret(res.payload.key, {
        value: res.payload.value,
        description: res.payload.description,
      });
      const key = res.payload.key;
      const targetRef = `env:${key}`;
      const isBound = state.projects.some(
        (p) =>
          Object.values(p.secret_refs || {}).some((v) => String(v || '').trim() === targetRef) ||
          Object.values(p.environments || {}).some((envCfg) =>
            Object.values(envCfg?.secrets || {}).some((v) => String(v || '').trim() === targetRef)
          )
      );
      closeModal();
      if (isBound) {
        toast(`托管 Secret env:${key} 已保存并热生效（已注册 SecretMasker）`);
      } else {
        toast(`托管 Secret env:${key} 已保存；请前往「项目管理 → 编辑」绑定 env:${key} 后生效`);
      }
      await refreshAll();
    } catch (err) {
      if (state.modal.open && state.modal.kind === 'host-secret' && state.draftStore.getState().hostSecret === draft) {
        draft.saving = false;
        draft.errors = [err.message];
        renderModalContent();
      }
    }
  } else if (kind === 'global-env') {
    const draft = dState.globalEnv;
    if (!draft || draft.saving) return;
    const res = validateGlobalEnvDraft(draft);
    if (!res.valid) {
      draft.errors = res.errors;
      renderModalContent();
      return;
    }
    draft.saving = true;
    draft.errors = [];
    renderModalContent();
    try {
      const out = await api.saveRuntimeEnv(res.payload.key, {
        value: res.payload.value,
        scope: res.payload.scope,
        description: res.payload.description,
      });
      const key = res.payload.key;
      const warn = out?.warning || res.warnings[0] || null;
      closeModal();
      toast(warn ? `环境变量 ${key} 已保存（注意：${warn}）` : `环境变量 ${key} 已保存并热生效`);
      await refreshAll();
    } catch (err) {
      if (state.modal.open && state.modal.kind === 'global-env' && state.draftStore.getState().globalEnv === draft) {
        draft.saving = false;
        draft.errors = [err.message];
        renderModalContent();
      }
    }
  } else if (kind === 'webhook') {
    const draft = dState.webhook;
    if (!draft || draft.saving) return;
    const res = validateWebhookDraft(draft);
    if (!res.valid) {
      draft.errors = res.errors;
      renderModalContent();
      return;
    }
    draft.saving = true;
    draft.errors = [];
    renderModalContent();
    try {
      await api.saveWebhook(res.id, res.payload);
      closeModal();
      toast(`Webhook ${res.id} 已保存`);
      await refreshAll();
    } catch (err) {
      if (state.modal.open && state.modal.kind === 'webhook' && state.draftStore.getState().webhook === draft) {
        draft.saving = false;
        draft.errors = [err.message];
        renderModalContent();
      }
    }
  } else if (kind === 'runner-routes') {
    const draft = dState.runnerRoute;
    if (!draft || draft.saving) return;
    const res = validateRunnerRoutesDraft(draft, state.runnerConfig?.host_profiles || {});
    if (!res.valid) {
      draft.errors = res.errors;
      renderModalContent();
      return;
    }
    draft.saving = true;
    draft.errors = [];
    renderModalContent();
    try {
      await api.saveRunnerConfig(res.labels);
      closeModal();
      toast('Runner 标签路由覆盖已保存并热生效');
      await refreshAll();
    } catch (err) {
      if (state.modal.open && state.modal.kind === 'runner-routes' && state.draftStore.getState().runnerRoute === draft) {
        draft.saving = false;
        draft.errors = [err.message];
        renderModalContent();
      }
    }
  }
}

document.addEventListener('input', (ev) => {
  const el = ev.target;
  if (el.dataset.filter === 'projectQuery') {
    state.filters.projectQuery = el.value;
    const reg = document.getElementById('projects-table-region');
    if (reg) reg.innerHTML = renderProjectsTableInner();
    return;
  }
  if (el.dataset.filter === 'runQuery') {
    state.filters.runQuery = el.value;
    state.runsVisibleLimit = 15;
    const reg = document.getElementById('runs-table-region');
    if (reg) reg.innerHTML = renderRunsTableInner();
    return;
  }
  if (el.dataset.filter === 'secretQuery') {
    state.filters.secretQuery = el.value;
    const reg = document.getElementById('secrets-table-region');
    if (reg) reg.innerHTML = renderHostSecretsTableInner();
    return;
  }
  if (el.dataset.filter === 'envQuery') {
    state.filters.envQuery = el.value;
    const reg = document.getElementById('envs-table-region');
    if (reg) reg.innerHTML = renderGlobalEnvsTableInner();
    return;
  }
  if (el.dataset.logSearch) {
    state.drawer.logSearch = el.value;
    rerenderDrawerLogStream();
    return;
  }
  if (el.dataset.rrIdx != null && el.dataset.rrField) {
    const rr = state.draftStore.getState().runnerRoute;
    const row = rr?.rows?.[Number(el.dataset.rrIdx)];
    if (row) {
      row[el.dataset.rrField] = el.value;
    }
    return;
  }
  if (el.dataset.kvKind && el.dataset.kvIdx != null && el.dataset.kvField) {
    const pDraft = state.draftStore.getState().project;
    const idx = Number(el.dataset.kvIdx);
    const list = el.dataset.kvKind === 'secret' ? pDraft?.secretRefsList : pDraft?.varsList;
    if (list && list[idx]) {
      list[idx][el.dataset.kvField] = el.value;
      if (el.dataset.kvKind === 'secret' && el.dataset.kvField === 'value') {
        const badgeEl = document.getElementById(`sec-row-badge-${idx}`);
        if (badgeEl) {
          const st = getSecretRefStatus(el.value);
          badgeEl.textContent = st.label;
          badgeEl.className = `${st.cls} kv-status-pill`;
        }
      }
    }
    return;
  }
  if (el.dataset.envIdx != null && el.dataset.envField) {
    const list = state.draftStore.getState().project?.environmentsList;
    if (list && list[Number(el.dataset.envIdx)]) {
      list[Number(el.dataset.envIdx)][el.dataset.envField] = el.value;
    }
    return;
  }
  if (el.dataset.triggerInput) {
    const trig = state.draftStore.getState().trigger;
    if (trig) trig.inputs[el.dataset.triggerInput] = el.value;
    return;
  }
  if (el.dataset.draft) {
    updateDraftField(el.dataset.draft, el.value);
    if (el.dataset.draft === 'project.repo') {
      const pv = document.getElementById('fld-proj-repo-preview');
      if (pv) {
        const info = describeRepoPreview(el.value);
        pv.textContent = info.text;
        pv.className = info.cls;
      }
    } else if (el.dataset.draft === 'globalEnv.key') {
      const warnEl = document.getElementById('fld-env-key-warn');
      if (warnEl) warnEl.innerHTML = renderEnvKeyWarnHtml(el.value);
    } else if (el.dataset.pruneReload) {
      renderModalContent();
    }
  }
});

document.addEventListener('change', (ev) => {
  const el = ev.target;
  if (el.dataset.filter === 'projectEnabled') {
    state.filters.projectEnabled = el.value;
    const reg = document.getElementById('projects-table-region');
    if (reg) reg.innerHTML = renderProjectsTableInner();
    return;
  }
  if (el.dataset.filter && ['runRepo', 'runStatus', 'runSource'].includes(el.dataset.filter)) {
    state.filters[el.dataset.filter] = el.value;
    state.runsVisibleLimit = 15;
    const reg = document.getElementById('runs-table-region');
    if (reg) reg.innerHTML = renderRunsTableInner();
    return;
  }
  if (el.dataset.filter === 'secretStatus') {
    state.filters.secretStatus = el.value;
    const reg = document.getElementById('secrets-table-region');
    if (reg) reg.innerHTML = renderHostSecretsTableInner();
    return;
  }
  if (el.dataset.filter === 'envScope') {
    state.filters.envScope = el.value;
    const reg = document.getElementById('envs-table-region');
    if (reg) reg.innerHTML = renderGlobalEnvsTableInner();
    return;
  }
  if (el.dataset.filter && ['cacheRepo', 'cacheSort'].includes(el.dataset.filter)) {
    state.filters[el.dataset.filter] = el.value;
    const reg = document.getElementById('storage-table-region');
    if (reg) reg.innerHTML = renderStorageTableInner();
    return;
  }
  if (el.dataset.rrIdx != null && el.dataset.rrField) {
    const rr = state.draftStore.getState().runnerRoute;
    const row = rr?.rows?.[Number(el.dataset.rrIdx)];
    if (row) {
      row[el.dataset.rrField] = el.value;
    }
    return;
  }
  if (el.dataset.kvKind && el.dataset.kvIdx != null && el.dataset.kvField) {
    const pDraft = state.draftStore.getState().project;
    const idx = Number(el.dataset.kvIdx);
    const list = el.dataset.kvKind === 'secret' ? pDraft?.secretRefsList : pDraft?.varsList;
    if (list && list[idx]) {
      list[idx][el.dataset.kvField] = el.value;
      if (el.dataset.kvKind === 'secret' && el.dataset.kvField === 'value') {
        const badgeEl = document.getElementById(`sec-row-badge-${idx}`);
        if (badgeEl) {
          const st = getSecretRefStatus(el.value);
          badgeEl.textContent = st.label;
          badgeEl.className = `${st.cls} kv-status-pill`;
        }
      }
    }
    return;
  }
  if (el.dataset.rrIdx != null && el.dataset.rrField) {
    const rr = state.draftStore.getState().runnerRoute;
    const row = rr?.rows?.[Number(el.dataset.rrIdx)];
    if (row) {
      if (el.dataset.rrField === 'skipped_as_success') {
        row.skipped_as_success = el.checked;
      } else {
        row[el.dataset.rrField] = el.value;
        if (el.dataset.rrField === 'backend') {
          renderModalContent();
        }
      }
    }
    return;
  }
  if (el.dataset.envIdx != null && el.dataset.envCheck) {
    const list = state.draftStore.getState().project?.environmentsList;
    if (list && list[Number(el.dataset.envIdx)]) {
      list[Number(el.dataset.envIdx)][el.dataset.envCheck] = el.checked;
    }
    return;
  }
  if (el.dataset.triggerInputBool) {
    const trig = state.draftStore.getState().trigger;
    if (trig) trig.inputs[el.dataset.triggerInputBool] = el.checked ? 'true' : 'false';
    return;
  }
  if (el.dataset.triggerInput) {
    const trig = state.draftStore.getState().trigger;
    if (trig) trig.inputs[el.dataset.triggerInput] = el.value;
    return;
  }
  if (el.dataset.draft) {
    updateDraftField(el.dataset.draft, el.value);
    if (el.dataset.triggerReload) {
      const trig = state.draftStore.getState().trigger;
      if (trig) {
        if (el.dataset.triggerReload === 'repo') {
          trig.workflow = '';
          trig.job = '';
          trig.inputs = {};
          loadTriggerCatalog(trig.repo, false);
        } else if (el.dataset.triggerReload === 'target_kind') {
          const cat = state.triggerCatalog && state.triggerCatalog.bare_exists ? state.triggerCatalog : null;
          if (el.dataset.triggerReload === 'target_kind') {
            trig.target_value =
              trig.target_kind === 'tag'
                ? (cat && cat.tags[0]) || ''
                : trig.target_kind === 'branch'
                  ? (cat && (cat.default_branch || cat.branches[0])) || 'main'
                  : '';
          }
          renderModalContent();
        } else if (el.dataset.triggerReload === 'workflow') {
          trig.job = '';
          trig.inputs = {};
          const wfObj = state.triggerCatalog?.workflows?.find((w) => w.file === trig.workflow);
          if (wfObj) {
            wfObj.inputs.forEach((inp) => {
              trig.inputs[inp.name] = String(inp.default_value ?? '');
            });
          }
          renderModalContent();
        }
      }
    } else if (el.dataset.pruneReload) {
      renderModalContent();
    }
    return;
  }
  if (el.dataset.draftCheck) {
    updateDraftField(el.dataset.draftCheck, el.checked);
    if (el.dataset.pruneReload) renderModalContent();
    return;
  }
  if (el.dataset.action === 'toggle-follow-logs') {
    state.drawer.followLogs = el.checked;
    if (el.checked) rerenderDrawerLogStream();
  }
});

document.addEventListener('click', async (ev) => {
  const el = ev.target.closest('[data-action]');
  if (!el) {
    if (state.openRowMenuRepo) {
      state.openRowMenuRepo = null;
      const reg = document.getElementById('projects-table-region');
      if (reg) reg.innerHTML = renderProjectsTableInner();
    }
    return;
  }

  const action = el.dataset.action;
  switch (action) {
    case 'switch-tab':
      state.openRowMenuRepo = null;
      state.tab = el.dataset.tab;
      dom.mainScroll.scrollTop = 0;
      renderMainView();
      updateHash();
      break;
    case 'goto-secrets-tab':
      state.openRowMenuRepo = null;
      state.tab = 'secrets';
      if (el.dataset.subtab) state.secretsSubtab = el.dataset.subtab;
      dom.mainScroll.scrollTop = 0;
      renderMainView();
      updateHash();
      break;
    case 'goto-projects-bind-secret':
      state.openRowMenuRepo = null;
      state.tab = 'projects';
      dom.mainScroll.scrollTop = 0;
      renderMainView();
      updateHash();
      toast(`请选择目标项目点击「编辑」，在 Secrets 映射中添加 env:${el.dataset.key || ''}`);
      break;
    case 'switch-secrets-subtab':
      state.secretsSubtab = el.dataset.subtab;
      renderMainView();
      break;
    case 'switch-storage-subtab':
      state.storageSubtab = el.dataset.subtab;
      renderMainView();
      break;
    case 'toggle-auto-refresh':
      state.autoRefresh = !state.autoRefresh;
      renderChrome();
      scheduleAutoRefresh();
      toast(state.autoRefresh ? '已开启自动轮询' : '已暂停自动轮询');
      break;
    case 'toggle-components-panel':
      state.componentsExpanded = !state.componentsExpanded;
      renderMainView();
      break;
    case 'filter-runs-by-repo':
      state.filters.runRepo = el.dataset.repo;
      state.tab = 'runs';
      state.runsVisibleLimit = 15;
      renderMainView();
      updateHash();
      break;
    case 'clear-project-filters':
      state.filters.projectQuery = '';
      state.filters.projectEnabled = 'all';
      renderMainView();
      break;
    case 'clear-run-filters':
      state.filters.runQuery = '';
      state.filters.runRepo = 'all';
      state.filters.runStatus = 'all';
      state.filters.runSource = 'all';
      state.runsVisibleLimit = 15;
      renderMainView();
      break;
    case 'clear-secret-filters':
      state.filters.secretQuery = '';
      state.filters.secretStatus = 'all';
      renderMainView();
      break;
    case 'clear-env-filters':
      state.filters.envQuery = '';
      state.filters.envScope = 'all';
      renderMainView();
      break;
    case 'load-more-runs': {
      state.runsVisibleLimit += 15;
      const reg = document.getElementById('runs-table-region');
      if (reg) reg.innerHTML = renderRunsTableInner();
      break;
    }
    case 'toggle-row-menu': {
      const rp = el.dataset.repo;
      state.openRowMenuRepo = state.openRowMenuRepo === rp ? null : rp;
      const reg = document.getElementById('projects-table-region');
      if (reg) reg.innerHTML = renderProjectsTableInner();
      break;
    }
    case 'refresh-data':
      await refreshAll();
      toast('数据已刷新');
      break;
    case 'open-auth-modal':
      openModal('auth', null, el);
      break;
    case 'submit-login':
      await submitActiveModal();
      break;
    case 'logout-admin':
      await api.logout().catch(() => {});
      closeModal();
      toast('已锁定为只读态');
      await refreshAll();
      break;
    case 'open-run-drawer':
      if (ev.target.closest('[data-stop-row-click="true"]')) return;
      await openDrawer(el.dataset.runId, el);
      updateHash();
      break;
    case 'select-drawer-job': {
      state.drawer.selectedJobId = el.dataset.jobId;
      state.drawer.logLines = [];
      state.drawer.matchedLogCount = 0;
      const selected = getSelectedDrawerJobDetail();
      renderDrawerContent();
      if (selected) {
        connectJobSse(
          state.drawer.runId,
          selected.job.job_run_id,
          isJobStatusTerminal(selected.job.status)
        );
      }
      break;
    }
    case 'close-drawer':
      closeDrawer();
      updateHash();
      break;
    case 'set-log-level':
      state.drawer.logLevel = el.dataset.level;
      dom.detailDrawer.querySelectorAll('.log-filter-btn').forEach((btn) => {
        btn.classList.toggle('is-active', btn.dataset.level === state.drawer.logLevel);
      });
      rerenderDrawerLogStream();
      break;
    case 'copy-share-link': {
      if (!state.drawer.runId) break;
      const shareUrl = `${window.location.origin}/runs/${encodeURIComponent(state.drawer.runId)}`;
      const ok = await copyTextToClipboard(shareUrl);
      if (ok) toast('已复制只读分享链接');
      else toast(`复制失败，请手动复制：${shareUrl}`, true);
      break;
    }
    case 'copy-drawer-logs': {
      const res = filterDrawerLogLines(
        state.drawer.logLines,
        state.drawer.logLevel,
        state.drawer.logSearch
      );
      if (res.matches.length === 0) {
        toast('当前筛选结果为空，无日志可复制', true);
        break;
      }
      const text = res.matches.map((m) => m.cleanLine).join('\n');
      const ok = await copyTextToClipboard(text);
      if (ok) {
        toast(
          res.filtered
            ? `已复制 ${res.matches.length} 行筛选后脱敏日志`
            : `已复制 ${res.matches.length} 行脱敏日志`
        );
      } else {
        toast('复制失败，请手动复制日志', true);
      }
      break;
    }
    case 'download-drawer-logs': {
      const selected = getSelectedDrawerJobDetail();
      const repoSlug = (state.drawer.detail?.run?.repo || 'actflow').replace('/', '_');
      const jobName = selected?.job?.display_name || 'job';
      const blob = new Blob([state.drawer.logLines.join('\n')], { type: 'text/plain;charset=utf-8' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = `${repoSlug}-${jobName}.log`;
      a.click();
      URL.revokeObjectURL(url);
      toast('已导出脱敏日志文件');
      break;
    }
    case 'open-project-modal':
      if (isWritable()) openModal('project', { repo: el.dataset.repo || null }, el);
      break;
    case 'switch-kv-mode': {
      const pDraft = state.draftStore.getState().project;
      if (!pDraft) return;
      const target = el.dataset.mode;
      if (target === pDraft.kvEditorMode) return;
      if (target === 'text') {
        pDraft.secretRefsText = (pDraft.secretRefsList || [])
          .filter((r) => String(r.key || '').trim() || String(r.value || '').trim())
          .map((r) => `${String(r.key || '').trim()}=${String(r.value || '').trim()}`)
          .join('\n');
        pDraft.varsText = (pDraft.varsList || [])
          .filter((r) => String(r.key || '').trim() || String(r.value || '').trim())
          .map((r) => `${String(r.key || '').trim()}=${String(r.value || '').trim()}`)
          .join('\n');
        pDraft.kvEditorMode = 'text';
        pDraft.errors = [];
      } else {
        const secRes = parseKvLines(pDraft.secretRefsText);
        const varRes = parseKvLines(pDraft.varsText);
        const errs = secRes.errors.concat(varRes.errors);
        if (errs.length > 0) {
          pDraft.errors = errs.map((e) => `无法切回可视化行：${e}`);
        } else {
          pDraft.secretRefsList = kvMapToList(secRes.map);
          pDraft.varsList = kvMapToList(varRes.map);
          pDraft.kvEditorMode = 'visual';
          pDraft.errors = [];
        }
      }
      renderModalContent();
      break;
    }
    case 'add-kv-row': {
      const pDraft = state.draftStore.getState().project;
      if (!pDraft) return;
      if (el.dataset.kvKind === 'secret') pDraft.secretRefsList.push({ key: '', value: '' });
      else pDraft.varsList.push({ key: '', value: '' });
      renderModalContent();
      break;
    }
    case 'remove-kv-row': {
      const pDraft = state.draftStore.getState().project;
      if (!pDraft) return;
      const idx = Number(el.dataset.kvIdx);
      if (el.dataset.kvKind === 'secret') pDraft.secretRefsList.splice(idx, 1);
      else pDraft.varsList.splice(idx, 1);
      renderModalContent();
      break;
    }
    case 'switch-env-mode': {
      const pDraft = state.draftStore.getState().project;
      if (!pDraft) return;
      const target = el.dataset.mode;
      if (target === pDraft.envEditorMode) return;
      if (target === 'json') {
        const res = environmentsListToMap(pDraft.environmentsList);
        pDraft.environmentsText = Object.keys(res.map).length ? JSON.stringify(res.map, null, 2) : '';
        pDraft.envEditorMode = 'json';
        pDraft.errors = [];
      } else {
        try {
          const raw = String(pDraft.environmentsText || '').trim();
          const parsed = raw ? JSON.parse(raw) : {};
          pDraft.environmentsList = environmentsMapToList(parsed);
          pDraft.envEditorMode = 'visual';
          pDraft.errors = [];
        } catch (err) {
          pDraft.errors = [`无法切回可视化：JSON 语法错误 (${err.message})`];
        }
      }
      renderModalContent();
      break;
    }
    case 'add-env-card': {
      const pDraft = state.draftStore.getState().project;
      if (!pDraft) return;
      pDraft.environmentsList.push({ name: 'staging', require_approval: true, varsText: '', secretRefsText: '' });
      renderModalContent();
      break;
    }
    case 'remove-env-card': {
      const pDraft = state.draftStore.getState().project;
      if (!pDraft) return;
      pDraft.environmentsList.splice(Number(el.dataset.envIdx), 1);
      renderModalContent();
      break;
    }
    case 'submit-project': {
      const draft = state.draftStore.getState().project;
      const res = validateProjectDraft(draft);
      if (!res.valid) {
        draft.errors = res.errors;
        renderModalContent();
        return;
      }
      try {
        if (draft.mode === 'edit') await api.updateProject(draft.repo, res.payload);
        else await api.createProject(res.payload);
        closeModal();
        toast('项目配置已保存并热生效');
        await refreshAll();
      } catch (err) {
        draft.errors = [err.message];
        renderModalContent();
      }
      break;
    }
    case 'toggle-project':
      if (!isWritable()) return;
      try {
        await api.toggleProject(el.dataset.repo);
        toast('已切换启停状态');
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'poll-now':
      state.openRowMenuRepo = null;
      if (!isWritable()) return;
      try {
        await api.pollNow(el.dataset.repo);
        toast(`已触发立即轮询：${el.dataset.repo}`);
        renderMainView();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'maintain-repo':
      state.openRowMenuRepo = null;
      if (!isWritable()) return;
      try {
        const res = await api.maintainRepo(el.dataset.repo, 'gc_auto');
        toast(`裸库维护完成（${formatBytes(res.before_bytes)} → ${formatBytes(res.after_bytes)}）`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'open-delete-project-modal':
      if (isWritable()) openModal('delete-project', { repo: el.dataset.repo }, el);
      break;
    case 'confirm-delete-project': {
      const repo = state.modal.payload.repo;
      const purge = state.draftStore.getState().confirmPurgeBareRepo;
      try {
        await api.deleteProject(repo, purge);
        closeModal();
        toast(`已下线托管项目 ${repo}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'open-export-toml-modal':
      if (!isWritable()) return;
      try {
        state.modal.tomlText = await api.exportToml();
        openModal('export-toml', null, el);
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'copy-toml': {
      const pre = document.getElementById('toml-export-pre');
      if (!pre) break;
      const ok = await copyTextToClipboard(pre.textContent);
      if (ok) toast('已复制 TOML');
      else toast('复制失败，请手动复制', true);
      break;
    }
    case 'open-trigger-modal':
      if (isWritable()) openModal('trigger', { repo: el.dataset.repo || null }, el);
      break;
    case 'rerun-from-row': {
      if (!isWritable()) return;
      const r = state.runs.find((x) => x.run_id === el.dataset.runId);
      if (!r) return;
      const isTag = r.ref_name.startsWith('refs/tags/');
      const isPr = r.ref_name.startsWith('refs/pull/');
      const refShort = r.ref_name.replace(/^refs\/(heads|tags)\//, '');
      openModal(
        'trigger',
        {
          repo: r.repo,
          target_kind: isTag ? 'tag' : isPr ? 'pr' : 'branch',
          target_value: isPr ? refShort.split('/')[2] || '' : refShort,
          workflow: r.workflow_path,
          report_status: false,
        },
        el
      );
      break;
    }
    case 'submit-trigger':
      await submitActiveModal();
      break;
    case 'cancel-run':
      if (!isWritable()) return;
      try {
        await api.cancelRun(el.dataset.runId);
        toast(`已发送取消指令：${el.dataset.runId}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'open-approval-modal': {
      if (!isWritable()) return;
      const appr = state.approvals.find((a) => a.job_run_id === el.dataset.jobId);
      if (appr) openModal('approval', { approval: appr, decision: el.dataset.decision }, el);
      break;
    }
    case 'confirm-approval':
      await submitActiveModal();
      break;
    case 'open-prune-modal':
      if (isWritable()) openModal('prune-storage', null, el);
      break;
    case 'confirm-prune-storage': {
      const p = state.draftStore.getState().prune;
      if (!p || p.submitting) return;
      p.submitting = true;
      p.errors = [];
      renderModalContent();
      const body = {
        scope: p.scope,
        repo: p.scope === 'repo' && p.repo !== 'all' ? p.repo : null,
        max_age_days: p.scope === 'expired' ? Math.max(1, Number(p.max_age_days || 14)) : null,
        purge_orphans: Boolean(p.purge_orphans || p.scope === 'orphans'),
        prune_logs: Boolean(p.prune_logs),
      };
      try {
        const res = await api.pruneStorage(body);
        closeModal();
        const extra = res.pruned_runs > 0 ? `，清理 ${res.pruned_runs} 条过期运行日志` : '';
        toast(`清理完成，释放 ${formatBytes(res.freed_bytes || 0)}${extra}`);
        await refreshAll();
      } catch (err) {
        if (state.modal.open && state.modal.kind === 'prune-storage' && state.draftStore.getState().prune === p) {
          p.submitting = false;
          p.errors = [err.message];
          renderModalContent();
        }
      }
      break;
    }
    case 'purge-orphan-repo':
      if (!isWritable()) return;
      try {
        const res = await api.pruneStorage({ scope: 'orphans', repo: el.dataset.repo, purge_orphans: true });
        toast(`已回收孤儿裸库，释放 ${formatBytes(res.freed_bytes || 0)}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'open-github-pat-modal':
      if (isWritable()) openModal('github-pat', null, el);
      break;
    case 'test-github-pat': {
      const draft = state.draftStore.getState().githubPat;
      if (!draft || draft.testing || draft.saving) return;
      const res = validateGithubPatDraft(draft);
      if (!res.valid) {
        draft.errors = res.errors;
        renderModalContent();
        return;
      }
      draft.testing = true;
      draft.errors = [];
      draft.testResult = null;
      renderModalContent();
      try {
        const verifyRes = await api.testGithubPat(res.payload.token);
        if (state.modal.open && state.modal.kind === 'github-pat' && state.draftStore.getState().githubPat === draft) {
          draft.testResult = verifyRes;
        }
      } catch (err) {
        if (state.modal.open && state.modal.kind === 'github-pat' && state.draftStore.getState().githubPat === draft) {
          draft.errors = [err.message];
        }
      } finally {
        if (state.modal.open && state.modal.kind === 'github-pat' && state.draftStore.getState().githubPat === draft) {
          draft.testing = false;
          renderModalContent();
        }
      }
      break;
    }
    case 'submit-github-pat':
      await submitActiveModal();
      break;
    case 'test-current-github-pat':
      if (!isWritable() || state.patTesting) return;
      state.patTesting = true;
      renderMainView();
      try {
        const verifyRes = await api.testGithubPat(null);
        state.patLastTest = verifyRes;
        toast(verifyRes.valid ? 'GitHub PAT 校验通过' : verifyRes.message, !verifyRes.valid);
      } catch (err) {
        toast(err.message, true);
      } finally {
        state.patTesting = false;
        renderMainView();
      }
      break;
    case 'open-clear-pat-modal':
      if (isWritable()) openModal('clear-pat', null, el);
      break;
    case 'confirm-clear-github-pat':
      if (!isWritable() || state.patClearing) return;
      state.patClearing = true;
      renderModalContent();
      try {
        const updated = await api.clearGithubPat();
        state.githubPat = updated;
        state.patLastTest = null;
        closeModal();
        toast('已清除 Web UI 托管 PAT');
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      } finally {
        state.patClearing = false;
        if (state.modal.open && state.modal.kind === 'clear-pat') renderModalContent();
      }
      break;
    case 'open-host-secret-modal':
      if (isWritable()) openModal('host-secret', { key: el.dataset.key || '', mode: el.dataset.mode || null }, el);
      break;
    case 'submit-host-secret':
      await submitActiveModal();
      break;
    case 'open-clear-host-secret-modal':
      if (isWritable()) openModal('clear-host-secret', { key: el.dataset.key }, el);
      break;
    case 'confirm-clear-host-secret': {
      const key = state.modal.payload.key;
      try {
        await api.deleteHostSecret(key);
        closeModal();
        toast(`已清除托管 Secret env:${key}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'open-global-env-modal':
      if (isWritable()) openModal('global-env', { key: el.dataset.key || '' }, el);
      break;
    case 'submit-global-env':
      await submitActiveModal();
      break;
    case 'open-delete-global-env-modal':
      if (isWritable()) openModal('delete-global-env', { key: el.dataset.key }, el);
      break;
    case 'confirm-delete-global-env': {
      const key = state.modal.payload.key;
      try {
        await api.deleteRuntimeEnv(key);
        closeModal();
        toast(`已删除环境变量 ${key}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'open-webhook-modal':
      if (isWritable()) openModal('webhook', { id: el.dataset.id || '' }, el);
      break;
    case 'submit-webhook':
      await submitActiveModal();
      break;
    case 'open-delete-webhook-modal':
      if (isWritable()) openModal('delete-webhook', { id: el.dataset.id }, el);
      break;
    case 'confirm-delete-webhook': {
      const id = state.modal.payload.id;
      try {
        await api.deleteWebhook(id);
        closeModal();
        toast(`已移除 Webhook 覆盖 ${id}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'test-webhook': {
      if (!isWritable() || state.webhookTestingId) return;
      const id = el.dataset.id;
      state.webhookTestingId = id;
      renderMainView();
      try {
        const res = await api.testWebhook(id);
        toast(res.ok ? `Webhook ${id} 测试成功（${res.elapsed_ms}ms）` : `测试失败：${res.message}`, !res.ok);
      } catch (err) {
        toast(err.message, true);
      } finally {
        state.webhookTestingId = null;
        renderMainView();
      }
      break;
    }
    case 'replay-webhook-delivery': {
      if (!isWritable()) return;
      const deliveryId = el.dataset.deliveryId;
      try {
        await api.replayWebhookDelivery(deliveryId);
        toast('已重新入队，将在数秒内重试投递');
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'open-runner-routes-modal':
      if (isWritable()) openModal('runner-routes', null, el);
      break;
    case 'add-runner-route-row': {
      const rr = state.draftStore.getState().runnerRoute;
      if (rr) {
        rr.rows.push({
          label: '',
          backend: 'host',
          profile: rr.profileNames[0] || 'default',
          image: '',
          skipped_as_success: true,
        });
        renderModalContent();
      }
      break;
    }
    case 'remove-runner-route-row': {
      const rr = state.draftStore.getState().runnerRoute;
      const idx = Number(el.dataset.idx);
      if (rr && Number.isInteger(idx)) {
        rr.rows.splice(idx, 1);
        renderModalContent();
      }
      break;
    }
    case 'submit-runner-routes':
      await submitActiveModal();
      break;
    case 'reset-runner-routes': {
      if (!isWritable()) return;
      try {
        await api.resetRunnerConfig();
        toast('已恢复 takeover.toml 默认标签路由');
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'toggle-drain': {
      if (!isWritable()) return;
      const wantDrain = el.dataset.draining === 'true';
      try {
        await api.setDrainMode(wantDrain);
        toast(wantDrain ? '已进入维护排空模式（拒绝新触发并暂停轮询）' : '已恢复正常调度');
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    }
    case 'check-version': {
      if (!isWritable() || state.versionChecking) return;
      state.versionChecking = true;
      renderMainView();
      try {
        state.versionCheck = await api.checkVersion();
        if (state.versionCheck.error) {
          toast(`版本检查失败：${state.versionCheck.error}`, true);
        } else if (state.versionCheck.update_available) {
          toast(`发现新版本 ${state.versionCheck.latest_tag}`);
        } else {
          toast(`当前已是最新版本 v${state.versionCheck.current_version}`);
        }
      } catch (err) {
        toast(err.message, true);
      } finally {
        state.versionChecking = false;
        renderMainView();
      }
      break;
    }
    case 'run-doctor':
      if (!isWritable() || state.doctorRunning) return;
      state.doctorRunning = true;
      renderMainView();
      try {
        state.doctorChecks = await api.runDoctor();
        state.doctorLastRunMs = Date.now();
        toast('环境巡检完成（异常置顶）');
      } catch (err) {
        toast(err.message, true);
      } finally {
        state.doctorRunning = false;
        renderMainView();
      }
      break;
    case 'close-modal':
      closeModal();
      break;
    default:
      break;
  }
});

document.addEventListener('keydown', (ev) => {
  if (ev.key === 'Escape') {
    if (state.openRowMenuRepo) {
      state.openRowMenuRepo = null;
      const reg = document.getElementById('projects-table-region');
      if (reg) reg.innerHTML = renderProjectsTableInner();
    } else if (state.modal.open) {
      closeModal();
    } else if (state.drawer.open) {
      closeDrawer();
      updateHash();
    }
  } else if (ev.key === 'Enter' && state.modal.open && ev.target.tagName === 'INPUT') {
    ev.preventDefault();
    if (['auth', 'approval', 'trigger', 'github-pat', 'host-secret', 'global-env', 'webhook'].includes(state.modal.kind)) {
      submitActiveModal();
    }
  }
});

document.addEventListener('visibilitychange', () => {
  if (!document.hidden && state.autoRefresh && state.mode !== 'offline') {
    refreshAll({ partialOnly: true });
  }
});

initRouteAndLoad();
