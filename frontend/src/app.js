/* ActFlow Lightweight Web Management Console — Production App
 * Zero-inline CSP compliant (zero on*= attributes, zero inline style/script),
 * fixed-size modals with scrollTop/draft/focus reset, strictly read-only context drawer,
 * desktop (>=1120px) + narrow (<1120px) responsive layout.
 */
import {
  WORKFLOW_STATUS_META,
  api,
  formatBytes,
  formatRelativeMs,
  getStatusMeta,
} from './api.js';
import {
  createDraftStore,
  normalizeRepoInput,
  validateGithubPatDraft,
  validateProjectDraft,
  validateTriggerDraft,
} from './drafts.js';

const state = {
  tab: 'overview',
  storageSubtab: 'caches',
  mode: 'readonly', // 'admin' | 'readonly' | 'offline'
  readonlyEnforced: false,
  loading: false,
  lastError: null,
  overview: null,
  projects: [],
  runs: [],
  approvals: [],
  storage: { caches: [], artifacts: [], orphan_repos: [] },
  runnerConfig: null,
  githubPat: null,
  patTesting: false,
  patClearing: false,
  patLastTest: null,
  doctorChecks: [],
  doctorRunning: false,
  draftStore: createDraftStore(),
  filters: {
    projectQuery: '',
    projectEnabled: 'all',
    runRepo: 'all',
    runStatus: 'all',
    runSource: 'all',
  },
  drawer: {
    open: false,
    runId: null,
    detail: null,
    selectedJobId: null,
    followLogs: true,
    logLines: [],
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
  connBadge: document.getElementById('conn-badge'),
  connBadgeText: document.getElementById('conn-badge-text'),
  quotaValue: document.getElementById('quota-badge-value'),
  globalBanner: document.getElementById('global-banner'),
  btnAuthState: document.getElementById('btn-auth-state'),
  authStateText: document.getElementById('auth-state-text'),
  navCountProjects: document.getElementById('nav-count-projects'),
  navCountActiveRuns: document.getElementById('nav-count-active-runs'),
  mainScroll: document.getElementById('main-scroll'),
  viewContainer: document.getElementById('view-container'),
  drawerBackdrop: document.getElementById('drawer-backdrop'),
  detailDrawer: document.getElementById('detail-drawer'),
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

function renderChrome() {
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

  dom.quotaValue.textContent = state.overview
    ? String(state.overview.pending_operations)
    : '-';
  dom.authStateText.textContent = isWritable() ? '已解锁管理' : '解锁管理态';
  dom.btnAuthState.disabled = state.mode === 'offline' || state.readonlyEnforced;

  if (state.mode === 'offline') {
    dom.globalBanner.className = 'global-banner is-danger';
    dom.globalBanner.innerHTML =
      '<span>守护进程当前不可达（离线降级态）：写操作已锁定，请确认 actflow daemon 状态后重试。</span>' +
      '<button type="button" class="btn btn-xs" data-action="refresh-data">重新探测</button>';
  } else if (!isWritable()) {
    dom.globalBanner.className = 'global-banner is-warn';
    const note = state.readonlyEnforced
      ? '服务端已开启 ui_readonly = true：全局锁定为只读观测模式。'
      : '当前处于只读模式：点击“解锁管理态”输入 admin_token 后启用 Git 项目维护与触发控制。';
    dom.globalBanner.innerHTML = `<span>${escapeHtml(note)}</span>`;
  } else {
    dom.globalBanner.className = 'global-banner is-hidden';
    dom.globalBanner.innerHTML = '';
  }

  const activeRuns = state.runs.filter((r) => r.status === 'Running' || r.status === 'Queued').length;
  dom.navCountProjects.textContent = String(state.projects.length);
  dom.navCountActiveRuns.textContent = String(activeRuns);

  document.querySelectorAll('[data-action="switch-tab"]').forEach((btn) => {
    const active = btn.dataset.tab === state.tab;
    btn.classList.toggle('is-active', active);
    btn.setAttribute('aria-selected', active ? 'true' : 'false');
  });
}

function renderOverviewView() {
  const ov = state.overview;
  const activeCount = state.runs.filter((r) => r.status === 'Running' || r.status === 'Queued').length;
  const cacheBytes = ov?.storage?.cache_bytes || 0;
  const cacheMax = ov?.storage?.cache_max_bytes || 1;
  const cachePct = Math.min(100, Math.round((cacheBytes / cacheMax) * 100));

  const compRows = (ov?.components || [])
    .map(
      (c) => `
      <tr>
        <td class="mono cell-primary">${escapeHtml(c.id)}</td>
        <td><span class="tag ${c.kind === 'Initiator' ? 'tag-blue' : ''}">${escapeHtml(c.kind)}</span></td>
        <td><span class="badge badge-succeeded">${escapeHtml(c.state)}</span></td>
        <td class="mono">gen ${escapeHtml(c.generation)} / restarts ${escapeHtml(c.restarts)}</td>
        <td class="cell-meta">${escapeHtml(c.last_failure || '健康')}</td>
      </tr>`
    )
    .join('');

  const recentRunsHtml =
    state.runs.length === 0
      ? '<div class="empty-state"><p class="empty-state-title">暂无运行记录</p><p class="empty-state-desc">推送提交、开启轮询或触发定点补跑后，此处展示最新执行流水。</p></div>'
      : `<div class="table-wrap"><table class="data-table"><thead><tr><th>Run / Workflow</th><th>仓库与引用</th><th>状态</th><th>触发源</th><th>创建时间</th></tr></thead><tbody>
          ${state.runs
            .slice(0, 8)
            .map(
              (r) => `
            <tr class="is-clickable" data-action="open-run-drawer" data-run-id="${escapeHtml(r.run_id)}">
              <td>
                <div class="cell-primary">${escapeHtml(r.workflow_name)} <span class="tag">#${escapeHtml(r.run_attempt)}</span></div>
                <div class="cell-meta mono">${escapeHtml(r.run_id)}</div>
              </td>
              <td>
                <div class="mono cell-primary">${escapeHtml(r.repo)}</div>
                <div class="cell-meta mono">${escapeHtml(r.ref_name)} · ${escapeHtml(r.head_sha.slice(0, 8))}</div>
              </td>
              <td>${renderStatusBadge('workflow', r.status)}</td>
              <td><span class="tag">${escapeHtml(r.trigger_source)}</span> <span class="tag">${escapeHtml(r.event_name)}</span></td>
              <td class="cell-meta">${escapeHtml(formatRelativeMs(r.created_at_ms))}</td>
            </tr>`
            )
            .join('')}
        </tbody></table></div>`;

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">总览与框架健康</h1>
        <p class="page-desc">实时采集 modorch 0.0.4 组件代际、EventHub 准入计数、任务池水位与本地存储占用。</p>
      </div>
      <div class="action-group">
        ${
          isWritable()
            ? '<button type="button" class="btn btn-primary" data-action="open-trigger-modal">定点补跑 / 触发</button>'
            : ''
        }
        <button type="button" class="btn" data-action="refresh-data">刷新数据</button>
      </div>
    </div>

    ${
      isWritable() && state.githubPat && !state.githubPat.configured
        ? `<div class="inline-alert is-warn">
             <span>当前尚未配置 GitHub PAT：远端仓库轮询、私有库拉取与状态回写将无法工作。</span>
             <div class="action-group">
               <button type="button" class="btn btn-primary btn-xs" data-action="open-github-pat-modal">立即配置 GitHub PAT</button>
               <button type="button" class="btn btn-xs" data-action="switch-tab" data-tab="doctor">前往环境诊断</button>
             </div>
           </div>`
        : ''
    }

    <section class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">活跃 / 排队运行</div>
        <div class="kpi-value">${escapeHtml(activeCount)}</div>
        <div class="kpi-sub">已记录运行总数 ${escapeHtml(state.runs.length)}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">EventHub 准入消息</div>
        <div class="kpi-value">${escapeHtml(ov ? ov.hub_accepted : '-')}</div>
        <div class="kpi-sub">队列中 ${escapeHtml(ov ? ov.hub_queued : '-')} · 拒绝 ${escapeHtml(ov ? ov.hub_rejected : '-')}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">执行池活跃任务</div>
        <div class="kpi-value">${escapeHtml(ov ? `${ov.cpu_running} / ${ov.blocking_io_running}` : '-')}</div>
        <div class="kpi-sub">CPU 运行中 / Blocking I/O 运行中</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">本地 Cache 水位</div>
        <div class="kpi-value">${escapeHtml(formatBytes(cacheBytes))}</div>
        <progress class="meter-bar ${cachePct > 80 ? 'is-warn' : ''}" value="${escapeHtml(Math.max(2, cachePct))}" max="100" aria-label="缓存配额占比"></progress>
        <div class="kpi-sub">上限 ${escapeHtml(formatBytes(cacheMax))} · 裸库 ${escapeHtml(formatBytes(ov?.storage?.bare_repo_bytes || 0))}</div>
      </div>
    </section>

    ${
      ov
        ? `<section class="panel">
             <div class="panel-header">
               <div><h2 class="panel-title">modorch 组件健康矩阵</h2><div class="panel-subtitle">应用：${escapeHtml(ov.name)} · 状态：${escapeHtml(ov.state)}</div></div>
               <span class="tag ${ov.ready ? 'tag-ok' : 'tag-warn'}">${ov.ready ? 'Ready' : 'Degraded'}</span>
             </div>
             <div class="table-wrap"><table class="data-table"><thead><tr><th>组件 ID</th><th>角色</th><th>状态</th><th>代际 / 重启</th><th>最近故障</th></tr></thead><tbody>${compRows}</tbody></table></div>
           </section>`
        : `<section class="panel"><div class="empty-state"><p class="empty-state-title">未加载管理内省快照</p><p class="empty-state-desc">解锁管理态后可查看完整 modorch 组件健康矩阵与执行池指标。</p></div></section>`
    }

    <section class="panel">
      <div class="panel-header">
        <h2 class="panel-title">最近 Workflow 运行（点击行打开只读详情抽屉）</h2>
        <button type="button" class="btn btn-sm" data-action="switch-tab" data-tab="runs">全部运行</button>
      </div>
      ${recentRunsHtml}
    </section>
  `;
}

function renderProjectsView() {
  if (!isWritable() && state.projects.length === 0) {
    return `
      <div class="page-header">
        <div>
          <h1 class="page-title">Git 项目与裸库管理</h1>
          <p class="page-desc">此视图包含托管项目配置与 Secret 引用信息，需解锁管理态后访问。</p>
        </div>
      </div>
      <section class="panel"><div class="empty-state"><p class="empty-state-title">需要管理权限</p><p class="empty-state-desc">请点击右上角“解锁管理态”输入 admin_token。</p></div></section>
    `;
  }

  const q = state.filters.projectQuery.trim().toLowerCase();
  const qNorm = q ? normalizeRepoInput(state.filters.projectQuery) : null;
  const filtered = state.projects.filter((p) => {
    const repoLower = p.repo.toLowerCase();
    if (
      q &&
      !repoLower.includes(q) &&
      !(qNorm && qNorm.ok && repoLower.includes(qNorm.repo.toLowerCase()))
    ) {
      return false;
    }
    if (state.filters.projectEnabled === 'enabled' && !p.enabled) return false;
    if (state.filters.projectEnabled === 'disabled' && p.enabled) return false;
    return true;
  });

  const tableHtml =
    filtered.length === 0
      ? `<div class="empty-state"><p class="empty-state-title">暂无匹配的托管 Git 项目</p><p class="empty-state-desc">新增项目后将持久化至 SQLite managed_projects 并热广播至 ci.poller。</p>${
          isWritable() ? '<button type="button" class="btn btn-primary" data-action="open-project-modal">+ 新增托管项目</button>' : ''
        }</div>`
      : `<div class="table-wrap"><table class="data-table"><thead><tr><th>仓库与来源</th><th>启停</th><th>监听规则与 Fork 安全</th><th>Secrets 引用</th><th>裸库 / 游标</th><th>最近状态</th>${
          isWritable() ? '<th>运维操作</th>' : ''
        }</tr></thead><tbody>
          ${filtered
            .map((p) => {
              const secKeys = Object.keys(p.secret_refs || {});
              const secHtml =
                secKeys.length === 0
                  ? '<span class="cell-meta">无</span>'
                  : secKeys
                      .map((k) => {
                        const ok = p.secret_env_present && p.secret_env_present[k];
                        return `<span class="tag ${ok ? 'tag-ok' : 'tag-warn'}" title="${escapeHtml(p.secret_refs[k])}">${escapeHtml(k)} ${ok ? '✓' : '缺失'}</span>`;
                      })
                      .join(' ');
              return `
                <tr>
                  <td>
                    <div class="mono cell-primary">${escapeHtml(p.repo)}</div>
                    <div class="cell-meta"><span class="tag ${p.source === 'web' ? 'tag-blue' : ''}">${p.source === 'web' ? 'Web 新增' : 'TOML 引导'}</span> <span class="mono">v${escapeHtml(p.config_version)}</span></div>
                  </td>
                  <td>
                    <button type="button" class="toggle-btn ${p.enabled ? 'is-on' : ''}" data-action="toggle-project" data-repo="${escapeHtml(p.repo)}" ${isWritable() ? '' : 'disabled'}>
                      <span class="toggle-dot"></span><span>${p.enabled ? '已启用' : '已暂停'}</span>
                    </button>
                  </td>
                  <td>
                    <div class="mono">分支: ${escapeHtml((p.branches || []).join(', ') || '-')}</div>
                    <div class="cell-meta">Tag: ${escapeHtml((p.tags || []).join(', ') || '-')} · PR: ${p.poll_prs ? '开' : '关'} · Fork: <span class="tag">${escapeHtml(p.fork_pr_policy)}</span></div>
                  </td>
                  <td>${secHtml}</td>
                  <td>
                    <div class="mono">${escapeHtml(formatBytes(p.bare_repo_bytes))}</div>
                    <div class="cell-meta mono">${escapeHtml((p.cursor_sha || '--------').slice(0, 8))} · ${escapeHtml(formatRelativeMs(p.last_sync_at_ms))}</div>
                  </td>
                  <td>${p.last_run_status ? renderStatusBadge('workflow', p.last_run_status) : '<span class="cell-meta">-</span>'}</td>
                  ${
                    isWritable()
                      ? `<td><div class="action-group">
                           <button type="button" class="btn btn-xs" data-action="poll-now" data-repo="${escapeHtml(p.repo)}">立即轮询</button>
                           <button type="button" class="btn btn-xs" data-action="open-trigger-modal" data-repo="${escapeHtml(p.repo)}">补跑</button>
                           <button type="button" class="btn btn-xs" data-action="maintain-repo" data-repo="${escapeHtml(p.repo)}">裸库 GC</button>
                           <button type="button" class="btn btn-xs" data-action="open-project-modal" data-repo="${escapeHtml(p.repo)}">编辑</button>
                           <button type="button" class="btn btn-xs btn-danger" data-action="open-delete-project-modal" data-repo="${escapeHtml(p.repo)}">删除</button>
                         </div></td>`
                      : ''
                  }
                </tr>`;
            })
            .join('')}
        </tbody></table></div>`;

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">Git 项目与裸库管理</h1>
        <p class="page-desc">声明式管理被接管仓库与 env:VAR 密钥引用；变更经 EventHub 热生效至 ci.poller。</p>
      </div>
      <div class="action-group">
        ${
          isWritable()
            ? '<button type="button" class="btn" data-action="open-export-toml-modal">导出 takeover.toml</button><button type="button" class="btn btn-primary" data-action="open-project-modal">+ 新增托管项目</button>'
            : ''
        }
      </div>
    </div>
    <section class="panel">
      <div class="toolbar">
        <input type="search" class="input input-search" placeholder="按 owner/repo 搜索..." value="${escapeHtml(state.filters.projectQuery)}" data-filter="projectQuery" aria-label="按仓库名搜索">
        <select class="select" data-filter="projectEnabled" aria-label="启停筛选">
          <option value="all" ${state.filters.projectEnabled === 'all' ? 'selected' : ''}>全部启停态</option>
          <option value="enabled" ${state.filters.projectEnabled === 'enabled' ? 'selected' : ''}>仅已启用</option>
          <option value="disabled" ${state.filters.projectEnabled === 'disabled' ? 'selected' : ''}>仅已暂停</option>
        </select>
      </div>
      ${tableHtml}
    </section>
  `;
}

function renderRunsView() {
  const repoOptions = Array.from(new Set(state.runs.map((r) => r.repo).concat(state.projects.map((p) => p.repo))));
  const filtered = state.runs.filter((r) => {
    if (state.filters.runRepo !== 'all' && r.repo !== state.filters.runRepo) return false;
    if (state.filters.runStatus !== 'all' && r.status !== state.filters.runStatus) return false;
    if (state.filters.runSource !== 'all' && r.trigger_source !== state.filters.runSource) return false;
    return true;
  });

  const statusOptions = Object.keys(WORKFLOW_STATUS_META)
    .map((s) => `<option value="${escapeHtml(s)}" ${state.filters.runStatus === s ? 'selected' : ''}>${escapeHtml(WORKFLOW_STATUS_META[s].label)} (${escapeHtml(s)})</option>`)
    .join('');

  const tableHtml =
    filtered.length === 0
      ? '<div class="empty-state"><p class="empty-state-title">没有符合条件的运行记录</p><p class="empty-state-desc">可调整筛选条件或点击“定点补跑”手动触发。</p></div>'
      : `<div class="table-wrap"><table class="data-table"><thead><tr><th>Workflow / Run ID</th><th>仓库与 Ref / SHA</th><th>状态</th><th>触发源 / 事件</th><th>创建时间</th>${
          isWritable() ? '<th>列表行操作</th>' : ''
        }</tr></thead><tbody>
          ${filtered
            .map((r) => {
              const canCancel = r.status === 'Queued' || r.status === 'Running';
              return `
                <tr class="is-clickable" data-action="open-run-drawer" data-run-id="${escapeHtml(r.run_id)}">
                  <td>
                    <div class="cell-primary">${escapeHtml(r.workflow_name)} <span class="tag">#${escapeHtml(r.run_attempt)}</span></div>
                    <div class="cell-meta mono">${escapeHtml(r.run_id)}</div>
                  </td>
                  <td>
                    <div class="mono cell-primary">${escapeHtml(r.repo)}</div>
                    <div class="cell-meta mono">${escapeHtml(r.ref_name)} · ${escapeHtml(r.head_sha.slice(0, 8))}</div>
                  </td>
                  <td>${renderStatusBadge('workflow', r.status)}</td>
                  <td><span class="tag">${escapeHtml(r.trigger_source)}</span> <span class="tag">${escapeHtml(r.event_name)}</span></td>
                  <td class="cell-meta">${escapeHtml(formatRelativeMs(r.created_at_ms))}</td>
                  ${
                    isWritable()
                      ? `<td data-stop-row-click="true"><div class="action-group">
                           ${canCancel ? `<button type="button" class="btn btn-xs btn-danger" data-action="cancel-run" data-run-id="${escapeHtml(r.run_id)}">取消</button>` : ''}
                           <button type="button" class="btn btn-xs" data-action="open-trigger-modal" data-repo="${escapeHtml(r.repo)}">重跑</button>
                         </div></td>`
                      : ''
                  }
                </tr>`;
            })
            .join('')}
        </tbody></table></div>`;

  const pendingApprovals = (state.approvals || []).filter((a) => a.status === 'Pending');
  const approvalsPanelHtml =
    pendingApprovals.length === 0
      ? ''
      : `<section class="panel">
          <div class="panel-header">
            <h2 class="panel-title">待人工审批门禁 (${escapeHtml(pendingApprovals.length)})</h2>
            <span class="cell-meta">Protected Environments 暂停放行列表</span>
          </div>
          <div class="table-wrap"><table class="data-table"><thead><tr><th>环境</th><th>项目 / Workflow</th><th>Job</th><th>状态</th>${
            isWritable() ? '<th>审批操作</th>' : ''
          }</tr></thead><tbody>
            ${pendingApprovals
              .map(
                (a) => `
              <tr>
                <td><span class="badge badge-waiting-approval">${escapeHtml(a.environment_name)}</span></td>
                <td><div class="mono cell-primary">${escapeHtml(a.repo)}</div><div class="cell-meta">${escapeHtml(a.workflow_name)}</div></td>
                <td><div class="cell-primary">${escapeHtml(a.job_display_name)}</div><div class="cell-meta mono">${escapeHtml(a.job_run_id)}</div></td>
                <td><span class="tag tag-warn">${escapeHtml(a.status)}</span></td>
                ${
                  isWritable()
                    ? `<td><div class="action-group">
                         <button type="button" class="btn btn-xs btn-primary" data-action="approve-job" data-job-id="${escapeHtml(a.job_run_id)}">批准放行</button>
                         <button type="button" class="btn btn-xs btn-danger" data-action="reject-job" data-job-id="${escapeHtml(a.job_run_id)}">拒绝</button>
                       </div></td>`
                    : ''
                }
              </tr>`
              )
              .join('')}
          </tbody></table></div>
        </section>`;

  return `
    <div class="page-header">
      <div>
        <h1 class="page-title">运行队列与实时日志</h1>
        <p class="page-desc">点击行滑出右侧严格只读详情抽屉（查看 Job、Step、SSE 实时脱敏日志与 Artifact）。</p>
      </div>
      <div class="action-group">
        ${isWritable() ? '<button type="button" class="btn btn-primary" data-action="open-trigger-modal">定点补跑 / 触发</button>' : ''}
        <button type="button" class="btn" data-action="refresh-data">刷新列表</button>
      </div>
    </div>
    ${approvalsPanelHtml}
    <section class="panel">
      <div class="toolbar">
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
      </div>
      ${tableHtml}
    </section>
  `;
}

function renderStorageView() {
  const caches = state.storage.caches || [];
  const artifacts = state.storage.artifacts || [];
  const orphans = state.storage.orphan_repos || [];

  let bodyHtml = '';
  if (state.storageSubtab === 'caches') {
    bodyHtml =
      caches.length === 0
        ? '<div class="empty-state"><p class="empty-state-title">本地 Cache 为空</p><p class="empty-state-desc">执行含 actions/cache@v4 或 Swatinem/rust-cache@v2 的任务后将显示在此。</p></div>'
        : `<div class="table-wrap"><table class="data-table"><thead><tr><th>仓库</th><th>分支作用域</th><th>Cache Key</th><th>体积</th><th>最近命中</th></tr></thead><tbody>
            ${caches
              .map(
                (c) => `
              <tr>
                <td class="mono cell-primary">${escapeHtml(c.repo)}</td>
                <td><span class="tag tag-blue">${escapeHtml(c.scope_branch)}</span></td>
                <td class="mono">${escapeHtml(c.cache_key)}</td>
                <td class="mono">${escapeHtml(formatBytes(c.size_bytes))}</td>
                <td class="cell-meta">${escapeHtml(formatRelativeMs(c.last_hit_at_ms))}</td>
              </tr>`
              )
              .join('')}
          </tbody></table></div>`;
  } else if (state.storageSubtab === 'artifacts') {
    bodyHtml =
      artifacts.length === 0
        ? '<div class="empty-state"><p class="empty-state-title">暂无 Artifact 归档</p></div>'
        : `<div class="table-wrap"><table class="data-table"><thead><tr><th>产物名</th><th>Run ID</th><th>体积</th><th>下载</th></tr></thead><tbody>
            ${artifacts
              .map(
                (a) => `
              <tr>
                <td class="cell-primary">${escapeHtml(a.name)}</td>
                <td class="mono">${escapeHtml(a.run_id)}</td>
                <td class="mono">${escapeHtml(formatBytes(a.size_bytes))}</td>
                <td><a class="btn btn-xs" href="/api/v1/readonly/artifacts/${escapeHtml(a.artifact_id)}/download">下载</a></td>
              </tr>`
              )
              .join('')}
          </tbody></table></div>`;
  } else {
    bodyHtml =
      orphans.length === 0
        ? '<div class="empty-state"><p class="empty-state-title">无孤儿裸库目录</p><p class="empty-state-desc">本地共享裸库池与当前托管项目一致。</p></div>'
        : `<div class="table-wrap"><table class="data-table"><thead><tr><th>仓库</th><th>体积</th>${isWritable() ? '<th>操作</th>' : ''}</tr></thead><tbody>
            ${orphans
              .map(
                (o) => `
              <tr>
                <td class="mono cell-primary">${escapeHtml(o.repo)}</td>
                <td class="mono">${escapeHtml(formatBytes(o.size_bytes))}</td>
                ${isWritable() ? `<td><button type="button" class="btn btn-xs btn-danger" data-action="purge-orphan-repo" data-repo="${escapeHtml(o.repo)}">回收</button></td>` : ''}
              </tr>`
              )
              .join('')}
          </tbody></table></div>`;
  }

  return `
    <div class="page-header">
      <div><h1 class="page-title">存储与缓存治理</h1><p class="page-desc">观测分支作用域 Cache、Artifact 归档与孤儿裸库回收。</p></div>
      <div class="action-group">${isWritable() ? '<button type="button" class="btn btn-danger" data-action="open-prune-modal">修剪缓存 / 清理</button>' : ''}</div>
    </div>
    <section class="panel">
      <div class="panel-header">
        <div class="subtabs" role="tablist">
          <button type="button" class="subtab-btn ${state.storageSubtab === 'caches' ? 'is-active' : ''}" data-action="switch-storage-subtab" data-subtab="caches">Cache (${escapeHtml(caches.length)})</button>
          <button type="button" class="subtab-btn ${state.storageSubtab === 'artifacts' ? 'is-active' : ''}" data-action="switch-storage-subtab" data-subtab="artifacts">Artifacts (${escapeHtml(artifacts.length)})</button>
          <button type="button" class="subtab-btn ${state.storageSubtab === 'repos' ? 'is-active' : ''}" data-action="switch-storage-subtab" data-subtab="repos">孤儿裸库 (${escapeHtml(orphans.length)})</button>
        </div>
      </div>
      ${bodyHtml}
    </section>
  `;
}

function patSourceBadge(source) {
  if (source === 'ui_override') return '<span class="tag tag-ok">Web UI 托管</span>';
  if (source === 'env') return '<span class="tag tag-blue">环境变量</span>';
  return '<span class="tag tag-warn">未配置</span>';
}

function renderPatVerifyNotice(res) {
  if (!res) return '';
  const extras = [];
  if (res.scopes) extras.push(`Scopes: ${res.scopes}`);
  if (res.rate_limit_remaining != null) extras.push(`剩余配额: ${res.rate_limit_remaining}`);
  const detail = extras.length > 0 ? `（${extras.join(' · ')}）` : '';
  return `<div class="pat-notice ${res.valid ? 'is-ok' : 'is-error'}">${escapeHtml(res.message + detail)}</div>`;
}

function renderDoctorView() {
  const pat = state.githubPat;
  const patActionsHtml = isWritable()
    ? `<div class="action-group">
         <button type="button" class="btn btn-primary btn-sm" data-action="open-github-pat-modal">配置 / 更新 PAT</button>
         <button type="button" class="btn btn-sm" data-action="test-current-github-pat" ${state.patTesting || !pat?.configured ? 'disabled' : ''}>${state.patTesting ? '测试中...' : '测试当前 PAT'}</button>
         ${pat?.source === 'ui_override' ? `<button type="button" class="btn btn-danger btn-sm" data-action="open-clear-pat-modal" ${state.patClearing ? 'disabled' : ''}>清除托管 PAT</button>` : ''}
       </div>`
    : '';
  const patBodyHtml = !isWritable()
    ? '<div class="empty-state"><p class="empty-state-title">需要管理权限</p><p class="empty-state-desc">解锁管理态后可查看脱敏状态并配置或清除 Web UI 托管 GitHub PAT。</p></div>'
    : !pat
      ? '<div class="empty-state"><p class="empty-state-title">正在读取 PAT 状态...</p></div>'
      : `<div class="pat-panel-body">
           <div class="pat-meta-grid">
             <div class="pat-meta-item">
               <div class="pat-meta-label">当前生效来源</div>
               <div class="pat-meta-value">${patSourceBadge(pat.source)}</div>
             </div>
             <div class="pat-meta-item">
               <div class="pat-meta-label">脱敏预览</div>
               <div class="pat-meta-value mono">${escapeHtml(pat.masked_preview || '未配置')}</div>
             </div>
             <div class="pat-meta-item">
               <div class="pat-meta-label">回退环境变量</div>
               <div class="pat-meta-value mono">${escapeHtml(pat.token_env)} (${pat.env_present ? '宿主机已设置' : '未设置'})</div>
             </div>
             <div class="pat-meta-item">
               <div class="pat-meta-label">GitHub API 地址</div>
               <div class="pat-meta-value mono">${escapeHtml(pat.api_base)}</div>
             </div>
             <div class="pat-meta-item">
               <div class="pat-meta-label">最近更新时间</div>
               <div class="pat-meta-value">${escapeHtml(pat.updated_at_ms ? formatRelativeMs(pat.updated_at_ms) : '-')}</div>
             </div>
           </div>
           ${renderPatVerifyNotice(state.patLastTest)}
         </div>`;

  const labels = state.runnerConfig ? Object.entries(state.runnerConfig.labels || {}) : [];
  const labelRows =
    labels.length === 0
      ? '<tr><td colspan="3" class="cell-meta">解锁管理态后显示生效标签路由表</td></tr>'
      : labels
          .map(
            ([lbl, route]) => `
          <tr>
            <td class="mono cell-primary">${escapeHtml(lbl)}</td>
            <td><span class="tag tag-blue">${escapeHtml(route.backend)}</span></td>
            <td class="mono">${escapeHtml(route.profile || route.image || `skipped_as_success=${route.skipped_as_success}`)}</td>
          </tr>`
          )
          .join('');

  const checksHtml =
    state.doctorChecks.length === 0
      ? '<div class="empty-state"><p class="empty-state-title">尚未执行巡检</p><p class="empty-state-desc">点击“运行环境巡检”核验 Git、Node、Docker、网桥连通性与 PAT 权限。</p></div>'
      : `<div class="check-list">${state.doctorChecks
          .map(
            (c) => `
          <div class="check-row">
            <div><div class="cell-primary">${escapeHtml(c.name)}</div><div class="cell-meta mono">${escapeHtml(c.detail)}</div></div>
            <span class="tag ${c.status === 'PASS' ? 'tag-ok' : c.status === 'FAIL' ? 'tag-danger' : 'tag-warn'}">${escapeHtml(c.status)}</span>
          </div>`
          )
          .join('')}</div>`;

  return `
    <div class="page-header">
      <div><h1 class="page-title">环境诊断与 Runner 标签路由</h1><p class="page-desc">管理 GitHub PAT 托管凭据、只读查看 [runner.labels] 映射并按需触发 actflow doctor 巡检。</p></div>
      <div class="action-group">${isWritable() ? `<button type="button" class="btn btn-primary" data-action="run-doctor" ${state.doctorRunning ? 'disabled' : ''}>${state.doctorRunning ? '巡检中...' : '运行环境巡检'}</button>` : ''}</div>
    </div>
    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">GitHub PAT 凭据配置</h2>
          <div class="panel-subtitle">Web UI 托管 PAT 独立持久化于 &lt;data_dir&gt;/github.pat.json（0600），热生效无需重启；不会写入 takeover.toml 或 state.db。</div>
        </div>
        ${patActionsHtml}
      </div>
      ${patBodyHtml}
    </section>
    <section class="panel">
      <div class="panel-header"><h2 class="panel-title">标签路由表（只读）</h2></div>
      <div class="table-wrap"><table class="data-table"><thead><tr><th>runs-on 标签</th><th>后端</th><th>目标配置</th></tr></thead><tbody>${labelRows}</tbody></table></div>
    </section>
    <section class="panel">
      <div class="panel-header"><h2 class="panel-title">环境巡检结果</h2></div>
      ${checksHtml}
    </section>
  `;
}

function renderMainView() {
  renderChrome();
  let html = '';
  if (state.tab === 'overview') html = renderOverviewView();
  else if (state.tab === 'projects') html = renderProjectsView();
  else if (state.tab === 'runs') html = renderRunsView();
  else if (state.tab === 'storage') html = renderStorageView();
  else html = renderDoctorView();
  dom.viewContainer.innerHTML = html;
}

/* ======================== STRICTLY READ-ONLY DETAIL DRAWER ======================== */
function closeSse() {
  if (state.drawer.eventSource) {
    state.drawer.eventSource.close();
    state.drawer.eventSource = null;
  }
}

function connectJobSse(runId, jobRunId) {
  closeSse();
  state.drawer.logLines = [];
  if (!runId || !jobRunId || typeof EventSource === 'undefined') return;
  const es = new EventSource(`/runs/${encodeURIComponent(runId)}/jobs/${encodeURIComponent(jobRunId)}/events`);
  es.onmessage = (ev) => {
    state.drawer.logLines.push(ev.data);
    const box = document.getElementById('drawer-log-stream');
    if (box) {
      const idx = state.drawer.logLines.length;
      const lineDiv = document.createElement('div');
      lineDiv.className = 'log-line';
      const numSpan = document.createElement('span');
      numSpan.className = 'log-line-num';
      numSpan.textContent = String(idx).padStart(3, ' ');
      lineDiv.appendChild(numSpan);
      lineDiv.appendChild(document.createTextNode(ev.data));
      box.appendChild(lineDiv);
      if (state.drawer.followLogs) {
        box.scrollTop = box.scrollHeight;
      }
    }
  };
  es.addEventListener('done', () => closeSse());
  state.drawer.eventSource = es;
}

function renderDrawerContent() {
  const detail = state.drawer.detail;
  if (!detail) {
    dom.drawerBody.innerHTML = '<div class="empty-state"><p class="empty-state-title">加载运行详情...</p></div>';
    return;
  }
  const run = detail.run;
  const jobs = detail.jobs || [];
  const selected = jobs.find((j) => j.job.job_run_id === state.drawer.selectedJobId) || jobs[0] || null;

  dom.drawerTitle.textContent = `${run.workflow_name} (#${run.run_attempt})`;
  dom.drawerSubtitle.innerHTML = `${renderStatusBadge('workflow', run.status)} <span class="mono">${escapeHtml(run.repo)}</span> <span class="mono">${escapeHtml(run.ref_name)}</span>`;

  const jobsHtml =
    jobs.length === 0
      ? '<p class="cell-meta">暂无 Job 实例</p>'
      : `<div class="job-pill-list">${jobs
          .map(
            (j) => `<button type="button" class="job-pill ${selected && j.job.job_run_id === selected.job.job_run_id ? 'is-selected' : ''}" data-action="select-drawer-job" data-job-id="${escapeHtml(j.job.job_run_id)}">${renderStatusBadge('job', j.job.status)}<span>${escapeHtml(j.job.display_name)}</span></button>`
          )
          .join('')}</div>`;

  const stepsHtml =
    !selected || selected.steps.length === 0
      ? '<p class="cell-meta">暂无 Step 记录</p>'
      : `<div class="step-list">${selected.steps
          .map(
            (s) => `<div class="step-row"><div><span class="tag">${escapeHtml(s.phase)}</span> <span class="mono">${escapeHtml(s.step_name)}</span></div><div>${renderStatusBadge('job', s.status)}</div></div>`
          )
          .join('')}</div>`;

  const artifactsHtml =
    (detail.artifacts || []).length === 0
      ? '<p class="cell-meta">本次运行未上传 Artifact。</p>'
      : `<div class="step-list">${detail.artifacts
          .map(
            (a) => `<div class="step-row"><div><span class="cell-primary">${escapeHtml(a.name)}</span> <span class="cell-meta mono">${escapeHtml(formatBytes(a.size_bytes))}</span></div><a class="btn btn-xs" href="/api/v1/readonly/artifacts/${escapeHtml(a.artifact_id)}/download">下载</a></div>`
          )
          .join('')}</div>`;

  dom.drawerBody.innerHTML = `
    <div><h3 class="drawer-section-title">Job Matrix / DAG</h3>${jobsHtml}</div>
    <div><h3 class="drawer-section-title">Step 执行明细</h3>${stepsHtml}</div>
    <div>
      <h3 class="drawer-section-title">SSE 实时脱敏日志流</h3>
      <div class="log-terminal">
        <div class="log-terminal-bar">
          <span class="mono">${selected ? escapeHtml(selected.job.log_rel_path || selected.job.job_run_id) : '-'}</span>
          <label class="checkbox-row"><input type="checkbox" ${state.drawer.followLogs ? 'checked' : ''} data-action="toggle-follow-logs"><span>跟随滚屏</span></label>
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
}

async function openDrawer(runId, triggerEl) {
  closeSse();
  state.drawer.open = true;
  state.drawer.runId = runId;
  state.drawer.detail = null;
  state.drawer.selectedJobId = null;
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
    state.drawer.selectedJobId = detail.jobs[0]?.job.job_run_id || null;
    renderDrawerContent();
    if (state.drawer.selectedJobId) {
      connectJobSse(runId, state.drawer.selectedJobId);
    }
  } catch (err) {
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
  dom.drawerBody.scrollTop = 0;
  dom.drawerBackdrop.classList.add('is-hidden');
  dom.detailDrawer.classList.add('is-hidden');
  dom.detailDrawer.setAttribute('aria-hidden', 'true');
  if (state.drawer.triggerEl && typeof state.drawer.triggerEl.focus === 'function') {
    state.drawer.triggerEl.focus();
  }
  state.drawer.triggerEl = null;
}

/* ======================== FIXED-DIMENSION MODALS ======================== */
function openModal(kind, payload, triggerEl) {
  state.modal.open = true;
  state.modal.kind = kind;
  state.modal.payload = payload || null;
  state.modal.triggerEl = triggerEl || document.activeElement;
  const isCompact =
    kind === 'auth' ||
    kind === 'delete-project' ||
    kind === 'prune-storage' ||
    kind === 'clear-pat';
  dom.modalDialog.classList.toggle('is-compact', isCompact);
  dom.modalDialog.classList.toggle('is-pat', kind === 'github-pat');

  if (kind === 'project') {
    const existing = payload?.repo ? state.projects.find((p) => p.repo === payload.repo) : null;
    state.draftStore.openProject(existing);
  } else if (kind === 'trigger') {
    state.draftStore.openTrigger(payload?.repo || state.projects[0]?.repo || '');
  } else if (kind === 'github-pat') {
    state.draftStore.openGithubPat();
  }

  renderModalContent();
  dom.modalBackdrop.classList.remove('is-hidden');
  dom.modalDialog.classList.remove('is-hidden');
  dom.modalDialog.setAttribute('aria-hidden', 'false');
  dom.modalBody.scrollTop = 0;
  const firstInput = dom.modalBody.querySelector('input, select, textarea, button');
  if (firstInput) firstInput.focus();
}

function closeModal() {
  if (!state.modal.open) return;
  state.modal.open = false;
  state.modal.kind = null;
  state.modal.payload = null;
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
  if (!parsed.ok) {
    return { text: parsed.error, cls: 'form-hint is-error' };
  }
  if (parsed.transformed) {
    return { text: `将自动识别为托管坐标：${parsed.repo}`, cls: 'form-hint is-ok' };
  }
  return { text: `有效仓库坐标：${parsed.repo}`, cls: 'form-hint is-ok' };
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
    const repoPreview = describeRepoPreview(draft.repo);
    dom.modalTitle.textContent = isEdit ? `编辑托管项目 · ${draft.repo}` : '新增托管 Git 项目';
    dom.modalBody.innerHTML = `
      <div class="form-grid">
        <div class="form-field is-full">
          <label class="form-label" for="fld-proj-repo">GitHub 仓库地址或坐标</label>
          <input id="fld-proj-repo" class="input mono" type="text" autocomplete="off" spellcheck="false" placeholder="例如 owner/repo 或 git@github.com:muidea/magicDataHub.git" value="${escapeHtml(draft.repo)}" data-draft="project.repo" ${isEdit ? 'disabled' : ''}>
          ${
            isEdit
              ? '<div class="form-hint">托管坐标创建后不可修改</div>'
              : `<div id="fld-proj-repo-preview" class="${repoPreview.cls}">${escapeHtml(repoPreview.text)}</div>`
          }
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
          <label class="form-label" for="fld-proj-fork">Fork PR 策略</label>
          <select id="fld-proj-fork" class="select" data-draft="project.fork_pr_policy">
            <option value="skip" ${draft.fork_pr_policy === 'skip' ? 'selected' : ''}>skip</option>
            <option value="require_manual" ${draft.fork_pr_policy === 'require_manual' ? 'selected' : ''}>require_manual</option>
            <option value="allow_no_secrets" ${draft.fork_pr_policy === 'allow_no_secrets' ? 'selected' : ''}>allow_no_secrets</option>
          </select>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-proj-wf">Workflow 白名单</label>
          <input id="fld-proj-wf" class="input mono" type="text" value="${escapeHtml(draft.workflowsText)}" data-draft="project.workflowsText">
        </div>
        <div class="form-field is-full">
          <div class="action-group">
            <label class="checkbox-row"><input type="checkbox" ${draft.enabled ? 'checked' : ''} data-draft-check="project.enabled"> 立即启用</label>
            <label class="checkbox-row"><input type="checkbox" ${draft.poll_prs ? 'checked' : ''} data-draft-check="project.poll_prs"> 轮询 PR</label>
            <label class="checkbox-row"><input type="checkbox" ${draft.cancel_in_progress ? 'checked' : ''} data-draft-check="project.cancel_in_progress"> 并发抢占取消</label>
          </div>
        </div>
        <div class="form-field is-full">
          <label class="form-label" for="fld-proj-secrets">Secrets 引用（仅允许 KEY=env:HOST_VAR）</label>
          <textarea id="fld-proj-secrets" class="textarea mono" rows="3" data-draft="project.secretRefsText">${escapeHtml(draft.secretRefsText)}</textarea>
        </div>
        <div class="form-field is-full">
          <label class="form-label" for="fld-proj-vars">Vars 变量（每行 KEY=VALUE）</label>
          <textarea id="fld-proj-vars" class="textarea mono" rows="2" data-draft="project.varsText">${escapeHtml(draft.varsText)}</textarea>
        </div>
        <div class="form-field is-full">
          <label class="form-label" for="fld-proj-envs">受保护环境 Environments（可选 JSON，支持 require_approval / vars / env: secrets）</label>
          <textarea id="fld-proj-envs" class="textarea mono" rows="3" placeholder='{"production":{"require_approval":true,"vars":{"RING":"prod"},"secrets":{"KEY":"env:PROD_KEY"}}}' data-draft="project.environmentsText">${escapeHtml(draft.environmentsText)}</textarea>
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
    dom.modalTitle.textContent = '定点补跑 / 手动触发';
    dom.modalBody.innerHTML = `
      <div class="form-grid">
        <div class="form-field is-full">
          <label class="form-label" for="fld-trig-repo">目标仓库</label>
          <select id="fld-trig-repo" class="select mono" data-draft="trigger.repo">
            ${repos.map((rp) => `<option value="${escapeHtml(rp)}" ${draft.repo === rp ? 'selected' : ''}>${escapeHtml(rp)}</option>`).join('')}
          </select>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-kind">目标类型</label>
          <select id="fld-trig-kind" class="select" data-draft="trigger.target_kind">
            <option value="branch" ${draft.target_kind === 'branch' ? 'selected' : ''}>Branch</option>
            <option value="pr" ${draft.target_kind === 'pr' ? 'selected' : ''}>PR</option>
            <option value="tag" ${draft.target_kind === 'tag' ? 'selected' : ''}>Tag</option>
            <option value="sha" ${draft.target_kind === 'sha' ? 'selected' : ''}>SHA</option>
          </select>
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-val">目标值</label>
          <input id="fld-trig-val" class="input mono" type="text" value="${escapeHtml(draft.target_value)}" data-draft="trigger.target_value">
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-wf">Workflow 文件（可选）</label>
          <input id="fld-trig-wf" class="input mono" type="text" value="${escapeHtml(draft.workflow)}" data-draft="trigger.workflow">
        </div>
        <div class="form-field">
          <label class="form-label" for="fld-trig-job">Job ID（可选）</label>
          <input id="fld-trig-job" class="input mono" type="text" value="${escapeHtml(draft.job)}" data-draft="trigger.job">
        </div>
        <div class="form-field is-full">
          <label class="form-label" for="fld-trig-matrix">Matrix 过滤（可选，如 os=ubuntu-latest）</label>
          <input id="fld-trig-matrix" class="input mono" type="text" value="${escapeHtml(draft.matrixText)}" data-draft="trigger.matrixText">
        </div>
        <div class="form-field is-full">
          <label class="checkbox-row"><input type="checkbox" ${draft.report_status ? 'checked' : ''} data-draft-check="trigger.report_status"> 回写 GitHub Commit Status</label>
        </div>
        <div class="form-field is-full"><div class="form-error">${escapeHtml(draft.errors.join('；'))}</div></div>
      </div>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-primary" data-action="submit-trigger">派发执行</button>';
    return;
  }

  if (kind === 'delete-project') {
    const repo = state.modal.payload.repo;
    dom.modalTitle.textContent = '确认下线托管项目';
    dom.modalBody.innerHTML = `
      <p>确认下线项目 <code class="mono">${escapeHtml(repo)}</code>？</p>
      <label class="checkbox-row"><input type="checkbox" ${dState.confirmPurgeBareRepo ? 'checked' : ''} data-draft-check="confirmPurgeBareRepo"> 同时删除本地裸库目录与游标</label>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-danger-solid" data-action="confirm-delete-project">确认删除</button>';
    return;
  }

  if (kind === 'prune-storage') {
    dom.modalTitle.textContent = '确认修剪本地缓存与孤儿裸库';
    dom.modalBody.innerHTML = '<p>将清理已过期或冗余本地 Cache 并回收孤儿裸库目录。</p>';
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">取消</button>' +
      '<button type="button" class="btn btn-danger-solid" data-action="confirm-prune-storage">确认清理</button>';
    return;
  }

  if (kind === 'github-pat') {
    const draft = dState.githubPat;
    const pat = state.githubPat;
    const busy = draft.testing || draft.saving;
    const curPreview = pat?.configured
      ? `${pat.masked_preview || '已配置'}`
      : '尚未配置';
    dom.modalTitle.textContent = '配置 GitHub Personal Access Token';
    dom.modalBody.innerHTML = `
      <div class="pat-notice">当前状态：${patSourceBadge(pat?.source || 'none')} <span class="mono">${escapeHtml(curPreview)}</span></div>
      <div class="form-field">
        <label class="form-label" for="fld-github-pat">GitHub Personal Access Token</label>
        <input id="fld-github-pat" class="input mono" type="password" autocomplete="off" spellcheck="false" value="${escapeHtml(draft.token)}" data-draft="githubPat.token" placeholder="输入 ghp_... 或 github_pat_...（仅提交写入，绝不回显明文）" ${busy ? 'disabled' : ''}>
        <div class="form-hint">建议授予 repo（私有仓库拉取/提交状态）权限；保存后立即对轮询、裸库拉取、日志脱敏与诊断巡检生效。</div>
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

  if (kind === 'export-toml') {
    dom.modalTitle.textContent = '导出 takeover.toml 片段';
    dom.modalBody.innerHTML = `<pre class="code-block" id="toml-export-pre">${escapeHtml(state.modal.tomlText)}</pre>`;
    dom.modalFooter.innerHTML =
      '<button type="button" class="btn" data-action="close-modal">关闭</button>' +
      '<button type="button" class="btn btn-primary" data-action="copy-toml">复制</button>';
  }
}

async function refreshAll() {
  try {
    const ping = await api.ping();
    state.mode = ping.mode || 'readonly';
    state.readonlyEnforced = Boolean(ping.readonly_enforced);
    const [runs, approvals] = await Promise.all([
      api.listRuns({ limit: 50 }),
      api.listApprovals().catch(() => []),
    ]);
    state.runs = runs || [];
    state.approvals = approvals || [];

    if (isWritable()) {
      const [ov, projs, storage, runnerCfg, githubPat] = await Promise.all([
        api.overview().catch(() => null),
        api.listProjects().catch(() => []),
        api.getStorage().catch(() => ({ caches: [], artifacts: [], orphan_repos: [] })),
        api.getRunnerConfig().catch(() => null),
        api.getGithubPat().catch(() => null),
      ]);
      state.overview = ov;
      state.projects = projs || [];
      state.storage = storage || { caches: [], artifacts: [], orphan_repos: [] };
      state.runnerConfig = runnerCfg;
      state.githubPat = githubPat;
    } else {
      state.overview = null;
      state.githubPat = null;
      state.patLastTest = null;
    }
  } catch (_err) {
    state.mode = 'offline';
  }
  renderMainView();
}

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

document.addEventListener('input', (ev) => {
  const el = ev.target;
  if (el.dataset.filter) {
    state.filters[el.dataset.filter] = el.value;
    renderMainView();
    return;
  }
  if (el.dataset.draft) {
    updateDraftField(el.dataset.draft, el.value);
    if (el.dataset.draft === 'project.repo') {
      const previewEl = document.getElementById('fld-proj-repo-preview');
      if (previewEl) {
        const preview = describeRepoPreview(el.value);
        previewEl.textContent = preview.text;
        previewEl.className = preview.cls;
      }
    }
  }
});

document.addEventListener('change', (ev) => {
  const el = ev.target;
  if (el.dataset.filter) {
    state.filters[el.dataset.filter] = el.value;
    renderMainView();
  } else if (el.dataset.draft) {
    updateDraftField(el.dataset.draft, el.value);
  } else if (el.dataset.draftCheck) {
    updateDraftField(el.dataset.draftCheck, el.checked);
  } else if (el.dataset.action === 'toggle-follow-logs') {
    state.drawer.followLogs = el.checked;
  }
});

document.addEventListener('click', async (ev) => {
  const el = ev.target.closest('[data-action]');
  if (!el) return;
  const action = el.dataset.action;

  switch (action) {
    case 'switch-tab':
      state.tab = el.dataset.tab;
      dom.mainScroll.scrollTop = 0;
      renderMainView();
      break;
    case 'switch-storage-subtab':
      state.storageSubtab = el.dataset.subtab;
      renderMainView();
      break;
    case 'refresh-data':
      await refreshAll();
      break;
    case 'open-auth-modal':
      openModal('auth', null, el);
      break;
    case 'submit-login': {
      const dState = state.draftStore.getState();
      try {
        await api.login(dState.authToken);
        closeModal();
        toast('管理会话已解锁');
        await refreshAll();
      } catch (err) {
        dState.authError = err.message;
        renderModalContent();
      }
      break;
    }
    case 'logout-admin':
      await api.logout().catch(() => {});
      closeModal();
      toast('已锁定为只读态');
      await refreshAll();
      break;
    case 'open-run-drawer':
      if (ev.target.closest('[data-stop-row-click="true"]')) return;
      await openDrawer(el.dataset.runId, el);
      break;
    case 'select-drawer-job':
      state.drawer.selectedJobId = el.dataset.jobId;
      renderDrawerContent();
      connectJobSse(state.drawer.runId, state.drawer.selectedJobId);
      break;
    case 'close-drawer':
      closeDrawer();
      break;
    case 'open-project-modal':
      if (isWritable()) openModal('project', { repo: el.dataset.repo || null }, el);
      break;
    case 'submit-project': {
      const draft = state.draftStore.getState().project;
      const res = validateProjectDraft(draft);
      if (!res.valid) {
        draft.errors = res.errors;
        renderModalContent();
        return;
      }
      try {
        if (draft.mode === 'edit') {
          await api.updateProject(draft.repo, res.payload);
        } else {
          await api.createProject(res.payload);
        }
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
      if (!isWritable()) return;
      try {
        await api.pollNow(el.dataset.repo);
        toast(`已触发立即轮询：${el.dataset.repo}`);
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'maintain-repo':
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
    case 'confirm-delete-project':
      try {
        await api.deleteProject(state.modal.payload.repo, state.draftStore.getState().confirmPurgeBareRepo);
        closeModal();
        toast('已下线托管项目');
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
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
      if (pre && navigator.clipboard?.writeText) {
        navigator.clipboard.writeText(pre.textContent).then(
          () => toast('已复制 TOML'),
          () => toast('复制失败，请手动复制', true)
        );
      }
      break;
    }
    case 'open-trigger-modal':
      if (isWritable()) openModal('trigger', { repo: el.dataset.repo || null }, el);
      break;
    case 'submit-trigger': {
      const draft = state.draftStore.getState().trigger;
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
      } catch (err) {
        draft.errors = [err.message];
        renderModalContent();
      }
      break;
    }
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
    case 'approve-job':
      if (!isWritable()) return;
      try {
        await api.approveJob(el.dataset.jobId, 'Approved via Web Console');
        toast(`已批准放行 Job：${el.dataset.jobId}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'reject-job':
      if (!isWritable()) return;
      try {
        await api.rejectJob(el.dataset.jobId, 'Rejected via Web Console');
        toast(`已拒绝 Job：${el.dataset.jobId}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
    case 'open-prune-modal':
      if (isWritable()) openModal('prune-storage', null, el);
      break;
    case 'confirm-prune-storage':
      try {
        const res = await api.pruneStorage({ scope: 'all', purge_orphans: true });
        closeModal();
        toast(`清理完成，释放 ${formatBytes(res.freed_bytes || 0)}`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
      break;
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
    case 'submit-github-pat': {
      const draft = state.draftStore.getState().githubPat;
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
      break;
    }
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
        if (state.modal.open && state.modal.kind === 'clear-pat') {
          renderModalContent();
        }
      }
      break;
    case 'run-doctor':
      if (!isWritable() || state.doctorRunning) return;
      state.doctorRunning = true;
      renderMainView();
      try {
        state.doctorChecks = await api.runDoctor();
        toast('环境巡检完成');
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
  if (ev.key !== 'Escape') return;
  if (state.modal.open) closeModal();
  else if (state.drawer.open) closeDrawer();
});

refreshAll();
