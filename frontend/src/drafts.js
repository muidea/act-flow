/* ActFlow Web Management Console — Form Drafts, Validation & Reset State Machine
 * Enforces env:HOST_ENV_NAME secret reference syntax (zero plaintext secrets),
 * blocks dangerous/reserved global runtime env vars, and guarantees complete draft reset.
 */

export const REPO_RE = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
export const ENV_REF_RE = /^env:[A-Za-z_][A-Za-z0-9_]*$/;
export const UPPER_ENV_KEY_RE = /^[A-Z_][A-Z0-9_]*$/;
export const VALID_FORK_POLICIES = Object.freeze(['skip', 'require_manual', 'allow_no_secrets']);

export const BLOCKED_ENV_KEYS = Object.freeze([
  'LD_PRELOAD',
  'LD_LIBRARY_PATH',
  'DYLD_INSERT_LIBRARIES',
  'DYLD_LIBRARY_PATH',
  'BASH_ENV',
  'ENV',
  'NODE_OPTIONS',
]);

export const RESERVED_ENV_KEYS = Object.freeze([
  'ACTIONS_RUNTIME_TOKEN',
  'ACTIONS_RUNTIME_URL',
  'ACTIONS_RESULTS_URL',
  'ACTIONS_CACHE_URL',
  'ACTIONS_CACHE_SERVICE_V2',
]);

const SENSITIVE_ENV_RE = /TOKEN|PASSWORD|SECRET|KEY/i;

export function isSensitiveEnvName(key) {
  return SENSITIVE_ENV_RE.test(String(key || '').trim());
}

export function isReservedEnvKey(key) {
  const upper = String(key || '').trim().toUpperCase();
  return (
    RESERVED_ENV_KEYS.includes(upper) ||
    upper.startsWith('GITHUB_') ||
    upper.startsWith('RUNNER_')
  );
}

export function isBlockedEnvKey(key) {
  const upper = String(key || '').trim().toUpperCase();
  return (
    BLOCKED_ENV_KEYS.includes(upper) ||
    upper.startsWith('LD_') ||
    upper.startsWith('DYLD_')
  );
}

export function checkGlobalEnvKeyWarning(rawKey) {
  const key = String(rawKey || '').trim();
  if (!key) return null;
  if (isBlockedEnvKey(key)) {
    return { level: 'error', message: `安全策略禁止设置危险环境变量：${key}` };
  }
  if (isReservedEnvKey(key)) {
    return { level: 'error', message: `安全策略禁止覆盖内置保留环境变量：${key}` };
  }
  if (!UPPER_ENV_KEY_RE.test(key)) {
    return { level: 'error', message: '变量名仅支持 [A-Z_][A-Z0-9_]*（大写字母、数字与下划线）' };
  }
  if (isSensitiveEnvName(key)) {
    return {
      level: 'warn',
      message: '键名含敏感词（TOKEN/PASSWORD/SECRET/KEY），建议改用「托管 Secrets 池」以防止明文落入日志',
    };
  }
  return null;
}

function isValidRepoSegment(seg) {
  return Boolean(seg) && seg !== '.' && seg !== '..' && /^[A-Za-z0-9_.-]+$/.test(seg);
}

/**
 * Normalize plain `owner/repo[.git]`, SCP SSH `git@github.com:owner/repo.git`,
 * `ssh://`, `https://`, `http://`, `git://`, or `github.com/owner/repo[.git]`
 * into canonical `owner/repo`.
 */
export function normalizeRepoInput(raw) {
  const trimmed = String(raw || '').trim();
  if (!trimmed) {
    return { ok: false, error: '请输入仓库地址或 owner/repo 坐标' };
  }

  const checkGithubHost = (host) => {
    const h = String(host || '').toLowerCase();
    if (h !== 'github.com' && h !== 'www.github.com') {
      return { ok: false, error: `仅支持 GitHub 仓库地址（github.com），不支持主机 '${host}'` };
    }
    return null;
  };

  const lower = trimmed.toLowerCase();
  let rawPath = trimmed;
  const scheme = ['https://', 'http://', 'ssh://', 'git://'].find((p) => lower.startsWith(p));
  if (scheme) {
    const rest = trimmed.slice(scheme.length);
    const slashIdx = rest.indexOf('/');
    if (slashIdx < 0) {
      return { ok: false, error: `仓库地址 '${trimmed}' 缺少 owner/repo 路径` };
    }
    const authority = rest.slice(0, slashIdx);
    const atIdx = authority.lastIndexOf('@');
    const hostPort = atIdx >= 0 ? authority.slice(atIdx + 1) : authority;
    const colonIdx = hostPort.indexOf(':');
    const host = colonIdx >= 0 ? hostPort.slice(0, colonIdx) : hostPort;
    const hostErr = checkGithubHost(host);
    if (hostErr) return hostErr;
    rawPath = rest.slice(slashIdx + 1);
  } else if (!trimmed.includes('://')) {
    const scpMatch = /^([A-Za-z0-9._-]+)@([^/:]+):(.*)$/.exec(trimmed);
    if (scpMatch) {
      const hostErr = checkGithubHost(scpMatch[2]);
      if (hostErr) return hostErr;
      rawPath = scpMatch[3];
    } else if (lower.startsWith('github.com/')) {
      rawPath = trimmed.slice('github.com/'.length);
    } else if (lower.startsWith('www.github.com/')) {
      rawPath = trimmed.slice('www.github.com/'.length);
    }
  }

  const stripped = (rawPath.startsWith('/') ? rawPath.slice(1) : rawPath).replace(/\/+$/, '');
  const parts = stripped.split('/');
  if (parts.length !== 2) {
    return {
      ok: false,
      error: '仓库地址必须可解析为 owner/repo（支持 git@github.com:owner/repo.git 或 https://github.com/owner/repo.git）',
    };
  }
  const owner = parts[0];
  let name = parts[1];
  if (name.length >= 4 && name.slice(-4).toLowerCase() === '.git') {
    name = name.slice(0, -4);
  }
  if (!isValidRepoSegment(owner) || !isValidRepoSegment(name)) {
    return {
      ok: false,
      error: '仓库坐标中的 owner 与 repo 仅允许字母、数字、下划线、点与连字符（且不能为 . 或 ..）',
    };
  }
  const repo = `${owner}/${name}`;
  return { ok: true, repo, transformed: repo !== trimmed };
}

export function parseCsvList(raw) {
  return String(raw || '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
}

export function parseKvLines(raw) {
  const map = {};
  const errors = [];
  const lines = String(raw || '').split(/\r?\n/);
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i].trim();
    if (!line || line.startsWith('#')) continue;
    const idx = line.indexOf('=');
    if (idx <= 0) {
      errors.push(`第 ${i + 1} 行格式应为 KEY=VALUE`);
      continue;
    }
    const key = line.slice(0, idx).trim();
    const val = line.slice(idx + 1).trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) {
      errors.push(`第 ${i + 1} 行键名 "${key}" 不合法`);
      continue;
    }
    map[key] = val;
  }
  return { map, errors };
}

export function formatKvLines(map) {
  if (!map || typeof map !== 'object') return '';
  return Object.entries(map)
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
}

export function kvMapToList(map) {
  return Object.entries(map || {}).map(([key, value]) => ({
    key,
    value: String(value == null ? '' : value),
  }));
}

export function kvListToMap(list, label, opts = {}) {
  const map = {};
  const errors = [];
  const requireEnvPrefix = Boolean(opts.requireEnvPrefix);
  for (let i = 0; i < (list || []).length; i += 1) {
    const row = list[i] || {};
    const key = String(row.key || '').trim();
    const val = String(row.value || '').trim();
    if (!key && !val) continue;
    if (!key) {
      errors.push(`${label} 第 ${i + 1} 行键名不能为空`);
      continue;
    }
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) {
      errors.push(`${label} 键名 "${key}" 不合法`);
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(map, key)) {
      errors.push(`${label} 键名重复：${key}`);
      continue;
    }
    if (requireEnvPrefix && !ENV_REF_RE.test(val)) {
      errors.push(`安全红线：${label} "${key}" 仅允许 env:HOST_ENV_NAME 引用格式，严禁填写明文密钥`);
      continue;
    }
    map[key] = val;
  }
  return { map, errors };
}

export function formatEnvironmentsJson(envs) {
  if (!envs || typeof envs !== 'object' || Object.keys(envs).length === 0) return '';
  return JSON.stringify(envs, null, 2);
}

export function environmentsMapToList(envs) {
  return Object.entries(envs || {}).map(([name, cfg]) => ({
    name,
    require_approval: Boolean(cfg && cfg.require_approval),
    varsText: formatKvLines((cfg && cfg.vars) || {}),
    secretRefsText: formatKvLines((cfg && cfg.secrets) || {}),
  }));
}

export function environmentsListToMap(list) {
  const map = {};
  const errors = [];
  for (let i = 0; i < (list || []).length; i += 1) {
    const item = list[i] || {};
    const name = String(item.name || '').trim();
    if (!name) {
      errors.push(`环境 #${i + 1} 名称不能为空`);
      continue;
    }
    if (!/^[A-Za-z0-9_.-]+$/.test(name)) {
      errors.push(`环境名 "${name}" 不合法`);
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(map, name)) {
      errors.push(`环境名称重复：${name}`);
      continue;
    }
    const varsRes = parseKvLines(item.varsText);
    const secRes = parseKvLines(item.secretRefsText);
    varsRes.errors.forEach((e) => errors.push(`环境 "${name}" Vars：${e}`));
    secRes.errors.forEach((e) => errors.push(`环境 "${name}" Secrets：${e}`));
    const cleanSecrets = {};
    for (const [sk, sv] of Object.entries(secRes.map)) {
      if (!ENV_REF_RE.test(sv)) {
        errors.push(`安全红线：环境 "${name}" 的 Secret "${sk}" 仅允许 env:HOST_ENV_NAME 引用格式`);
      } else {
        cleanSecrets[sk] = sv;
      }
    }
    map[name] = {
      require_approval: Boolean(item.require_approval),
      vars: varsRes.map,
      secrets: cleanSecrets,
    };
  }
  return { map, errors };
}

export function createProjectDraft(existing) {
  if (!existing) {
    return {
      mode: 'create',
      repo: '',
      enabled: true,
      branchesText: 'main, master',
      tagsText: 'v*',
      poll_prs: true,
      fork_pr_policy: 'skip',
      workflowsText: '',
      cancel_in_progress: true,
      kvEditorMode: 'visual',
      secretRefsList: [],
      varsList: [],
      secretRefsText: '',
      varsText: '',
      envEditorMode: 'visual',
      environmentsList: [],
      environmentsText: '',
      config_version: 0,
      dirty: false,
      errors: [],
    };
  }
  const envsMap = existing.environments || {};
  return {
    mode: 'edit',
    repo: existing.repo,
    enabled: Boolean(existing.enabled),
    branchesText: (existing.branches || []).join(', '),
    tagsText: (existing.tags || []).join(', '),
    poll_prs: Boolean(existing.poll_prs),
    fork_pr_policy: existing.fork_pr_policy || 'skip',
    workflowsText: (existing.workflows || []).join(', '),
    cancel_in_progress: Boolean(existing.cancel_in_progress),
    kvEditorMode: 'visual',
    secretRefsList: kvMapToList(existing.secret_refs || {}),
    varsList: kvMapToList(existing.vars || {}),
    secretRefsText: formatKvLines(existing.secret_refs || {}),
    varsText: formatKvLines(existing.vars || {}),
    envEditorMode: 'visual',
    environmentsList: environmentsMapToList(envsMap),
    environmentsText: formatEnvironmentsJson(envsMap),
    config_version: Number(existing.config_version || 1),
    dirty: false,
    errors: [],
  };
}

export function validateProjectDraft(draft) {
  const errors = [];
  const repoParsed = normalizeRepoInput(draft.repo);
  if (!repoParsed.ok) {
    errors.push(repoParsed.error);
  }
  const repo = repoParsed.ok ? repoParsed.repo : String(draft.repo || '').trim();

  const branches = parseCsvList(draft.branchesText);
  const tags = parseCsvList(draft.tagsText);
  if (branches.length === 0 && tags.length === 0 && !draft.poll_prs) {
    errors.push('至少启用一种触发监听（分支、Tag 或 Open PR）');
  }

  if (!VALID_FORK_POLICIES.includes(draft.fork_pr_policy)) {
    errors.push('非法的 Fork PR 安全策略');
  }

  let secretRefsMap = {};
  let varsMap = {};
  if (draft.kvEditorMode === 'text') {
    const secretParsed = parseKvLines(draft.secretRefsText);
    for (const err of secretParsed.errors) errors.push(`Secrets 引用：${err}`);
    for (const [k, v] of Object.entries(secretParsed.map)) {
      if (!ENV_REF_RE.test(v)) {
        errors.push(`安全红线：Secret "${k}" 仅允许 env:HOST_ENV_NAME 引用格式，严禁填写明文密钥`);
      }
    }
    secretRefsMap = secretParsed.map;

    const varsParsed = parseKvLines(draft.varsText);
    for (const err of varsParsed.errors) errors.push(`Vars 变量：${err}`);
    varsMap = varsParsed.map;
  } else {
    const secListRes = kvListToMap(draft.secretRefsList, 'Secrets 引用', { requireEnvPrefix: true });
    secListRes.errors.forEach((e) => errors.push(e));
    secretRefsMap = secListRes.map;

    const varListRes = kvListToMap(draft.varsList, 'Vars 变量', { requireEnvPrefix: false });
    varListRes.errors.forEach((e) => errors.push(e));
    varsMap = varListRes.map;
  }

  let environments = {};
  if (draft.envEditorMode === 'json') {
    const rawEnvs = String(draft.environmentsText || '').trim();
    if (rawEnvs) {
      try {
        const parsed = JSON.parse(rawEnvs);
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          errors.push('受保护环境配置必须为 JSON 对象（例如 {"production":{"require_approval":true}}）');
        } else {
          for (const [envName, cfg] of Object.entries(parsed)) {
            if (!/^[A-Za-z0-9_.-]+$/.test(envName)) {
              errors.push(`环境名 "${envName}" 不合法`);
              continue;
            }
            if (!cfg || typeof cfg !== 'object' || Array.isArray(cfg)) {
              errors.push(`环境 "${envName}" 配置必须为对象`);
              continue;
            }
            const envVars = {};
            for (const [vk, vv] of Object.entries(cfg.vars || {})) {
              envVars[vk] = String(vv);
            }
            const envSecrets = {};
            for (const [sk, sv] of Object.entries(cfg.secrets || {})) {
              const svStr = String(sv);
              if (!ENV_REF_RE.test(svStr)) {
                errors.push(
                  `安全红线：环境 "${envName}" 的 Secret "${sk}" 仅允许 env:HOST_ENV_NAME 引用格式`
                );
              } else {
                envSecrets[sk] = svStr;
              }
            }
            environments[envName] = {
              require_approval: Boolean(cfg.require_approval),
              vars: envVars,
              secrets: envSecrets,
            };
          }
        }
      } catch (e) {
        errors.push(`受保护环境 JSON 语法错误：${e.message}`);
      }
    }
  } else {
    const envRes = environmentsListToMap(draft.environmentsList);
    envRes.errors.forEach((e) => errors.push(e));
    environments = envRes.map;
  }

  return {
    valid: errors.length === 0,
    errors,
    payload: {
      repo,
      enabled: Boolean(draft.enabled),
      branches,
      tags,
      poll_prs: Boolean(draft.poll_prs),
      fork_pr_policy: draft.fork_pr_policy,
      workflows: parseCsvList(draft.workflowsText),
      cancel_in_progress: Boolean(draft.cancel_in_progress),
      secret_refs: secretRefsMap,
      vars: varsMap,
      environments,
      config_version: Number(draft.config_version || 0),
    },
  };
}

export function createTriggerDraft(preset) {
  const p = typeof preset === 'string' ? { repo: preset } : preset || {};
  return {
    repo: p.repo || '',
    target_kind: p.target_kind || 'branch',
    target_value: p.target_value || 'main',
    workflow: p.workflow || '',
    job: p.job || '',
    matrixText: p.matrixText || '',
    inputs: { ...(p.inputs || {}) },
    report_status: p.report_status !== undefined ? Boolean(p.report_status) : false,
    dirty: false,
    errors: [],
  };
}

export function validateTriggerDraft(draft) {
  const errors = [];
  const repoParsed = normalizeRepoInput(draft.repo);
  if (!repoParsed.ok) {
    errors.push(repoParsed.error);
  }
  const repo = repoParsed.ok ? repoParsed.repo : String(draft.repo || '').trim();
  const targetValue = String(draft.target_value || '').trim();
  if (!targetValue) {
    errors.push('目标值不能为空');
  }
  if (draft.target_kind === 'pr' && !/^\d+$/.test(targetValue)) {
    errors.push('PR 编号必须为正整数');
  }
  if (draft.target_kind === 'sha' && !/^[0-9a-fA-F]{7,40}$/.test(targetValue)) {
    errors.push('Commit SHA 需为 7–40 位十六进制字符串');
  }
  const matrix = {};
  for (const pair of parseCsvList(draft.matrixText)) {
    const idx = pair.indexOf('=');
    if (idx <= 0) {
      errors.push(`Matrix 项 "${pair}" 格式应为 key=value`);
    } else {
      matrix[pair.slice(0, idx).trim()] = pair.slice(idx + 1).trim();
    }
  }
  const inputs = {};
  for (const [k, v] of Object.entries(draft.inputs || {})) {
    if (v !== undefined && v !== null) inputs[k] = String(v);
  }

  return {
    valid: errors.length === 0,
    errors,
    payload: {
      repo,
      target_kind: draft.target_kind,
      target_value: targetValue,
      workflow: String(draft.workflow || '').trim() || null,
      job: String(draft.job || '').trim() || null,
      matrix,
      inputs,
      report_status: Boolean(draft.report_status),
    },
  };
}

export function createApprovalDraft(approval, action) {
  return {
    job_run_id: approval?.job_run_id || '',
    action: action === 'reject' ? 'reject' : 'approve',
    environment_name: approval?.environment_name || '',
    repo: approval?.repo || '',
    workflow_name: approval?.workflow_name || '',
    job_display_name: approval?.job_display_name || '',
    note: '',
    submitting: false,
    errors: [],
  };
}

export function createPruneDraft() {
  return {
    scope: 'expired',
    repo: 'all',
    max_age_days: '14',
    purge_orphans: true,
    prune_logs: false,
    submitting: false,
    errors: [],
  };
}

export function createGithubPatDraft() {
  return {
    token: '',
    verifyBeforeSave: true,
    testing: false,
    saving: false,
    testResult: null,
    dirty: false,
    errors: [],
  };
}

export function validateGithubPatDraft(draft) {
  const errors = [];
  const token = String(draft?.token || '').trim();
  if (!token) {
    errors.push('请输入 GitHub Personal Access Token');
  } else if (/[\s\x00-\x1f\x7f]/.test(token)) {
    errors.push('GitHub PAT 不能包含空白或控制字符');
  }
  return {
    valid: errors.length === 0,
    errors,
    payload: {
      token,
      verify: Boolean(draft?.verifyBeforeSave),
    },
  };
}

export function createHostSecretDraft(existing, presetMode) {
  const key = (existing && existing.key) || '';
  const mode =
    presetMode || (existing && existing.source === 'missing' ? 'fill' : existing ? 'edit' : 'create');
  return {
    mode,
    isKeyLocked: mode === 'fill' || mode === 'edit',
    key,
    value: '',
    description: (existing && existing.source !== 'missing' && existing.description) || '',
    saving: false,
    errors: [],
  };
}

export function validateHostSecretDraft(draft) {
  const errors = [];
  const key = String(draft?.key || '').trim();
  const value = String(draft?.value || '');
  const description = String(draft?.description || '').trim();
  if (!key) {
    errors.push('宿主机 Secret 键名不能为空');
  } else if (!UPPER_ENV_KEY_RE.test(key)) {
    errors.push('键名仅支持 [A-Z_][A-Z0-9_]*（全大写字母、数字、下划线）');
  }
  if (!value) {
    errors.push('请输入 Secret 密文值');
  } else if (/[\s\x00-\x1f\x7f]/.test(value)) {
    errors.push('Secret 值不能包含空白或控制字符');
  }
  return {
    valid: errors.length === 0,
    errors,
    payload: { key, value, description },
  };
}

export function createGlobalEnvDraft(existing) {
  return existing
    ? {
        mode: 'edit',
        key: existing.key,
        value: existing.value || '',
        scope: existing.scope || 'all',
        description: existing.description || '',
        saving: false,
        errors: [],
      }
    : {
        mode: 'create',
        key: '',
        value: '',
        scope: 'all',
        description: '',
        saving: false,
        errors: [],
      };
}

export function validateGlobalEnvDraft(draft) {
  const errors = [];
  const key = String(draft?.key || '').trim();
  const value = String(draft?.value || '');
  const scope = String(draft?.scope || 'all');
  const description = String(draft?.description || '').trim();
  if (!key) {
    errors.push('环境变量名不能为空');
  } else if (isBlockedEnvKey(key)) {
    errors.push(`安全策略禁止设置危险环境变量：${key}`);
  } else if (isReservedEnvKey(key)) {
    errors.push(`安全策略禁止覆盖内置保留环境变量：${key}`);
  } else if (!UPPER_ENV_KEY_RE.test(key)) {
    errors.push('变量名仅支持 [A-Z_][A-Z0-9_]*（全大写字母、数字、下划线）');
  }
  if (!['all', 'host', 'docker'].includes(scope)) {
    errors.push('作用域仅支持 all / host / docker');
  }
  if (/[\r\n]/.test(value)) {
    errors.push('变量值不能包含换行符');
  }
  const warnings = isSensitiveEnvName(key)
    ? [`${key} 含敏感词命名，建议改用「托管 Secrets 池」`]
    : [];
  return {
    valid: errors.length === 0,
    errors,
    warnings,
    payload: { key, value, scope, description },
  };
}

export function createWebhookDraft(existing) {
  const opts = (existing && existing.options) || {};
  return existing
    ? {
        mode: 'edit',
        isIdLocked: true,
        id: existing.id || '',
        enabled: existing.enabled !== false,
        adapter: existing.adapter || 'taskflow_draft',
        url: existing.url || '',
        reposText: (existing.repos || []).join(', '),
        eventsText: (existing.events || ['run.failed']).join(', '),
        token_env: existing.token_env || '',
        token_value: '',
        clear_token: false,
        hmac_secret_env: existing.hmac_secret_env || '',
        hmac_secret_value: '',
        clear_hmac_secret: false,
        timeout_secs: String(existing.timeout_secs || 10),
        max_attempts: String(existing.max_attempts || 5),
        default_workspace_id: opts.default_workspace_id || opts.workspace_hint || '',
        dispatch_immediately: String(opts.dispatch_immediately || 'false').toLowerCase() === 'true',
        auto_resolve_on_decision: String(opts.auto_resolve_on_decision || 'true').toLowerCase() !== 'false',
        saving: false,
        errors: [],
      }
    : {
        mode: 'create',
        isIdLocked: false,
        id: '',
        enabled: true,
        adapter: 'taskflow_draft',
        url: '',
        reposText: '',
        eventsText: 'run.failed',
        token_env: '',
        token_value: '',
        clear_token: false,
        hmac_secret_env: '',
        hmac_secret_value: '',
        clear_hmac_secret: false,
        timeout_secs: '10',
        max_attempts: '5',
        default_workspace_id: '',
        dispatch_immediately: false,
        auto_resolve_on_decision: true,
        saving: false,
        errors: [],
      };
}

export function validateWebhookDraft(draft) {
  const errors = [];
  const id = String(draft?.id || '').trim();
  if (!id || !/^[A-Za-z0-9._-]{1,64}$/.test(id)) {
    errors.push('Webhook ID 仅支持 1–64 位字母、数字、点、下划线或连字符');
  }
  const adapter = String(draft?.adapter || 'generic');
  if (!['generic', 'taskflow_draft', 'taskflow_todo'].includes(adapter)) {
    errors.push('适配器仅支持 generic / taskflow_draft / taskflow_todo');
  }
  const url = String(draft?.url || '').trim();
  if (!/^https?:\/\/\S+$/i.test(url)) {
    errors.push('目标 URL 必须以 http:// 或 https:// 开头且不含空白字符');
  }
  const validEvents = new Set([
    'run.succeeded',
    'run.failed',
    'run.cancelled',
    'job.waiting_approval',
    'job.approval_decided',
  ]);
  const events = parseCsvList(draft?.eventsText);
  if (!events.length) {
    errors.push('请至少订阅一个事件');
  } else {
    for (const ev of events) {
      if (!validEvents.has(ev)) {
        errors.push(`未知事件类型：${ev}`);
      }
    }
  }
  const repos = parseCsvList(draft?.reposText);
  const timeoutSecs = Number.parseInt(String(draft?.timeout_secs || '10'), 10);
  if (!Number.isFinite(timeoutSecs) || timeoutSecs < 1 || timeoutSecs > 120) {
    errors.push('超时时间须在 1–120 秒之间');
  }
  const maxAttempts = Number.parseInt(String(draft?.max_attempts || '5'), 10);
  if (!Number.isFinite(maxAttempts) || maxAttempts < 1 || maxAttempts > 20) {
    errors.push('最大重试次数须在 1–20 之间');
  }
  const tokenEnv = String(draft?.token_env || '').trim();
  if (tokenEnv && !/^(env:)?[A-Za-z_][A-Za-z0-9_]*$/.test(tokenEnv)) {
    errors.push('token_env 必须为合法环境变量名（KEY 或 env:KEY）');
  }
  const hmacEnv = String(draft?.hmac_secret_env || '').trim();
  if (hmacEnv && !/^(env:)?[A-Za-z_][A-Za-z0-9_]*$/.test(hmacEnv)) {
    errors.push('hmac_secret_env 必须为合法环境变量名（KEY 或 env:KEY）');
  }
  const options = {};
  const wsHint = String(draft?.default_workspace_id || '').trim();
  if (adapter === 'taskflow_draft') {
    options.dispatch_immediately = draft?.dispatch_immediately ? 'true' : 'false';
    if (wsHint) options.workspace_hint = wsHint;
  } else if (adapter === 'taskflow_todo') {
    options.auto_resolve_on_decision = draft?.auto_resolve_on_decision ? 'true' : 'false';
    if (wsHint) options.default_workspace_id = wsHint;
  }
  return {
    valid: errors.length === 0,
    errors,
    id,
    payload: {
      enabled: Boolean(draft?.enabled),
      adapter,
      url,
      repos,
      events,
      token_env: tokenEnv || null,
      token_value: String(draft?.token_value || '').trim() || null,
      clear_token: Boolean(draft?.clear_token),
      hmac_secret_env: hmacEnv || null,
      hmac_secret_value: String(draft?.hmac_secret_value || '').trim() || null,
      clear_hmac_secret: Boolean(draft?.clear_hmac_secret),
      timeout_secs: timeoutSecs,
      max_attempts: maxAttempts,
      options,
    },
  };
}

export function createRunnerRoutesDraft(labelsMap = {}, hostProfiles = {}) {
  const profileNames = Object.keys(hostProfiles || {});
  const defaultProfile = profileNames.includes('default') ? 'default' : profileNames[0] || 'default';
  const rows = Object.entries(labelsMap || {}).map(([label, route]) => ({
    label,
    backend: route?.backend || 'host',
    profile: route?.profile || defaultProfile,
    image: route?.image || '',
    skipped_as_success: route?.skipped_as_success !== undefined ? Boolean(route.skipped_as_success) : true,
  }));
  return {
    rows: rows.length
      ? rows
      : [{ label: 'ubuntu-latest', backend: 'host', profile: defaultProfile, image: '', skipped_as_success: true }],
    profileNames: profileNames.length ? profileNames : ['default'],
    saving: false,
    errors: [],
  };
}

export function validateRunnerRoutesDraft(draft, hostProfiles = {}) {
  const errors = [];
  const rows = Array.isArray(draft?.rows) ? draft.rows : [];
  if (!rows.length) {
    return { valid: false, errors: ['至少保留一条 runs-on 标签路由'], labels: {} };
  }
  const knownProfiles = Object.keys(hostProfiles || {});
  const labels = {};
  for (let i = 0; i < rows.length; i += 1) {
    const r = rows[i] || {};
    const lbl = String(r.label || '').trim();
    if (!lbl) {
      errors.push(`第 ${i + 1} 行标签名不能为空`);
      continue;
    }
    if (lbl.length > 128) {
      errors.push(`标签 "${lbl}" 长度不能超过 128`);
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(labels, lbl)) {
      errors.push(`标签 "${lbl}" 重复`);
      continue;
    }
    if (r.backend === 'host') {
      const prof = String(r.profile || '').trim();
      if (!prof) {
        errors.push(`标签 "${lbl}"：Host Profile 不能为空`);
      } else if (knownProfiles.length && !knownProfiles.includes(prof)) {
        errors.push(`标签 "${lbl}"：未知 Host Profile "${prof}"`);
      }
      labels[lbl] = { backend: 'host', profile: prof };
    } else if (r.backend === 'docker') {
      const img = String(r.image || '').trim();
      if (!img) {
        errors.push(`标签 "${lbl}"：Docker 镜像不能为空`);
      }
      labels[lbl] = { backend: 'docker', image: img };
    } else if (r.backend === 'skip') {
      labels[lbl] = { backend: 'skip', skipped_as_success: Boolean(r.skipped_as_success) };
    } else {
      errors.push(`标签 "${lbl}"：不支持的后端类型 "${r.backend}"`);
    }
  }
  return { valid: errors.length === 0, errors, labels };
}

export function createDraftStore() {
  let state = {
    project: null,
    trigger: null,
    approval: null,
    prune: null,
    githubPat: null,
    hostSecret: null,
    globalEnv: null,
    webhook: null,
    runnerRoute: null,
    authToken: '',
    authError: '',
    confirmPurgeBareRepo: false,
  };
  return {
    getState() {
      return state;
    },
    openProject(existing) {
      state.project = createProjectDraft(existing);
      return state.project;
    },
    openTrigger(preset) {
      state.trigger = createTriggerDraft(preset);
      return state.trigger;
    },
    openApproval(approval, action) {
      state.approval = createApprovalDraft(approval, action);
      return state.approval;
    },
    openPrune() {
      state.prune = createPruneDraft();
      return state.prune;
    },
    openGithubPat() {
      state.githubPat = createGithubPatDraft();
      return state.githubPat;
    },
    openHostSecret(existing, presetMode) {
      state.hostSecret = createHostSecretDraft(existing, presetMode);
      return state.hostSecret;
    },
    openGlobalEnv(existing) {
      state.globalEnv = createGlobalEnvDraft(existing);
      return state.globalEnv;
    },
    openWebhook(existing) {
      state.webhook = createWebhookDraft(existing);
      return state.webhook;
    },
    openRunnerRoutes(labelsMap, hostProfiles) {
      state.runnerRoute = createRunnerRoutesDraft(labelsMap, hostProfiles);
      return state.runnerRoute;
    },
    resetAll() {
      state = {
        project: null,
        trigger: null,
        approval: null,
        prune: null,
        githubPat: null,
        hostSecret: null,
        globalEnv: null,
        webhook: null,
        runnerRoute: null,
        authToken: '',
        authError: '',
        confirmPurgeBareRepo: false,
      };
    },
  };
}
