/* ActFlow Web Management Console — Form Drafts, Validation & Reset State Machine
 * Enforces env:HOST_ENV_NAME secret reference syntax (zero plaintext secrets)
 * and guarantees complete draft reset on modal close/cancel/submit.
 */

export const REPO_RE = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
export const ENV_REF_RE = /^env:[A-Za-z_][A-Za-z0-9_]*$/;
export const VALID_FORK_POLICIES = Object.freeze(['skip', 'require_manual', 'allow_no_secrets']);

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

export function formatEnvironmentsJson(envs) {
  if (!envs || typeof envs !== 'object' || Object.keys(envs).length === 0) return '';
  return JSON.stringify(envs, null, 2);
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
      secretRefsText: '',
      varsText: '',
      environmentsText: '',
      config_version: 0,
      dirty: false,
      errors: [],
    };
  }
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
    secretRefsText: formatKvLines(existing.secret_refs || {}),
    varsText: formatKvLines(existing.vars || {}),
    environmentsText: formatEnvironmentsJson(existing.environments || {}),
    config_version: Number(existing.config_version || 1),
    dirty: false,
    errors: [],
  };
}

export function validateProjectDraft(draft) {
  const errors = [];
  const repo = String(draft.repo || '').trim();
  if (!REPO_RE.test(repo)) {
    errors.push('仓库坐标必须符合 owner/repo 格式');
  }

  const branches = parseCsvList(draft.branchesText);
  const tags = parseCsvList(draft.tagsText);
  if (branches.length === 0 && tags.length === 0 && !draft.poll_prs) {
    errors.push('至少启用一种触发监听（分支、Tag 或 Open PR）');
  }

  if (!VALID_FORK_POLICIES.includes(draft.fork_pr_policy)) {
    errors.push('非法的 Fork PR 安全策略');
  }

  const secretParsed = parseKvLines(draft.secretRefsText);
  for (const err of secretParsed.errors) {
    errors.push(`Secrets 引用：${err}`);
  }
  for (const [k, v] of Object.entries(secretParsed.map)) {
    if (!ENV_REF_RE.test(v)) {
      errors.push(`安全红线：Secret "${k}" 仅允许 env:HOST_ENV_NAME 引用格式，严禁填写明文密钥`);
    }
  }

  const varsParsed = parseKvLines(draft.varsText);
  for (const err of varsParsed.errors) {
    errors.push(`Vars 变量：${err}`);
  }

  const environments = {};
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
      secret_refs: secretParsed.map,
      vars: varsParsed.map,
      environments,
      config_version: Number(draft.config_version || 0),
    },
  };
}

export function createTriggerDraft(repo) {
  return {
    repo: repo || '',
    target_kind: 'branch',
    target_value: 'main',
    workflow: '',
    job: '',
    matrixText: '',
    report_status: true,
    dirty: false,
    errors: [],
  };
}

export function validateTriggerDraft(draft) {
  const errors = [];
  const repo = String(draft.repo || '').trim();
  if (!REPO_RE.test(repo)) {
    errors.push('请选择有效的目标仓库');
  }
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
      report_status: Boolean(draft.report_status),
    },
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

export function createDraftStore() {
  let state = {
    project: null,
    trigger: null,
    githubPat: null,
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
    openTrigger(repo) {
      state.trigger = createTriggerDraft(repo);
      return state.trigger;
    },
    openGithubPat() {
      state.githubPat = createGithubPatDraft();
      return state.githubPat;
    },
    resetAll() {
      state = {
        project: null,
        trigger: null,
        githubPat: null,
        authToken: '',
        authError: '',
        confirmPurgeBareRepo: false,
      };
    },
  };
}
