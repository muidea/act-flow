import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  ApiError,
  JOB_STATUS_META,
  WORKFLOW_STATUS_META,
  apiRequest,
  buildRequestHeaders,
  detectLogSeverity,
  filterDrawerLogLines,
  formatBytes,
  formatClock,
  formatDurationMs,
  formatElapsedMs,
  getStatusMeta,
  isWarnOrErrorLog,
  logSeverityClass,
  selectDefaultDrawerJob,
  stripAnsi,
} from '../src/api.js';
import {
  BLOCKED_ENV_KEYS,
  checkGlobalEnvKeyWarning,
  createDraftStore,
  createGithubPatDraft,
  createGlobalEnvDraft,
  createHostSecretDraft,
  createProjectDraft,
  createRunnerRoutesDraft,
  createTriggerDraft,
  createWebhookDraft,
  environmentsListToMap,
  environmentsMapToList,
  kvListToMap,
  kvMapToList,
  normalizeRepoInput,
  validateGithubPatDraft,
  validateGlobalEnvDraft,
  validateHostSecretDraft,
  validateProjectDraft,
  validateRunnerRoutesDraft,
  validateTriggerDraft,
  validateWebhookDraft,
} from '../src/drafts.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendRoot = path.resolve(__dirname, '..');

// 1. Enum isomorphism: WorkflowRun 6 states & JobRun 8 states (Phase 2 adds WaitingApproval)
assert.deepEqual(Object.keys(WORKFLOW_STATUS_META), [
  'Queued',
  'Running',
  'Succeeded',
  'Failed',
  'Cancelled',
  'Skipped',
]);
assert.deepEqual(Object.keys(JOB_STATUS_META), [
  'Queued',
  'WaitingApproval',
  'Preparing',
  'Running',
  'Succeeded',
  'Failed',
  'Cancelled',
  'Skipped',
]);
assert.equal(getStatusMeta('workflow', 'UnknownState').cls, 'badge-unknown');
assert.equal(getStatusMeta('job', 'WaitingApproval').cls, 'badge-waiting-approval');
assert.equal(getStatusMeta('job', 'Preparing').cls, 'badge-preparing');
assert.equal(formatDurationMs(1000, 1500), '500ms');
assert.equal(formatDurationMs(0, 65000), '-');
assert.equal(formatDurationMs(1000, 66000), '1m 5s');
assert.match(formatClock(Date.now()), /^\d{2}:\d{2}:\d{2}$/);

// 2. Drafts validation & security invariants (visual + text/json modes, zero plaintext secret)
const badProj = createProjectDraft(null);
badProj.repo = 'example-org/demo';
badProj.kvEditorMode = 'text';
badProj.secretRefsText = 'TOKEN=ghp_plaintext_secret';
const badRes = validateProjectDraft(badProj);
assert.equal(badRes.valid, false);
assert.ok(badRes.errors.some((e) => e.includes('env:HOST_ENV_NAME')));

const badProjVisual = createProjectDraft(null);
badProjVisual.repo = 'example-org/demo';
badProjVisual.secretRefsList = [{ key: 'TOKEN', value: 'plaintext_bad' }];
assert.equal(validateProjectDraft(badProjVisual).valid, false);

const goodProj = createProjectDraft(null);
goodProj.repo = 'example-org/demo';
goodProj.branchesText = 'main, release/*';
goodProj.secretRefsList = [{ key: 'CARGO_TOKEN', value: 'env:LOCAL_CARGO_TOKEN' }];
goodProj.varsList = [{ key: 'CI_TAKEOVER_MODE', value: 'true' }];
const goodRes = validateProjectDraft(goodProj);
assert.equal(goodRes.valid, true);
assert.deepEqual(goodRes.payload.secret_refs, { CARGO_TOKEN: 'env:LOCAL_CARGO_TOKEN' });
assert.deepEqual(goodRes.payload.vars, { CI_TAKEOVER_MODE: 'true' });

// 2a. KV & Environments bidirectional conversion helpers
assert.deepEqual(kvMapToList({ A: '1' }), [{ key: 'A', value: '1' }]);
assert.equal(kvListToMap([{ key: 'A', value: '1' }, { key: 'A', value: '2' }], 'Vars').errors.length, 1);
const envList = environmentsMapToList({
  staging: { require_approval: true, vars: { RING: 'stg' }, secrets: { K: 'env:LOCAL_K' } },
});
assert.equal(envList.length, 1);
assert.equal(environmentsListToMap(envList).errors.length, 0);
assert.equal(environmentsListToMap(envList).map.staging.secrets.K, 'env:LOCAL_K');

// 2b. Phase 2 Environments preservation on edit + plaintext secret rejection inside environments (JSON & visual)
const envProjDraft = createProjectDraft({
  repo: 'example-org/prod-app',
  enabled: true,
  branches: ['main'],
  tags: [],
  poll_prs: false,
  fork_pr_policy: 'skip',
  workflows: [],
  cancel_in_progress: true,
  secret_refs: {},
  vars: {},
  environments: {
    production: {
      require_approval: true,
      vars: { RING: 'prod' },
      secrets: { DEPLOY_KEY: 'env:LOCAL_DEPLOY_KEY' },
    },
  },
  config_version: 2,
});
const envGood = validateProjectDraft(envProjDraft);
assert.equal(envGood.valid, true);
assert.equal(envGood.payload.environments.production.require_approval, true);
assert.equal(envGood.payload.environments.production.secrets.DEPLOY_KEY, 'env:LOCAL_DEPLOY_KEY');

envProjDraft.envEditorMode = 'json';
envProjDraft.environmentsText = JSON.stringify({
  production: { require_approval: true, secrets: { DEPLOY_KEY: 'plaintext_bad' } },
});
const envBad = validateProjectDraft(envProjDraft);
assert.equal(envBad.valid, false);
assert.ok(envBad.errors.some((e) => e.includes('env:HOST_ENV_NAME')));

// 2c. GitHub SSH/HTTPS repo URL normalization (isomorphic with Rust normalize_repo_slug)
for (const urlInput of [
  'git@github.com:muidea/magicDataHub.git',
  'git@github.com:muidea/magicDataHub',
  '  git@github.com:muidea/magicDataHub.git  ',
  'ssh://git@github.com/muidea/magicDataHub.git',
  'ssh://git@github.com:22/muidea/magicDataHub.git',
  'https://github.com/muidea/magicDataHub.git',
  'https://github.com/muidea/magicDataHub/',
  'https://www.github.com/muidea/magicDataHub',
  'http://github.com/muidea/magicDataHub.GIT',
  'git://github.com/muidea/magicDataHub.git',
  'github.com/muidea/magicDataHub.git',
  'muidea/magicDataHub.git',
]) {
  const res = normalizeRepoInput(urlInput);
  assert.equal(res.ok, true, `expected ok for ${urlInput}: ${res.error}`);
  assert.equal(res.repo, 'muidea/magicDataHub');
}
assert.deepEqual(normalizeRepoInput('git@github.com:muidea/magicDataHub.git'), {
  ok: true,
  repo: 'muidea/magicDataHub',
  transformed: true,
});
assert.deepEqual(normalizeRepoInput('muidea/magicDataHub'), {
  ok: true,
  repo: 'muidea/magicDataHub',
  transformed: false,
});
for (const badUrl of [
  '',
  'git@gitlab.com:muidea/magicDataHub.git',
  'https://gitee.com/muidea/magicDataHub.git',
  'https://github.com/muidea/magicDataHub/tree/main',
  'muidea/..',
  '../magicDataHub',
  'https://github.com/muidea/.git',
]) {
  assert.equal(normalizeRepoInput(badUrl).ok, false, `expected reject for ${badUrl}`);
}
const sshProj = createProjectDraft(null);
sshProj.repo = 'git@github.com:muidea/magicDataHub.git';
const sshProjRes = validateProjectDraft(sshProj);
assert.equal(sshProjRes.valid, true);
assert.equal(sshProjRes.payload.repo, 'muidea/magicDataHub');

// 2d. Managed Host Secrets & Global Runtime Env drafts validation
const secBadKey = createHostSecretDraft(null, 'create');
secBadKey.key = 'bad-key';
secBadKey.value = 'abc';
assert.equal(validateHostSecretDraft(secBadKey).valid, false);
const secBadVal = createHostSecretDraft({ key: 'LOCAL_DOCKER_USER', source: 'missing' }, 'fill');
secBadVal.value = 'has space';
assert.equal(validateHostSecretDraft(secBadVal).valid, false);
const secGood = createHostSecretDraft({ key: 'LOCAL_DOCKER_USER', source: 'missing' }, 'fill');
secGood.value = 'demo-user-value';
secGood.description = 'DockerHub user';
assert.equal(validateHostSecretDraft(secGood).valid, true);
assert.equal(secGood.isKeyLocked, true);

for (const blocked of BLOCKED_ENV_KEYS.concat(['LD_AUDIT', 'GITHUB_TOKEN', 'RUNNER_TEMP', 'ACTIONS_RUNTIME_TOKEN'])) {
  const d = createGlobalEnvDraft(null);
  d.key = blocked;
  d.value = 'x';
  assert.equal(validateGlobalEnvDraft(d).valid, false, `expected blocked env key ${blocked}`);
  assert.equal(checkGlobalEnvKeyWarning(blocked)?.level, 'error');
}
const envWarn = createGlobalEnvDraft(null);
envWarn.key = 'MY_API_TOKEN';
envWarn.value = 'val';
envWarn.scope = 'docker';
const envWarnRes = validateGlobalEnvDraft(envWarn);
assert.equal(envWarnRes.valid, true);
assert.equal(envWarnRes.warnings.length, 1);
assert.equal(checkGlobalEnvKeyWarning('MY_API_TOKEN')?.level, 'warn');

// 3. Draft store full reset on modal close/cancel
const store = createDraftStore();
store.openProject(null);
store.openGithubPat().token = 'ghp_ephemeral_token_123456';
store.openHostSecret(null, 'create').value = 'ephemeral_sec';
store.openGlobalEnv(null).key = 'TZ';
store.openWebhook(null).token_value = 'ephemeral_wh_tok';
store.openRunnerRoutes({ 'ubuntu-latest': { backend: 'host', profile: 'default' } }, { default: {} });
store.openApproval({ job_run_id: 'j1', environment_name: 'prod', repo: 'a/b' }, 'approve');
const pruneDraft = store.openPrune();
assert.equal(pruneDraft.prune_logs, false);
pruneDraft.prune_logs = true;
store.getState().authToken = 'ephemeral';
store.getState().confirmPurgeBareRepo = true;
store.resetAll();
assert.equal(store.getState().project, null);
assert.equal(store.getState().githubPat, null);
assert.equal(store.getState().hostSecret, null);
assert.equal(store.getState().globalEnv, null);
assert.equal(store.getState().webhook, null);
assert.equal(store.getState().runnerRoute, null);
assert.equal(store.getState().approval, null);
assert.equal(store.getState().prune, null);
assert.equal(store.getState().authToken, '');
assert.equal(store.getState().confirmPurgeBareRepo, false);

// 3c. Webhook draft validation
const badWh = createWebhookDraft(null);
badWh.id = 'bad id!';
badWh.url = 'ftp://invalid';
badWh.token_env = 'ghp_not-an-env';
badWh.eventsText = 'unknown.event';
assert.equal(validateWebhookDraft(badWh).valid, false);
const goodWh = createWebhookDraft(null);
goodWh.id = 'taskflow-issues';
goodWh.adapter = 'taskflow_draft';
goodWh.url = 'http://127.0.0.1:8080/api/v1/ingest/drafts';
goodWh.eventsText = 'run.failed';
goodWh.reposText = 'muidea/act-flow';
goodWh.default_workspace_id = 'WS-123';
goodWh.token_env = 'env:TASKFLOW_INGEST_TOKEN';
const goodWhRes = validateWebhookDraft(goodWh);
assert.equal(goodWhRes.valid, true);
assert.equal(goodWhRes.payload.options.dispatch_immediately, 'false');
assert.equal(goodWhRes.payload.options.workspace_hint, 'WS-123');
assert.deepEqual(goodWhRes.payload.events, ['run.failed']);

// 3d. Runner label routes draft validation
const rrDraft = createRunnerRoutesDraft(
  {
    'ubuntu-latest': { backend: 'host', profile: 'default' },
    'self-hosted': { backend: 'docker', image: 'catthehacker/ubuntu:act-24.04' },
    'macos-latest': { backend: 'skip', skipped_as_success: true },
  },
  { default: {} }
);
const rrOk = validateRunnerRoutesDraft(rrDraft, { default: {} });
assert.equal(rrOk.valid, true);
assert.equal(rrOk.labels['self-hosted'].backend, 'docker');
rrDraft.rows.push({ label: 'bad-prof', backend: 'host', profile: 'unknown', image: '', skipped_as_success: true });
assert.equal(validateRunnerRoutesDraft(rrDraft, { default: {} }).valid, false);
rrDraft.rows[3] = { label: 'ubuntu-latest', backend: 'docker', image: '', profile: 'default', skipped_as_success: true };
assert.equal(validateRunnerRoutesDraft(rrDraft, { default: {} }).valid, false);

// 3b. GitHub PAT draft validation
const emptyPat = createGithubPatDraft();
assert.equal(validateGithubPatDraft(emptyPat).valid, false);
const wsPat = createGithubPatDraft();
wsPat.token = 'ghp_bad token\n123';
assert.equal(validateGithubPatDraft(wsPat).valid, false);
const okPat = createGithubPatDraft();
okPat.token = '  ghp_valid_1234567890  ';
okPat.verifyBeforeSave = false;
const okPatRes = validateGithubPatDraft(okPat);
assert.equal(okPatRes.valid, true);
assert.deepEqual(okPatRes.payload, { token: 'ghp_valid_1234567890', verify: false });

// 4. Trigger validation (with workflow_dispatch inputs)
const badTrig = createTriggerDraft('example-org/demo');
badTrig.target_kind = 'pr';
badTrig.target_value = 'abc';
assert.equal(validateTriggerDraft(badTrig).valid, false);

const goodTrig = createTriggerDraft({
  repo: 'example-org/demo',
  target_kind: 'pr',
  target_value: '42',
  workflow: '.github/workflows/release.yml',
  inputs: { push: 'false', target: 'linux' },
});
goodTrig.matrixText = 'os=ubuntu-latest';
const trigRes = validateTriggerDraft(goodTrig);
assert.equal(trigRes.valid, true);
assert.deepEqual(trigRes.payload.matrix, { os: 'ubuntu-latest' });
assert.deepEqual(trigRes.payload.inputs, { push: 'false', target: 'linux' });

// 5. API CSRF header injection & normalized errors
assert.equal(buildRequestHeaders('POST')['X-ActFlow-Admin'], '1');
assert.equal(buildRequestHeaders('PUT')['X-ActFlow-Admin'], '1');
assert.equal(buildRequestHeaders('PATCH')['X-ActFlow-Admin'], '1');
assert.equal(buildRequestHeaders('DELETE')['X-ActFlow-Admin'], '1');
assert.equal(buildRequestHeaders('GET')['X-ActFlow-Admin'], undefined);

await assert.rejects(
  () =>
    apiRequest(
      '/api/v1/admin/projects',
      { method: 'POST', body: {} },
      async () => ({
        ok: false,
        status: 403,
        headers: new Map([['content-type', 'application/json']]),
        json: async () => ({
          error: { code: 'FORBIDDEN_READONLY', message: 'read only', retryable: false },
        }),
      })
    ),
  (err) => err instanceof ApiError && err.code === 'FORBIDDEN_READONLY' && err.status === 403
);

// 6. Zero-inline CSP, zero inline style attr & zero inline script check across all production frontend files
const inlineHandlerRe = /<[a-z][^>]*[\s]+on[a-z]+[\s]*=/i;
const inlineStyleAttrRe = /<[a-z][^>]*[\s]+style[\s]*=/i;
const inlineScriptRe = /<script(?![^>]*\bsrc=)[^>]*>/i;
for (const rel of ['index.html', 'assets/favicon.svg', 'src/api.js', 'src/drafts.js', 'src/app.js']) {
  const txt = fs.readFileSync(path.join(frontendRoot, rel), 'utf8');
  assert.ok(!inlineHandlerRe.test(txt), `inline event handler found in ${rel}`);
  assert.ok(!inlineStyleAttrRe.test(txt), `inline style attribute found in ${rel}`);
  assert.ok(!inlineScriptRe.test(txt), `inline script tag found in ${rel}`);
}
// 6b. Site icon & unified topbar brand mark assertions
const indexHtml = fs.readFileSync(path.join(frontendRoot, 'index.html'), 'utf8');
assert.ok(indexHtml.includes('<meta name="theme-color"'), 'missing theme-color meta tag');
assert.ok(
  indexHtml.includes('<link rel="icon" type="image/svg+xml" href="/assets/favicon.svg">'),
  'missing SVG favicon link'
);
assert.ok(indexHtml.includes('href="/favicon.ico"'), 'missing ICO favicon link');
assert.ok(indexHtml.includes('href="/assets/apple-touch-icon.png"'), 'missing apple-touch-icon link');
assert.ok(
  indexHtml.includes('<img class="brand-icon" src="/assets/favicon.svg"'),
  'topbar brand icon must reuse /assets/favicon.svg'
);
const faviconSvg = fs.readFileSync(path.join(frontendRoot, 'assets/favicon.svg'), 'utf8');
assert.ok(faviconSvg.includes('<svg'), 'favicon.svg missing <svg element');
const faviconIco = fs.readFileSync(path.join(frontendRoot, 'assets/favicon.ico'));
assert.ok(faviconIco.length >= 6, 'favicon.ico too short');
assert.deepEqual([...faviconIco.subarray(0, 4)], [0x00, 0x00, 0x01, 0x00], 'invalid ICO header');
assert.ok(faviconIco.readUInt16LE(4) >= 2, 'favicon.ico should contain at least 2 frames');
const appleIcon = fs.readFileSync(path.join(frontendRoot, 'assets/apple-touch-icon.png'));
assert.deepEqual(
  [...appleIcon.subarray(0, 8)],
  [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a],
  'invalid PNG magic bytes'
);
const appJs = fs.readFileSync(path.join(frontendRoot, 'src/app.js'), 'utf8');
assert.ok(appJs.includes('goto-projects-bind-secret'), 'missing unbound secret quick-jump action');
assert.ok(appJs.includes('未绑定项目'), 'missing unbound secret status badge');

assert.equal(formatBytes(1024 * 1024), '1.0 MiB');

// 7. Elapsed duration, ANSI stripping, log severity filtering, and smart default job selection
assert.equal(formatElapsedMs(0), '0ms');
assert.equal(formatElapsedMs(500), '500ms');
assert.equal(formatElapsedMs(65000), '1m 5s');
assert.equal(formatElapsedMs(null), '-');
assert.equal(formatElapsedMs(-10), '-');
assert.equal(formatDurationMs(0, 65000), '-');

assert.equal(
  stripAnsi('\x1b[1;31merror[E0308]\x1b[0m: mismatched types'),
  'error[E0308]: mismatched types'
);

const sampleLogs = [
  '::error::Step failed with exit code 101',
  '::error file=src/lib.rs,line=10::boom',
  '::warning::Deprecated action runtime',
  '::warning title=dep::old',
  '\x1b[1;31merror\x1b[0m: test failed, to rerun pass `-p actflow-mods --lib`',
  "thread 'doctor::tests::foo' (123) panicked at crates/actflow-mods/src/doctor.rs:600:66:",
  'test result: FAILED. 63 passed; 1 failed; 0 ignored',
  '--- FAIL: TestSomething (0.01s)',
  'npm ERR! code 1',
  'Traceback (most recent call last):',
  '2026-12-31T08:00:00Z ERROR failed to connect',
  '2026-12-31T08:00:00Z WARN retrying request',
  'Process completed with exit code 101',
  '2026-12-31T08:00:00Z INFO lifecycle hook completed success=true error=None',
  'test result: ok. 64 passed; 0 failed; 0 ignored',
  'test foo::bar ... ok',
  'Compiling actflow v0.1.0',
];
for (let i = 0; i < 13; i += 1) {
  assert.equal(isWarnOrErrorLog(sampleLogs[i]), true, `expected warn/err for: ${sampleLogs[i]}`);
}
assert.equal(detectLogSeverity(sampleLogs[0]), 'error');
assert.equal(detectLogSeverity(sampleLogs[1]), 'error');
assert.equal(detectLogSeverity(sampleLogs[2]), 'warn');
assert.equal(detectLogSeverity(sampleLogs[3]), 'warn');
assert.equal(detectLogSeverity(sampleLogs[11]), 'warn');
assert.equal(logSeverityClass(sampleLogs[4]), 'log-line-error');
assert.equal(logSeverityClass(sampleLogs[2]), 'log-line-warn');
for (let i = 13; i < sampleLogs.length; i += 1) {
  assert.equal(detectLogSeverity(sampleLogs[i]), 'plain', `unexpected match for: ${sampleLogs[i]}`);
  assert.equal(isWarnOrErrorLog(sampleLogs[i]), false);
}
const filteredWarnErr = filterDrawerLogLines(sampleLogs, 'warn_err', '');
assert.equal(filteredWarnErr.filtered, true);
assert.equal(filteredWarnErr.total, sampleLogs.length);
assert.equal(filteredWarnErr.matches.length, 13);

const filteredSearch = filterDrawerLogLines(sampleLogs, 'warn_err', 'doctor::tests');
assert.equal(filteredSearch.matches.length, 1);
assert.equal(filteredSearch.matches[0].index, 5);

assert.equal(
  selectDefaultDrawerJob([
    { job: { job_run_id: 'j1', status: 'Succeeded' } },
    { job: { job_run_id: 'j2', status: 'Failed' } },
  ]).job.job_run_id,
  'j2'
);
assert.equal(
  selectDefaultDrawerJob([
    { job: { job_run_id: 'j1', status: 'Succeeded' } },
    { job: { job_run_id: 'j2', status: 'WaitingApproval' } },
  ]).job.job_run_id,
  'j2'
);
assert.equal(
  selectDefaultDrawerJob([
    { job: { job_run_id: 'j1', status: 'Queued' } },
    { job: { job_run_id: 'j2', status: 'Running' } },
  ]).job.job_run_id,
  'j2'
);
assert.equal(
  selectDefaultDrawerJob([
    { job: { job_run_id: 'j1', status: 'Succeeded' } },
    { job: { job_run_id: 'j2', status: 'Skipped' } },
  ]).job.job_run_id,
  'j1'
);

console.log('FRONTEND_UNIT_TESTS_PASSED');
