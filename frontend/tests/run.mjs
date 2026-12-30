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
  formatBytes,
  getStatusMeta,
} from '../src/api.js';
import {
  createDraftStore,
  createGithubPatDraft,
  createProjectDraft,
  createTriggerDraft,
  normalizeRepoInput,
  validateGithubPatDraft,
  validateProjectDraft,
  validateTriggerDraft,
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

// 2. Drafts validation & security invariants (zero plaintext secret)
const badProj = createProjectDraft(null);
badProj.repo = 'example-org/demo';
badProj.secretRefsText = 'TOKEN=ghp_plaintext_secret';
const badRes = validateProjectDraft(badProj);
assert.equal(badRes.valid, false);
assert.ok(badRes.errors.some((e) => e.includes('env:HOST_ENV_NAME')));

const goodProj = createProjectDraft(null);
goodProj.repo = 'example-org/demo';
goodProj.branchesText = 'main, release/*';
goodProj.secretRefsText = 'CARGO_TOKEN=env:LOCAL_CARGO_TOKEN';
goodProj.varsText = 'CI_TAKEOVER_MODE=true';
const goodRes = validateProjectDraft(goodProj);
assert.equal(goodRes.valid, true);
assert.deepEqual(goodRes.payload.secret_refs, { CARGO_TOKEN: 'env:LOCAL_CARGO_TOKEN' });
assert.deepEqual(goodRes.payload.vars, { CI_TAKEOVER_MODE: 'true' });

// 2b. Phase 2 Environments preservation on edit + plaintext secret rejection inside environments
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

// 3. Draft store reset on modal close/cancel
const store = createDraftStore();
store.openProject(null);
store.openGithubPat().token = 'ghp_ephemeral_token_123456';
store.getState().authToken = 'ephemeral';
store.getState().confirmPurgeBareRepo = true;
store.resetAll();
assert.equal(store.getState().project, null);
assert.equal(store.getState().githubPat, null);
assert.equal(store.getState().authToken, '');
assert.equal(store.getState().confirmPurgeBareRepo, false);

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

// 4. Trigger validation
const badTrig = createTriggerDraft('example-org/demo');
badTrig.target_kind = 'pr';
badTrig.target_value = 'abc';
assert.equal(validateTriggerDraft(badTrig).valid, false);

const goodTrig = createTriggerDraft('example-org/demo');
goodTrig.target_kind = 'pr';
goodTrig.target_value = '42';
goodTrig.matrixText = 'os=ubuntu-latest';
const trigRes = validateTriggerDraft(goodTrig);
assert.equal(trigRes.valid, true);
assert.deepEqual(trigRes.payload.matrix, { os: 'ubuntu-latest' });

// 5. API CSRF header injection & normalized errors
const postHeaders = buildRequestHeaders('POST');
assert.equal(postHeaders['X-ActFlow-Admin'], '1');
assert.equal(buildRequestHeaders('PUT')['X-ActFlow-Admin'], '1');
assert.equal(buildRequestHeaders('DELETE')['X-ActFlow-Admin'], '1');
const getHeaders = buildRequestHeaders('GET');
assert.equal(getHeaders['X-ActFlow-Admin'], undefined);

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

// 6. Zero-inline CSP & zero inline style check across all production frontend files
const inlineHandlerRe = /<[a-z][^>]*[\s]+on[a-z]+[\s]*=/i;
const inlineStyleAttrRe = /<[a-z][^>]*[\s]+style[\s]*=/i;
for (const rel of ['index.html', 'src/api.js', 'src/drafts.js', 'src/app.js']) {
  const txt = fs.readFileSync(path.join(frontendRoot, rel), 'utf8');
  assert.ok(!inlineHandlerRe.test(txt), `inline event handler found in ${rel}`);
  assert.ok(!inlineStyleAttrRe.test(txt), `inline style attribute found in ${rel}`);
}

assert.equal(formatBytes(1024 * 1024), '1.0 MiB');
console.log('FRONTEND_UNIT_TESTS_PASSED');
