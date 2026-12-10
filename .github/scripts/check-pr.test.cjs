// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const checkPr = require('./check-pr.cjs');

const TEMPLATE = fs.readFileSync(path.join(__dirname, '..', 'PULL_REQUEST_TEMPLATE.md'), 'utf8');
const TITLE = 'fix(read): cancel streamed queries on timeout';

// The template with each section filled in; `fill` overrides one section's text.
function body(fill = {}) {
  const text = {
    'Describe the issue this Pull Request addresses': 'Streamed queries kept running after the client timed out.',
    'Summary and Changelog': 'Cancel the DuckDB query when the stream is dropped.',
    'Impact': 'none',
    'Risk Level': 'low: only the timeout path changes.',
    'Documentation Update': 'none',
    ...fill,
  };
  let out = TEMPLATE;
  for (const [name, value] of Object.entries(text)) {
    out = value === undefined
      ? out.replace(`### ${name}\n`, '')
      : out.replace(`### ${name}\n`, `### ${name}\n\n${value}\n`);
  }
  return out;
}

async function run({ title = TITLE, prBody = body(), issues = {}, user = { type: 'User', login: 'a' }, payload = {} } = {}) {
  const failures = [];
  const requested = [];
  await checkPr({
    context: {
      repo: { owner: 'onehouseinc', repo: 'SpurDB' },
      payload: { pull_request: { number: 8, title: payload.title ?? title, body: payload.body ?? prBody } },
    },
    github: { rest: {
      pulls: { get: async args => {
        assert.deepEqual(args, { owner: 'onehouseinc', repo: 'SpurDB', pull_number: 8 });
        return { data: { title, body: prBody, user } };
      } },
      issues: { get: async args => {
        assert.equal(args.owner, 'onehouseinc');
        assert.equal(args.repo, 'SpurDB');
        requested.push(args.issue_number);
        const issue = issues[args.issue_number];
        if (issue instanceof Error) throw issue;
        if (!issue) throw Object.assign(new Error('Not Found'), { status: 404 });
        return { data: issue };
      } },
    } },
    core: { setFailed: message => failures.push(message), info: () => {} },
  });
  return { failures, requested };
}

test('accepts a filled-in template with the issue described inline', async () => {
  assert.deepEqual(await run(), { failures: [], requested: [] });
});

test('accepts Conventional Commits titles', async () => {
  for (const title of ['feat: add a trace list', 'fix(read): cancel queries', 'feat(write)!: rename a column',
    'ci(read): reduce linker memory', 'chore(deps): bump rustls', 'docs: fix a link']) {
    assert.deepEqual((await run({ title })).failures, [], title);
  }
});

test('rejects titles outside Conventional Commits', async () => {
  for (const title of ['Add new feature', 'FIX: bug in login', 'feat add authentication', 'feature: new login',
    'fix', 'fix: ', 'fix:missing space', 'feat(Read): uppercase scope', '[#7] Fix write']) {
    assert.match((await run({ title })).failures[0], /Conventional Commits/, title);
  }
});

test('validates a linked issue and every distinct reference once', async () => {
  const prBody = body({ 'Describe the issue this Pull Request addresses': 'Closes #7. Related to #9 and #7.' });
  assert.deepEqual(await run({ prBody, issues: { 7: {}, 9: { state: 'closed' } } }), { failures: [], requested: [7, 9] });
});

test('rejects a nonexistent issue and a PR number', async () => {
  const prBody = body({ 'Describe the issue this Pull Request addresses': 'Closes #404, follows #6.' });
  const { failures } = await run({ prBody, issues: { 6: { pull_request: {} } } });
  assert.match(failures[0], /Issue #404 does not exist/);
  assert.match(failures[0], /#6 is a pull request, not an issue/);
});

test('ignores references to other repositories', async () => {
  const prBody = body({ 'Describe the issue this Pull Request addresses': 'Upstream bug apache/iceberg-rust#123 breaks commits.' });
  assert.deepEqual(await run({ prBody }), { failures: [], requested: [] });
});

test('rejects a missing section', async () => {
  const prBody = body({ Impact: undefined });
  assert.match((await run({ prBody })).failures[0], /Missing section "### Impact"/);
});

test('rejects a section left with only the template comment', async () => {
  const { failures } = await run({ prBody: TEMPLATE });
  for (const name of ['Describe the issue', 'Summary and Changelog', 'Impact', 'Risk Level', 'Documentation Update']) {
    assert.match(failures[0], new RegExp(`Section "${name}[^"]*" is empty`), name);
  }
});

test('requires a real description of the issue and the change', async () => {
  for (const name of ['Describe the issue this Pull Request addresses', 'Summary and Changelog']) {
    assert.match((await run({ prBody: body({ [name]: 'N/A' }) })).failures[0], /needs a description/, name);
  }
});

test('accepts each risk level, with an explanation unless none', async () => {
  for (const risk of ['none', 'None.', 'low: a log line', '**medium**: changes flush timing; ran the soak test', 'High. Changes the ack path.']) {
    assert.deepEqual((await run({ prBody: body({ 'Risk Level': risk }) })).failures, [], risk);
  }
});

test('rejects an unknown or unexplained risk level', async () => {
  assert.match((await run({ prBody: body({ 'Risk Level': 'minimal' }) })).failures[0], /must start with none, low, medium or high/);
  assert.match((await run({ prBody: body({ 'Risk Level': 'medium' }) })).failures[0], /"medium" needs an explanation/);
});

test('reports every problem at once', async () => {
  const { failures } = await run({ title: 'Fix write', prBody: body({ Impact: '' }) });
  assert.equal(failures.length, 1);
  assert.match(failures[0], /Conventional Commits/);
  assert.match(failures[0], /Section "Impact" is empty/);
});

test('fetches the current title and body instead of trusting a stale event', async () => {
  const { failures } = await run({ title: 'Fix write', prBody: '', payload: { title: TITLE, body: body() } });
  assert.match(failures[0], /Conventional Commits/);
  assert.match(failures[0], /Missing section/);
});

test('skips bot authors', async () => {
  assert.deepEqual(await run({ title: 'Bump rustls', prBody: '', user: { type: 'Bot', login: 'dependabot[bot]' } }), { failures: [], requested: [] });
});

test('treats title and body contents as data', async () => {
  const prBody = body({ 'Summary and Changelog': '$(exit 1); `throw new Error()`' });
  assert.deepEqual(await run({ title: 'fix: $(exit 1)', prBody }), { failures: [], requested: [] });
});
test('fails rather than passing on API errors', async () => {
  const prBody = body({ 'Describe the issue this Pull Request addresses': 'Closes #7.' });
  await assert.rejects(run({ prBody, issues: { 7: Object.assign(new Error('Server error'), { status: 500 }) } }), /Server error/);
});
