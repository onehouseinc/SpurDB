// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

const TYPES = ['feat', 'fix', 'docs', 'style', 'refactor', 'perf', 'test', 'chore', 'ci'];
const TITLE = new RegExp(`^(${TYPES.join('|')})(\\([a-z0-9][a-z0-9-]*\\))?!?: \\S`);
const ISSUE = 'Describe the issue this Pull Request addresses';
const SECTIONS = [ISSUE, 'Summary and Changelog', 'Impact', 'Risk Level', 'Documentation Update'];
const NOT_AN_ANSWER = /^(none|n\/a|na|tbd|todo|-)\.?$/i;

// Text under each `##`/`###` heading, with the template's HTML comments removed.
function sections(body) {
  const text = (body || '').replace(/<!--[\s\S]*?(-->|$)/g, '').replace(/\r\n/g, '\n');
  const found = new Map();
  let current = null;
  for (const line of text.split('\n')) {
    const heading = /^#{2,3}\s+(.+?)\s*$/.exec(line);
    if (heading) {
      current = heading[1];
      found.set(current, []);
    } else if (current) {
      found.get(current).push(line);
    }
  }
  return new Map([...found].map(([name, lines]) => [name, lines.join('\n').trim()]));
}

function problems(title, body) {
  const out = [];
  if (!TITLE.test(title)) {
    out.push(`Title must follow Conventional Commits: <type>(<optional scope>): <description>, with type one of ${TYPES.join(', ')}. Example: fix(read): cancel streamed queries on timeout.`);
  }
  const found = sections(body);
  for (const name of SECTIONS) {
    if (!found.has(name)) out.push(`Missing section "### ${name}". Start from the pull request template.`);
    else if (!found.get(name)) out.push(`Section "${name}" is empty.`);
  }
  for (const name of [ISSUE, 'Summary and Changelog']) {
    if (NOT_AN_ANSWER.test(found.get(name) || '')) out.push(`Section "${name}" needs a description, not "${found.get(name)}".`);
  }
  const risk = found.get('Risk Level');
  if (risk) {
    const level = /^\**(none|low|medium|high)\b\**[.:,]?\s*([\s\S]*)$/i.exec(risk);
    if (!level) out.push('Risk Level must start with none, low, medium or high.');
    else if (level[1].toLowerCase() !== 'none' && !level[2].trim()) out.push(`Risk Level "${level[1]}" needs an explanation of the risk.`);
  }
  return { out, issueText: found.get(ISSUE) || '' };
}

module.exports = async function checkPr({ github, context, core }) {
  const { data: pr } = await github.rest.pulls.get({
    ...context.repo,
    pull_number: context.payload.pull_request.number,
  });
  if (pr.user && pr.user.type === 'Bot') {
    core.info(`Skipping checks for bot author ${pr.user.login}.`);
    return;
  }
  const { out, issueText } = problems(pr.title, pr.body);
  const numbers = [...new Set(
    [...issueText.matchAll(/(?:^|[\s(])#([1-9]\d*)\b/g)].map(match => Number(match[1])),
  )];
  for (const number of numbers) {
    let issue;
    try {
      ({ data: issue } = await github.rest.issues.get({ ...context.repo, issue_number: number }));
    } catch (error) {
      if (error.status !== 404) throw error;
      out.push(`Issue #${number} does not exist in ${context.repo.owner}/${context.repo.repo}.`);
      continue;
    }
    if (issue.pull_request) out.push(`#${number} is a pull request, not an issue. Link an issue, or describe the issue inline.`);
  }
  if (out.length) {
    core.setFailed(out.join('\n'));
    return;
  }
  core.info(numbers.length ? `Linked issue(s): ${numbers.map(n => `#${n}`).join(', ')}` : 'Issue described inline.');
};
