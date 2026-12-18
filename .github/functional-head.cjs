const headChanges = new Set([
  "committed", "head_ref_force_pushed", "head_ref_deleted", "head_ref_restored",
]);

module.exports = async function approvedHead(github, context, expected) {
  let sha = context.sha;
  if (context.eventName === "issue_comment") {
    const comment = context.payload.comment;
    const parameters = { ...context.repo, pull_number: context.issue.number };
    const { data: pull } = await github.rest.pulls.get(parameters);
    const timeline = await github.paginate(github.rest.issues.listEventsForTimeline, {
      ...context.repo, issue_number: context.issue.number, per_page: 100,
    });
    const index = timeline.findIndex(
      event => event.event === "commented" && event.id === comment.id,
    );
    if (index < 0) throw new Error("The approval comment is not in the PR timeline");
    if (timeline.slice(index + 1).some(event => headChanges.has(event.event))) {
      throw new Error("The PR head moved after the approval comment");
    }
    const commits = timeline.slice(0, index).filter(event => event.event === "committed");
    sha = commits.at(-1)?.sha;
    if (!sha || pull.head.sha !== sha || pull.updated_at > comment.created_at) {
      throw new Error("The PR head at comment time is no longer current");
    }
    const { data: current } = await github.rest.pulls.get(parameters);
    if (current.head.sha !== sha) throw new Error("The PR head moved while resolving approval");
  }
  if (expected && sha !== expected) throw new Error("The approved commit is no longer current");
  return sha;
};

module.exports.result = function categoryResult(selected, all, jobs, certification) {
  const latest = new Map();
  for (const job of jobs) {
    if (!latest.has(job.name) || latest.get(job.name).id < job.id) latest.set(job.name, job);
  }
  const failed = selected.filter(
    category => latest.get(`functional (${category})`)?.conclusion !== "success",
  );
  const missing = all.filter(category => !selected.includes(category));
  return {
    passed: certification === "success" && failed.length === 0 && missing.length === 0,
    failed,
    missing,
  };
};

module.exports.postResult = async function postResult(github, context, core) {
  const { owner, repo } = context.repo;
  const jobs = await github.paginate(github.rest.actions.listJobsForWorkflowRun, {
    owner, repo, run_id: context.runId, filter: "all", per_page: 100,
  });
  const verdict = module.exports.result(
    JSON.parse(process.env.CATEGORIES || "[]"),
    JSON.parse(process.env.ALL_CATEGORIES || "[]"),
    jobs, process.env.RESULT,
  );
  core.setOutput("passed", String(verdict.passed));
  const detail = [
    verdict.failed.length ? `Failed: ${verdict.failed.join(", ")}` : "",
    verdict.missing.length ? `Not run: ${verdict.missing.join(", ")}` : "",
  ].filter(Boolean).join(". ");
  await core.summary.addHeading("Functional categories")
    .addRaw(verdict.passed ? "Every category passed." : detail || "Certification failed.")
    .write();
  await github.rest.repos.createCommitStatus({
    owner, repo, sha: process.env.SHA,
    state: verdict.passed ? "success" : "failure", context: "functional",
    description: verdict.passed ? "every category passed" : (detail || "certification failed or cancelled").slice(0, 140),
    target_url: `${context.serverUrl}/${owner}/${repo}/actions/runs/${context.runId}`,
  });
  if (!verdict.passed) core.setFailed(detail || "certification failed or cancelled");
};
