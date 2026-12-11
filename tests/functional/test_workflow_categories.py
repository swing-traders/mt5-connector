"""The aggregate status uses the latest result of every category, including retained jobs."""

import json
import subprocess
from pathlib import Path

import pytest

from functional.categories import Category

ROOT = Path(__file__).resolve().parents[2]


def aggregate(selected, jobs, certification="success"):
    result = subprocess.run(
        [
            "node",
            "-e",
            """
const { result } = require("./.github/functional-head.cjs");
const [selected, all, jobs, certification] = JSON.parse(process.argv[1]);
console.log(JSON.stringify(result(selected, all, jobs, certification)));
""",
            json.dumps([selected, list(Category), jobs, certification]),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)


def job(category, conclusion="success", identifier=1):
    return {"id": identifier, "name": f"functional ({category})", "conclusion": conclusion}


def test_all_categories_pass_before_the_publish_gate_opens():
    assert aggregate(list(Category), [job(category) for category in Category]) == {
        "passed": True,
        "failed": [],
        "missing": [],
    }


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", None])
def test_a_failed_cancelled_or_running_category_keeps_the_gate_closed(conclusion):
    jobs = [
        job(category, conclusion if category is Category.CHART_LOAD else "success")
        for category in Category
    ]
    assert aggregate(list(Category), jobs, "failure") == {
        "passed": False,
        "failed": [Category.CHART_LOAD],
        "missing": [],
    }


def test_a_rerun_uses_the_new_failed_leg_result_and_retains_the_other_passed_results():
    jobs = [
        job(category, "failure" if category is Category.CHART_LOAD else "success")
        for category in Category
    ]
    jobs.append(job(Category.CHART_LOAD, identifier=2))
    assert aggregate(list(Category), jobs)["passed"]
    jobs.reverse()
    assert aggregate(list(Category), jobs)["passed"]


def test_a_subset_or_missing_job_cannot_post_functional_success():
    subset = aggregate([Category.LOGIN], [job(Category.LOGIN)])
    assert not subset["passed"]
    assert subset["missing"] == [
        category for category in Category if category is not Category.LOGIN
    ]
    missing = aggregate(list(Category), [job(Category.LOGIN)])
    assert not missing["passed"]
    assert missing["failed"] == [
        category for category in Category if category is not Category.LOGIN
    ]


def test_the_matrix_aggregate_must_also_succeed():
    assert not aggregate(list(Category), [job(category) for category in Category], "failure")[
        "passed"
    ]


@pytest.mark.parametrize("passed", [False, True])
def test_the_result_posts_its_status_before_failing_the_job(passed):
    done = subprocess.run(
        [
            "node",
            "-e",
            """
const { postResult } = require("./.github/functional-head.cjs");
const events = [];
const passed = JSON.parse(process.argv[1]);
process.env.CATEGORIES = process.env.ALL_CATEGORIES = '["login"]';
process.env.RESULT = passed ? "success" : "failure";
process.env.SHA = "candidate";
const summary = {
  addHeading() { return this; },
  addRaw() { return this; },
  async write() { events.push(["summary"]); },
};
const core = {
  summary,
  setOutput(name, value) { events.push(["output", name, value]); },
  setFailed(message) { events.push(["failed", message]); },
};
const github = {
  async paginate() {
    return [{ id: 1, name: "functional (login)", conclusion: passed ? "success" : "failure" }];
  },
  rest: {
    actions: { listJobsForWorkflowRun() {} },
    repos: { async createCommitStatus(status) { events.push(["status", status]); } },
  },
};
postResult(github, {
  repo: { owner: "owner", repo: "repo" }, runId: 1, serverUrl: "https://example.test",
}, core).then(() => console.log(JSON.stringify(events)));
""",
            json.dumps(passed),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    events = json.loads(done.stdout)
    assert events[:2] == [["output", "passed", str(passed).lower()], ["summary"]]
    assert events[2][0] == "status"
    assert events[2][1]["state"] == ("success" if passed else "failure")
    assert events[2][1]["context"] == "functional"
    assert events[2][1]["sha"] == "candidate"
    if passed:
        assert len(events) == 3
    else:
        assert events[3] == ["failed", "Failed: login"]
