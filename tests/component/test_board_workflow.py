"""Checks on ``.github/workflows/board.yml``, which starts the build board's rebuild (#942).

Since #942 the generator, the page and their tests live in l3a0/repo-template, and this
workflow only calls that repository's reusable workflow, ``build-board.yml``, at a pinned
commit. The template's suite checks the template's own caller, not this one. So what this
repository still owns of the board is checked here:

1. The triggers, the schedule and the concurrency group.
2. The pin, and the inputs and scopes, checked against a record of the pinned
   workflow kept in this file.
3. The inputs, and the two files they name in this repository: the icon and the
   documents the note links to.
4. That no expression can carry an event's text into the run.

No trigger the workflow carries, ``workflow_dispatch`` included, runs a branch's copy of
it before it is on ``main``, so these rules are checked here, in ``ci.yml``'s required
``test`` job, before then. Nothing here makes a network read, so nothing here checks that
the pinned commit exists or that the record of it matches that commit's workflow. The
first board run on ``main`` after the pin moves is that check.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from lake import favicon

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
WORKFLOW = WORKFLOWS / "board.yml"
REUSABLE = "l3a0/repo-template/.github/workflows/build-board.yml"


def _workflow(path: Path = WORKFLOW) -> dict[Any, Any]:
    with path.open() as f:
        return yaml.safe_load(f)


def _job() -> dict[str, Any]:
    return _workflow()["jobs"]["board"]


def _inputs() -> dict[str, Any]:
    return _job()["with"]


def test_the_triggers_are_the_siblings_with_infra_watched_too() -> None:
    """Protects the owner from a failure email for every pull request event.

    Since 2026-12-02 GitHub's default Actions policy blocks ``pull_request_target`` on
    public repositories, so a run it starts ends in ``startup_failure``. No pull request
    event is listed: ``pull_request`` would run a branch's own copy of this file, and the
    board needs neither, because CI's end reaches it through ``workflow_run``. That entry
    takes no ``branches`` filter, since GitHub matches one against the CI run's head
    branch and would drop every pull request's CI run from the board.
    """
    # YAML 1.1 reads the bare key `on` as true.
    triggers = _workflow()[True]
    assert list(triggers) == [
        "issues",
        "issue_comment",
        "workflow_run",
        "schedule",
        "workflow_dispatch",
    ]
    assert triggers["issues"] is None
    assert triggers["issue_comment"] is None
    assert triggers["workflow_dispatch"] is None
    assert triggers["workflow_run"] == {"workflows": ["CI", "Infra"], "types": ["completed"]}


def test_the_file_has_one_trigger_block_and_it_names_no_pull_request_event() -> None:
    """The control for the test above, which reads parsed YAML.

    PyYAML keeps the last of two keys that parse the same without a word, so a second
    block could hide the first from the parsed check. YAML 1.1 reads a plain ``on``,
    ``On``, ``yes`` or ``true`` as one boolean key, whether written plainly or as
    ``? on``, and GitHub reads a quoted ``"on"`` as the trigger key too. So this reads
    the node tree, where no key has been merged yet: exactly one top-level key is a
    boolean or the word ``on`` in any quotes or case, and the text of the block under it
    names no ``pull_request``.
    """
    text = WORKFLOW.read_text(encoding="utf-8")
    root = yaml.compose(text)
    assert isinstance(root, yaml.MappingNode)
    trigger_keys = [
        (key, value)
        for key, value in root.value
        if key.tag == "tag:yaml.org,2002:bool" or str(key.value).lower() == "on"
    ]
    assert [key.value for key, _ in trigger_keys] == ["on"]
    _, block = trigger_keys[0]
    assert "pull_request" not in text[block.start_mark.index : block.end_mark.index]


def test_the_workflows_it_watches_exist_under_those_names() -> None:
    names = {_workflow(p).get("name") for p in WORKFLOWS.glob("*.yml") if p != WORKFLOW}
    assert {"CI", "Infra"} <= names


def test_one_cron_line_the_generator_can_read() -> None:
    """Twice an hour, at minutes of its own, on a line the generator finds.

    The pinned generator's ``longest_gap_minutes`` reads this line to say when the board
    is stale, and fails the run when it finds no line or a schedule it cannot read. It
    reads the file's raw text rather than parsed YAML, so an unquoted line parses as YAML
    and is invisible to it. The file's text is therefore read with the generator's own
    pattern, which ``PINNED`` records.
    """
    cron = re.compile(PINNED["cron"], re.M)
    assert cron.findall(WORKFLOW.read_text(encoding="utf-8")) == ["19,49 * * * *"]


def test_runs_queue_in_the_pages_group_without_cancelling() -> None:
    assert _workflow()["concurrency"] == {"group": "pages", "cancel-in-progress": False}


def test_the_workflow_and_its_one_job_carry_exactly_these_keys() -> None:
    """A key not listed here changes where or how the run goes, so none may appear.

    A workflow-level ``env`` or ``defaults`` would reach every step of the called
    workflow's jobs. A job-level ``secrets: inherit`` would hand them every secret this
    repository holds, where the job token is all they need. The job is not named
    ``test``, because the ruleset on main requires a check by that name and ``ci.yml``
    provides it.
    """
    workflow = _workflow()
    assert set(workflow) == {"name", True, "permissions", "concurrency", "jobs"}
    assert workflow["name"] == "Board"
    assert set(workflow["jobs"]) == {"board"}
    assert set(_job()) == {"permissions", "uses", "with"}


def test_the_template_is_pinned_to_the_commit_the_header_names() -> None:
    """Protects the board from changing without a pull request here.

    A full commit SHA cannot be moved, while a branch or a tag can, so the called
    workflow, and the generator and page it checks out at its own commit, change only
    when this line does. The header names the same commit, so a reader comparing it with
    the template compares the right file.
    """
    path, _, ref = _job()["uses"].partition("@")
    assert path == REUSABLE
    assert re.fullmatch(r"[0-9a-f]{40}", ref), ref
    header = WORKFLOW.read_text(encoding="utf-8").split("\non:\n", 1)[0]
    assert re.findall(r"\b[0-9a-f]{40}\b", header) == [ref]


# A record of l3a0/repo-template at the pinned commit: the inputs its reusable workflow
# declares, each of that workflow's jobs with its environment and the scopes it asks
# for, and the pattern its generator reads the schedule with. Nothing here reads the
# network, so this record is what ties the caller to those files. Moving the pin fails
# the first test below until the record is regenerated, so the pull request that moves it
# shows what changed. Regenerate it from a checkout of l3a0/repo-template:
#
# 1. From `git show <sha>:.github/workflows/build-board.yml`, copy the names under
#    `on.workflow_call.inputs`, and each job's `environment` name and `permissions`.
# 2. From `git show <sha>:scripts/build_board.py`, copy the cron pattern that
#    `longest_gap_minutes` passes to `re.findall`.
PINNED: dict[str, Any] = {
    "commit": "fd8317e537a3d85423757c56c034ace623878a81",
    "cron": r"""^\s*-\s*cron:\s*["']([^"']+)["']""",
    "inputs": {
        "title",
        "icon",
        "data-label",
        "subtitle",
        "note",
        "default-branch-head",
        "label-colors",
        "sort-labels",
        "review-heading",
        "settled-rollup",
        "milestone-default",
        "owner-body-lines",
        "ranking",
    },
    "jobs": {
        "build": {
            "environment": None,
            "permissions": {
                "contents": "read",
                "issues": "read",
                "pull-requests": "read",
                "checks": "read",
                "statuses": "read",
                "actions": "read",
            },
        },
        "deploy": {
            "environment": "github-pages",
            "permissions": {
                "pages": "write",
                "id-token": "write",
                "contents": "read",
                "actions": "read",
            },
        },
    },
}


def test_the_record_is_of_the_commit_the_caller_pins() -> None:
    """Protects the checks below from comparing the caller with another commit's file."""
    assert _job()["uses"].partition("@")[2] == PINNED["commit"]


def test_every_input_is_one_the_pinned_workflow_declares() -> None:
    """Protects the run from an input the called workflow does not take.

    GitHub refuses a run whose caller passes an undeclared input, and that refusal would
    first show on ``main``, after the merge.
    """
    assert set(_inputs()) <= PINNED["inputs"]


def test_the_job_grants_what_the_reusable_workflow_asks_for() -> None:
    """Protects the run from a job asking for a scope the caller did not grant.

    A called workflow can only narrow what its caller grants, so the caller's job grants
    the union of what the pinned workflow's two jobs declare, and nothing more.
    """
    union: dict[str, str] = {}
    for job in PINNED["jobs"].values():
        for scope, level in job["permissions"].items():
            if union.get(scope) != "write":
                union[scope] = level
    assert _workflow()["permissions"] == {}
    assert _job()["permissions"] == union


def test_only_a_job_in_the_pages_environment_can_mint_an_oidc_token() -> None:
    """Protects the AWS roles from a token this workflow should never mint.

    The caller grants ``id-token: write`` because the called deploy job needs it to
    prove itself to Pages. A called job holding that scope outside the ``github-pages``
    environment, on a run a pull request event started, would mint a token whose subject
    ends in ``:pull_request``, which an AWS role in ``infra/bootstrap/roles.tf`` trusts.
    No pull request event starts this workflow today, and this check still stands in
    case one is added back. So a
    re-pin whose record gives that scope to a job outside the environment fails here.
    """
    minting = {
        name: job["environment"]
        for name, job in PINNED["jobs"].items()
        if job["permissions"].get("id-token") == "write"
    }
    assert minting
    assert set(minting.values()) == {"github-pages"}


PROSE = ("title", "subtitle", "note")


def test_the_inputs_turn_on_what_the_old_page_did() -> None:
    """Protects the board from losing what marketlake's own page drew before #942.

    The inputs that change what the board does are compared by value. The title, the
    subtitle and the note are prose, so they need only be present, and the note's links
    are checked below. Every input of the reusable workflow is a string, and an empty one
    leaves the shared board's default in place. So each on-or-off input is the quoted
    string ``"true"``, since a bare ``true`` reaches GitHub as a boolean.
    """
    inputs = _inputs()
    assert set(inputs) == {
        "title",
        "icon",
        "subtitle",
        "note",
        "default-branch-head",
        "milestone-default",
        "ranking",
        "owner-body-lines",
        "review-heading",
        "settled-rollup",
        "sort-labels",
        "label-colors",
    }
    assert {key: value for key, value in inputs.items() if key not in PROSE} == {
        "icon": ".github/board/favicon.ico",
        "default-branch-head": "true",
        "milestone-default": "MVP <n>",
        "ranking": "order",
        "owner-body-lines": "true",
        "review-heading": "Review complete",
        "settled-rollup": "true",
        "sort-labels": "true",
        "label-colors": "true",
    }
    for key in PROSE:
        assert isinstance(inputs[key], str), key
        assert inputs[key].strip(), key


def test_the_icon_input_names_the_file_lake_favicon_writes() -> None:
    """Protects the board's tab from a blank icon (#884).

    The reusable workflow copies the file the ``icon`` input names, and fails the run
    when it is missing. ``python -m lake.favicon --board`` regenerates that file, so the
    module and the input name the same path.
    """
    icon = _inputs()["icon"]
    assert icon == favicon.BOARD_ICON
    assert (ROOT / icon).is_file()


def test_the_note_links_only_to_documents_this_repository_holds() -> None:
    """Protects the note from a link that leads nowhere.

    The shared generator fails the run on a link to anything but an ``https://``
    address. A document renamed here would still pass that check and leave the board
    linking to a 404, so each link is checked against the file it names.
    """
    links = re.findall(r"\[([^\]]+)\]\(([^)]+)\)", _inputs()["note"])
    assert [words for words, _ in links] == ["the design doc", "the build plan"]
    prefix = "https://github.com/l3a0/marketlake/blob/main/"
    for _, url in links:
        assert url.startswith(prefix), url
        assert (ROOT / url.removeprefix(prefix)).is_file(), url


EXPRESSION = re.compile(r"\$\{\{(.*?)\}\}", re.S)


def test_no_expression_can_carry_an_events_text_into_the_run() -> None:
    """Anyone can file an issue on a public repository, so its title is untrusted.

    An expression here would be the only way the event payload reaches the called
    workflow, and every input is a literal, so the file holds none. The search spans line
    breaks, which a folded block such as the note's allows.
    """
    assert EXPRESSION.findall(WORKFLOW.read_text(encoding="utf-8")) == []


def test_the_expression_search_spans_line_breaks() -> None:
    """The control for the search above: a split expression is still found."""
    folded = yaml.safe_load("run: |\n  echo ${{\n    github.event.issue.title }}\n")
    assert [" ".join(e.split()) for e in EXPRESSION.findall(folded["run"])] == [
        "github.event.issue.title"
    ]
