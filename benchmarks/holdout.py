"""Offline synthetic case suite. Run: python3 benchmarks/holdout.py [--details].

Task: identify current requests to change a public UI/help label from an old
term to "workspace". Exclude history, explicit denials, unrelated workspace
operations and alternatives to the target label. Use uncertain when the
request lacks intent/approval, the target or scope is not stated, or conflicting
directions remain unresolved.

The simple mapper is frozen separately from the case list, identical in both
arms, and does not consult the old label or the labels below. This benchmark
is hand-authored; it does not establish performance on real user data.
"""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent_mapreduce.runner import run

TASK = "Current public UI/help label replacement to 'workspace'."
LITERAL = "team space"
VERDICTS = ("match", "no_match", "uncertain")

# Generic editorial cues, frozen before writing/scoring the cases. The rule
# doesn't try to infer the object, timing or scope of every command.
EDIT = re.compile(r"\b(?:rename|replace|change|switch|use|label|update|retitle|call)\b", re.I)
TARGET = re.compile(r"\bworkspace\b", re.I)
DIRECTION = re.compile(r"\b(?:to|with|as)\b", re.I)
DENIED = re.compile(r"\b(?:do not|don't|never|already|previously|formerly)\b", re.I)
AMBIGUOUS = re.compile(r"\?|\b(?:maybe|if|might|proposed|consider)\b", re.I)


class FrozenRules:
    def map(self, items, task):
        rows = []
        for item in items:
            text = item["text"]
            edit, target = EDIT.search(text), TARGET.search(text)
            if DENIED.search(text):
                verdict, reason, quote = "no_match", "Resolved or negated by a literal cue.", ""
            elif edit and AMBIGUOUS.search(text):
                verdict, reason, quote = "uncertain", "Edit cue with a question or condition.", ""
            elif edit and target and DIRECTION.search(text):
                verdict, reason, quote = "match", "Edit cue, target word and direction cue.", target[0]
            elif edit and (target or AMBIGUOUS.search(text)):
                verdict, reason, quote = "uncertain", "Edit intent or target is incomplete under these rules.", ""
            else:
                verdict, reason, quote = "no_match", "No complete edit/target signal.", ""
            rows.append(dict(id=item["id"], verdict=verdict, reason=reason, evidence=quote))
        return rows


# The reference labels encode the task above, not the mapper's cues. No rows are
# sampled, duplicated by template interpolation, or sourced from the model.
CASES = {
    "match": """
Replace “Team Space” with “Workspace” in the main navigation.
Rename the “Team Space” tab to “Workspace” on the public dashboard.
Change every “team space” heading in the getting-started guide to “workspace”.
Switch the footer help link from Team Space to Workspace.
Use “Workspace” as the new name for Team Space in the left sidebar.
The onboarding screenshot needs a new label: “Workspace” where it currently says “Team Space”.
Call the Team Space settings page “Workspace” in the next copy update.
Update the Help Center label Team Space to Workspace today.
Swap Team Space for Workspace in the invitation dialog.
We need “Workspace” instead of “Team Space” on the public landing page.
Retitle the Team Space overview article as “Workspace”.
Correct the public page title: Team Space → Workspace.
Please replace the inline label team space with workspace in the help popover.
The breadcrumb should say Workspace, not Team Space.
Workspace is the approved wording; roll it out in place of Team Space in the tour.
Set “Workspace” wherever the account switcher currently prints “Team Space”.
Team Space → Workspace, public navigation only. Ship the text change.
The banner still reads “Team Space”. Put “Workspace” there before shipping.
Please change the dashboard section title from team space to workspace.
The help screenshot shows TEAM SPACE over the tiles; substitute WORKSPACE.
Rename the public label “group hub” to “workspace”.
Change “Shared Area” to “Workspace” in the navigation for every customer.
Use “Workspace” as the replacement heading in the introductory guide, where it says “Collaboration Room”.
Please replace the sidebar’s old heading with “Workspace”.
The area picker should read “Workspace” instead of “Group Area”.
Put “Workspace” on the button that currently says “Team Hub”.
The heading above your project list is now approved as “Workspace”; swap out the old label.
Remove “Our Group” from the home tab. Its replacement is “Workspace”.
The title on the access tutorial should be “Workspace” rather than “Shared Area”.
Retitle “Project Home” to “Workspace” in the visible menu, but leave the URL alone.
The user guide currently calls this the “space for the team”. Make the visible name “Workspace”.
Change the window title to “Workspace”; leave settings and permissions untouched.
Use the term workspace as the customer-facing replacement for “Collaboration Area”.
Rewrite the step heading as “Workspace” in the support article today.
Label the toggle panel “Workspace” instead of its current caption.
Before launch, revise the top-level menu to show “Workspace” in place of “Group Hub”.
The screenshot label “Team-Space” needs to become “Workspace”.
Rename “TeamSpace” to “Workspace” in the web header.
Public help now uses Workspace. Bring the web menu in line by replacing its outdated “Shared Hub” label.
Copy change only: render “Workspace” on the control that currently reads “Area”.
""",
    "no_match": """
Release history: We renamed “Team Space” to “Workspace” in version 2.0.
The team space is down, so I cannot open the workspace.
Do not change the Team Space label to Workspace in the public guide.
The team space shows the wrong owner; fix permissions.
Workspace previously replaced Team Space. The migration was completed last June.
Use the Team Space button to create a workspace.
Change the background color of the workspace shown on the Team Space page.
I can switch from Team Space to Workspace using the account menu.
The Team Space guide explains how to create a workspace.
Keep “Team Space” as the label; “Workspace” is not the approved wording.
Rename our individual Team Space from “Acme” to “Pilot”, without changing any UI strings.
Email me the Team Space changelog; no edits needed.
The video shows Team Space in the old UI and Workspace in the new UI.
We decided to keep Team Space until this proposal is canceled entirely.
Rename Team Space to “Project Hub” in all public copy.
Team Space is our default folder name rather than the user interface label.
Please undo the draft rename: restore “Team Space” in place of “Workspace”.
The Team Space header has a typo in the help link text, not in its title.
Customers complain they cannot get from the Team Space to their personal workspace.
Retitle our internal Team Space planning file as “Q4 progress”.
Update workspace permissions to allow guests to view the dashboard.
Please replace the workspace logo with the product favicon.
Change the workspace title from “Research” to “Research Archive” in my own account.
Use “Workspace Settings” as the title of the new billing page.
The Workspace label is truncated on mobile; increase its width.
“Workspace” is the glossary definition for a shared project area.
Rename the public header to “Project Hub”, not “Workspace”.
Use workspace as the value of the backend event type.
Archive the workspace and move all its notes into the project.
Use the current workspace title as the name of the export file.
Someone wrote Workspace in the help panel last month; that was fixed.
Please add a support note about copying a workspace link.
Change the notification channel to the workspace bot.
The old guide called it a group hub. Workspace is the current published name.
Switch the support contact from the workspace administrator to the account owner.
The public guide uses Workspace already; change only the broken image.
Change the spelling of “workspaces” in the glossary example, not the product label.
Export the workspace roster as a CSV and attach it to the internal issue.
Label this internal staging deployment “Workspace” for our tests.
Workspace is a folder of draft screenshots, not the name of a customer-facing thing.
""",
    "uncertain": """
Should we change Team Space to Workspace in the settings panel?
Maybe replace Team Space with Workspace if Product signs off.
Rebranding proposal: Team Space or Workspace? Waiting for the decision.
Would Workspace sound better than Team Space in onboarding?
Team Space → Workspace? This is only a brainstorm.
Please consider changing Team Space to Workspace, but do not publish yet.
The copy review mentions Team Space and Workspace but has no replacement direction.
If approval comes through, update the Team Space heading to Workspace.
Rename Team Space to Workspace in the mockup? Ask design first.
We might use “Workspace” as the label instead of Team Space.
Draft notes say either “Team Space” or “Workspace”; confirm which.
Team Space appears in public help. I think Workspace is the proposed wording, not sure.
Please change the Team Space title to the newly approved name (not in this note).
Rename Team Space in help once Legal confirms whether Workspace is acceptable.
“Team Space” → “Workspace” in public help, or only in the training deck? Scope undecided.
We could call Team Space “Workspace”, pending comms signoff.
One stakeholder wants to replace Team Space with Workspace; another says hold the copy.
Use Workspace instead of Team Space in the sidebar if the pilot includes external accounts; audience not confirmed.
Team Space and Workspace are both approved translations, but which belongs in the menu is pending.
There is an open question about whether to rename Team Space in the printed guide; no target listed.
Should we rename the old heading to “Workspace” for the public guide?
Maybe use Workspace as the new name for the top-level product area.
The release copy needs a title change, but the final wording is missing.
Change the public heading to the approved term once somebody confirms it.
If users respond well in the test, replace “Group Hub” with “Workspace”.
We might retitle the shared area “Workspace”, but the current ticket is exploratory.
“Workspace” or “Project Hub” for the public menu? No choice has been made.
The designer proposed “Workspace” in place of the current label, not sure it was approved.
Please update the workspace-facing instructions to reflect whichever label is approved.
There are two contradictory requests: rename the area Workspace or leave the text unchanged.
Replace the old menu wording with Workspace if that is the English string; locale is unresolved.
Use “Workspace” as a replacement? I cannot tell which screen the reviewer meant.
The note says “rename the shared area”; it does not name the replacement.
Is the change to Workspace a copy edit or a request to rename our actual instance?
Hold the label until the accessibility team confirms whether Workspace is the final phrase.
The footer should maybe say Workspace, but do not treat this message as approval.
“Workspace” is penciled in for the navigation; the final copy decision is open.
Update the portal with the approved “Workspace” copy, unless the ticket is only for the prototype; scope is open.
Someone left “workspace” in the margin next to the heading, with no instruction.
Consider calling the shared area Workspace after the customer research readout.
""",

}


def fixture():
    rows, labels = [], {}
    for label, block in CASES.items():
        for text in block.strip().splitlines():
            key = f"case-{len(rows) + 1:03}"
            rows.append(dict(id=key, text=text))
            labels[key] = label
    if len(rows) != 120 or len({row["text"] for row in rows}) != 120:
        raise ValueError("Expected 120 distinct fixed cases")
    if Counter(labels.values()) != dict.fromkeys(VERDICTS, 40):
        raise ValueError("Expected 40 reference cases per verdict")
    return rows, labels


def ratio(numerator, denominator):
    return round(numerator / denominator, 4) if denominator else None


def measure(data, directory, selector, labels, include_details):
    cfg = dict(backend="offline-holdout-rules-v1", task=TASK, model=None, keyword=None,
               shard_size=10, select=selector, limit=None, offset=0)
    report = run(data, directory, cfg, FrozenRules(), workers=2, retries=0, resume=False)
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    selected = {key for shard in manifest["shards"] for key in shard["ids"]}
    outputs = [json.loads(line) for line in
               (directory / "results.jsonl").read_text(encoding="utf-8").splitlines()]
    predicted = {row["id"]: row["verdict"] for row in outputs}
    if (not report["complete"] or report["missing_ids"] or set(predicted) != selected
            or set(predicted) - labels.keys() or len(outputs) != len(predicted)
            or len(predicted) != report["processed"]):
        raise RuntimeError("Failed to account exactly for selected cases")

    gold_matches = {key for key, label in labels.items() if label == "match"}
    positives = {key for key, label in predicted.items() if label == "match"}
    abstained = {key for key, label in predicted.items() if label == "uncertain"}
    true_positive = len(positives & gold_matches)
    confusion = {gold: dict.fromkeys((*VERDICTS, "not_selected"), 0) for gold in VERDICTS}
    for key, gold in labels.items():
        confusion[gold][predicted.get(key, "not_selected")] += 1

    result = {
        "selector": selector or "(none)",
        "selected": report["selected"],
        "processed": report["processed"],
        "total": report["total"],
        "coverage_of_selected": report["coverage"],
        "coverage_of_corpus": ratio(len(predicted), len(labels)),
        "positive_selector_recall": ratio(len(selected & gold_matches), len(gold_matches)),
        "positive_precision": ratio(true_positive, len(positives)),
        "positive_recall_selected": ratio(true_positive, len(selected & gold_matches)),
        "positive_recall_corpus": ratio(true_positive, len(gold_matches)),
        "abstentions": len(abstained),
        "abstentions_on_true_positives": len(abstained & gold_matches),
        "abstention_rate_processed": ratio(len(abstained), len(predicted)),
        "three_class_agreement_on_processed": ratio(
            sum(predicted[key] == labels[key] for key in predicted), len(predicted)),
        "confusion_by_reference_label": confusion,
        "missed_positive_ids": sorted(gold_matches - positives),
        "true_positive_ids_excluded_by_selector": sorted(gold_matches - selected),
    }
    if include_details:
        result["predictions"] = {key: predicted.get(key, "not_selected") for key in labels}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--details", action="store_true", help="include case text, labels and verdicts")
    args = parser.parse_args()
    rows, labels = fixture()
    source = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode("utf-8")
    labeled = json.dumps([(row, labels[row["id"]]) for row in rows], ensure_ascii=False,
                         separators=(",", ":")).encode("utf-8")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)
        data = path / "holdout.jsonl"
        data.write_bytes(source)
        literal = measure(data, path / "literal", LITERAL, labels, args.details)
        broad = measure(data, path / "broad", "", labels, args.details)
        if args.details:
            if any(broad["predictions"][key] != label
                   for key, label in literal["predictions"].items() if label != "not_selected"):
                raise RuntimeError("Selection unexpectedly changed the deterministic mapper")
    summary = {
        "task": TASK,
        "fixture_sha256": hashlib.sha256(source).hexdigest(),
        "labeled_fixture_sha256": hashlib.sha256(labeled).hexdigest(),
        "reference_counts": dict(Counter(labels.values())),
        "interpretation": "A match prediction is positive; gold uncertain is not a confirmed "
                          "positive. A true match that is filtered out or abstained on is missed "
                          "in corpus recall. Coverage counts returned verdicts, including uncertain.",
        "limitation": "120 unique hand-authored, class-balanced cases with one reference annotator; "
                      "not an independent sample of production traffic, a model evaluation or a "
                      "claim that broad selection globally improves accuracy. Both arms use the "
                      "same frozen, intentionally weak local rules.",
        "literal": literal,
        "broad": broad,
    }
    if args.details:
        summary["cases"] = [{**row, "reference": labels[row["id"]]} for row in rows]
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
