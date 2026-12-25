"""What to do when an automatic refresh stops, and whom to tell. No database, no network: the app hands in facts."""

from __future__ import annotations

import json
from collections.abc import Callable, Collection, Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, NamedTuple

# A new list of genomes is started this long after a refresh failed. After the last one the next ordinary date counts.
NEW_LIST_AFTER = (timedelta(hours=3), timedelta(hours=24), timedelta(hours=24))
SAME_STEP_AFTER = timedelta(hours=2)
FOLLOW_UP_AFTER = timedelta(minutes=15)
PUBLISH_AGAIN_AFTER = timedelta(hours=6)
TOO_LONG = timedelta(hours=12)
REMIND_AFTER = timedelta(days=3)
STEP_NAMES = {
    "inventory": "reading the list of genomes from NCBI", "metadata_seed": "reusing labels we already have", "metadata_fetch": "reading and labelling the new genomes",
    "partitions": "building the taxonomy", "publish": "publishing the new data",
}


class Step(NamedTuple):
    action: str  # "new", "same", "follow" or "publish"
    stage: str
    due: datetime


def next_step(state: Mapping[str, Any] | None) -> Step | None:
    """The next thing to do for the latest refresh, or None when it is running, published, or somebody else's.

    state: automatic, active, published, publish_wanted, tries, inventory {status, finished_at}, stages [{stage, status, finished_at}].
    """
    if not state or not state.get("automatic") or state.get("active") or state.get("published"):
        return None
    inventory, stages = state["inventory"], state.get("stages") or []

    def new_list(since: datetime) -> Step | None:
        tries = max(1, int(state.get("tries") or 1))
        return Step("new", "inventory", since + NEW_LIST_AFTER[tries - 1]) if tries <= len(NEW_LIST_AFTER) else None

    if inventory["status"] == "failed":
        return new_list(inventory["finished_at"])
    if inventory["status"] != "completed":
        return None
    if not stages:
        return Step("follow", "inventory", inventory["finished_at"] + FOLLOW_UP_AFTER)
    last = stages[-1]
    if last["status"] == "failed":
        # A genome that NCBI withdrew after the list was read fails every time, so the second failure asks for a new list.
        if sum(item["stage"] == last["stage"] and item["status"] == "failed" for item in stages) < 2:
            return Step("same", last["stage"], last["finished_at"] + SAME_STEP_AFTER)
        return new_list(last["finished_at"])
    if last["status"] != "completed":
        return None
    if last["stage"] != "partitions":
        return Step("follow", last["stage"], last["finished_at"] + FOLLOW_UP_AFTER)
    return Step("publish", "publish", last["finished_at"] + PUBLISH_AGAIN_AFTER) if state.get("publish_wanted") else None


def readable(moment: datetime) -> str:
    return f"{moment.astimezone(timezone.utc):%d %B %Y, %H:%M} UTC".lstrip("0")


def refresh_problem(state: Mapping[str, Any] | None, now: datetime, regular_date: datetime | None) -> str:
    """One text for the reader of the message; empty when all is well."""
    if not state or not state.get("automatic"):
        return ""
    if state.get("active"):
        started = state.get("requested_at")
        return f"The refresh that started on {readable(started)} has been running for more than {int(TOO_LONG.total_seconds() // 3600)} hours." if started and now - started > TOO_LONG else ""
    if state.get("published"):
        late = regular_date is not None and now > regular_date + timedelta(hours=6)
        return f"The refresh planned for {readable(regular_date)} has not started." if late else ""
    failed = [{"stage": "inventory", **state["inventory"]}, *(state.get("stages") or [])][-1]
    step = next_step(state)
    if failed["status"] == "failed":
        text = f"The refresh of {readable(state['requested_at'])} stopped while {STEP_NAMES.get(failed['stage'], failed['stage'])}. Reason: {short_reason(failed.get('error'))}"
        if step:
            again = "It starts again from a new list" if step.action == "new" else "The same step is repeated"
            return f"{text} {again} at {readable(step.due)}."
        return f"{text} It was tried {state.get('tries')} times. " + (f"The next try is the ordinary one on {readable(regular_date)}." if regular_date else "It is not tried again by itself.")
    if step and step.action == "publish" and now > step.due:
        return f"The refresh of {readable(state['requested_at'])} is finished but did not pass the checks before publishing. The site keeps showing the earlier data."
    if step and step.action == "follow" and now > step.due + timedelta(hours=1):
        return f"The refresh of {readable(state['requested_at'])} stopped after {STEP_NAMES.get(step.stage, step.stage)}; the next step does not start."
    return ""


def short_reason(error: Any) -> str:
    lines = [line.strip() for line in str(error or "").splitlines() if line.strip()]
    text = (lines[-1] if lines else "not recorded").split(" for url:")[0]
    return text[:240].rstrip(".") + "."


class AlertBook:
    """Which problems are open and when each was last mailed, in one small file."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        try:
            saved = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            saved = {}
        self.open: dict[str, dict[str, str]] = saved if isinstance(saved, dict) else {}

    def update(self, problems: Mapping[str, str], now: datetime, send: Callable[[str, list[str]], None], undecided: Collection[str] = ()) -> list[str]:
        """Mail new problems, remind every few days, and say when one is over. What could not be mailed is tried again next time.

        An undecided problem, such as a failed refresh that is being repeated, is neither mailed again nor called solved.
        """
        mailed, book = [], dict(self.open)
        for key, text in problems.items():
            known = book.get(key)
            if known and now - datetime.fromisoformat(known["mailed_at"]) < REMIND_AFTER:
                continue
            first = known["since"] if known else now.isoformat()
            send("FetchM: something needs attention" if not known else "FetchM: still not solved", [text, "", f"First seen: {readable(datetime.fromisoformat(first))}."])
            book[key] = {"since": first, "mailed_at": now.isoformat(), "text": text}
            mailed.append(key)
            self._save(book)
        for key in [key for key in book if key not in problems and key not in undecided]:
            send("FetchM: solved", [f"This is over: {book[key]['text']}"])
            del book[key]
            mailed.append(key)
            self._save(book)
        return mailed

    def _save(self, book: dict[str, dict[str, str]]) -> None:
        self.open = dict(book)
        draft = self.path.with_suffix(".tmp")
        draft.write_text(json.dumps(book, indent=2, sort_keys=True), encoding="utf-8")
        draft.replace(self.path)
