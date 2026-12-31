"""``agent-bus wait``: block until one watched source has something new.

Every source is probed in its own child process with a hard timeout, so a
stalled ``ssh`` or ``gh`` can neither outlive the wait deadline nor delay the
other sources. A source that cannot be read is *unavailable*: that is never an
event, and its last good observation is kept until it can be read again.

The bus source peeks the caller's consumer cursor (it never acknowledges), so
anything still pending fires, including messages that arrived between turns.
The other sources compare against an observation: the first successful read
of this run, or the one saved in ``--state`` by an earlier run or by
``--arm``. Probe argv is built only from command-line arguments, never from
bus text or probe output.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from functools import partial
from pathlib import Path
from typing import IO, Any, Literal

from .core import BusError, emit, write_atomic

STATE_SCHEMA = "agent-bus/wait-state-v1"
# Exit status of the file probe's shell when the path does not exist.
MISSING_RC = 44
# Per source, not per label: a burst of comments never hides a review or a
# head change. Undelivered items stay beyond the saved observation.
MAX_EVENTS_PER_SOURCE = 20
DETAIL_LIMIT = 400
SSH_HOST = re.compile(r"[A-Za-z0-9_.%+@][A-Za-z0-9_.%+@-]*")
GH_REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
SSH_OPTIONS = (
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=10",
    "-o",
    "ServerAliveInterval=10",
    "-o",
    "ServerAliveCountMax=2",
)
GH_ITEM_JQ = '.[] | "\\(.id) \\(.user.login // "-") \\(.html_url // "-")"'
CI_GREEN = ("SUCCESS", "NEUTRAL", "SKIPPED")
CI_PENDING_STATES = ("PENDING", "EXPECTED", "")
CI_RED_STATES = ("FAILURE", "ERROR")
POLL_SECONDS = 0.1

EXIT_EVENT, EXIT_TIMEOUT, EXIT_ERROR = 0, 1, 2

# What --state keeps for one source. The shape belongs to that source's reader.
Observation = dict[str, Any]


class Unavailable(Exception):
    """This probe could not be read; not an event."""


@dataclass(frozen=True)
class Event:
    source: str
    kind: str
    detail: str
    data: dict[str, Any] = field(default_factory=dict[str, Any])


# The new events and the observation to keep (None: this source keeps none).
Reading = tuple[list[Event], Observation | None]


@dataclass(frozen=True)
class Source:
    """One probe: the command to run, and how to read its exit status and output.

    ``read`` gets the prior observation, or None when there is none yet; the
    reading then becomes the baseline and reports nothing.
    """

    key: str
    argv: list[str]
    read: Callable[[int, bytes, Observation | None], Reading]


def _clip(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= DETAIL_LIMIT else text[: DETAIL_LIMIT - 3] + "..."


def _more(label: str, kind: str, count: int) -> list[Event]:
    if count <= 0:
        return []
    detail = f"{count} more {kind} pending; they are next with --state"
    return [Event(label, "more", detail, {"kind": kind, "count": count})]


# -- the inbox -------------------------------------------------------------


def _bus_source(args: argparse.Namespace) -> Source:
    # The child must import this same package, even from a source tree.
    package_root = str(Path(__file__).resolve().parents[1])
    inherited = os.environ.get("PYTHONPATH")
    path = f"{package_root}{os.pathsep}{inherited}" if inherited else package_root
    argv = ["/usr/bin/env", f"PYTHONPATH={path}", sys.executable, "-m", "agent_bus", "inbox"]
    argv += ["--project", args.project, "--to", args.to_peer, "--consumer", args.consumer]
    argv += ["--json", *(["--actionable"] if args.actionable else ["--peek", "--batch"])]
    if args.state_root is not None:
        argv += ["--state-root", args.state_root]
    return Source(f"bus:{args.to_peer}:{args.consumer}", argv, _read_bus)


def _read_bus(rc: int, out: bytes, _prior: Observation | None) -> Reading:
    """Pending inbox entries; the whole peeked batch and its token, uncapped."""
    try:
        payload = json.loads(out)
    except ValueError as exc:
        raise Unavailable(f"inbox output unreadable (exit {rc})") from exc
    if rc != 0:
        raise Unavailable(f"inbox exit {rc}: {payload['issues']}")
    batch = payload["batch"]
    events = [_actionable_event(item, batch["recipient"]) for item in payload.get("actionable", [])]
    events += [_message_event(message) for message in payload.get("messages", [])]
    if events:
        events.append(Event("bus", "batch", f"token={batch['token']}", batch))
    return events, None


def _actionable_event(item: dict[str, Any], to_peer: str) -> Event:
    detail = (
        f"{item['sender']}->{to_peer} {item['kind']} {item['ref']} "
        f"newest={to_peer}:{item['newest_sequence']}"
    )
    if item["head"]:
        detail += f" head={item['head']}"
    return Event("bus", "actionable", _clip(detail), item)


def _message_event(message: dict[str, Any]) -> Event:
    detail = (
        f"{message['to']}:{message['sequence']} {message['from']}->{message['to']} "
        f"{message['kind']} {message['ref']}"
    )
    for name in ("verdict", "head", "note"):
        if name in message:
            detail += f" {name}={message[name]}"
    return Event("bus", "message", _clip(detail), message)


# -- GitHub ----------------------------------------------------------------


def _gh_items_source(gh: str, repo: str, label: str, path: str, kind: str) -> Source:
    argv = [gh, "api", "--paginate", f"repos/{repo}/{path}?per_page=100", "--jq", GH_ITEM_JQ]
    return Source(f"gh:{repo}:{label}:{kind}", argv, partial(_read_gh_items, label, kind))


def _read_gh_items(
    label: str, kind: str, rc: int, out: bytes, prior: Observation | None
) -> Reading:
    """New comments, reviews or review comments: ids above the highest seen."""
    # A nonzero exit can follow a partial page set: nothing from it counts.
    if rc != 0:
        raise Unavailable(f"gh exit {rc}")
    lines = [line for line in out.decode("utf-8", "replace").splitlines() if line.strip()]
    try:
        items = sorted((int(line.split(" ")[0]), _clip(line)) for line in lines)
    except ValueError as exc:
        raise Unavailable("gh output line has no numeric id") from exc
    if prior is None:
        return [], {"max_id": items[-1][0] if items else 0}
    fresh = [item for item in items if item[0] > prior["max_id"]]
    delivered = fresh[:MAX_EVENTS_PER_SOURCE]
    events = [Event(label, kind, detail, {"id": item_id}) for item_id, detail in delivered]
    events += _more(label, kind, len(fresh) - len(delivered))
    return events, {"max_id": delivered[-1][0]} if delivered else prior


def _pr_view_source(gh: str, repo: str, number: int, args: argparse.Namespace) -> Source:
    label = f"pr#{number}"
    fields = ["headRefOid", *["state"] * args.gh_state, *["statusCheckRollup"] * args.gh_checks]
    argv = [gh, "pr", "view", str(number), "-R", repo, "--json", ",".join(fields)]
    return Source(f"gh:{repo}:{label}:view", argv, partial(_read_pr_view, label, fields))


def _check_outcome(check: dict[str, Any]) -> Literal["pending", "failed", "passed"]:
    if "status" in check:
        if (check["status"] or "").upper() != "COMPLETED":
            return "pending"
        return "passed" if (check.get("conclusion") or "").upper() in CI_GREEN else "failed"
    state = (check.get("state") or "").upper()
    if state in CI_PENDING_STATES:
        return "pending"
    return "failed" if state in CI_RED_STATES else "passed"


def _parse_pr_view(fields: list[str], out: bytes) -> Observation:
    try:
        view = {name: json.loads(out)[name] for name in fields}
        if not all(type(view[k]) is str and view[k] for k in ("headRefOid", "state") if k in view):
            raise ValueError("the head and the state must be text")
        reading: Observation = {"head": view["headRefOid"]}
        if "state" in view:
            reading["state"] = view["state"]
        if "statusCheckRollup" in view:
            checks: list[dict[str, Any]] = view["statusCheckRollup"] or []
            outcomes = [_check_outcome(check) for check in checks]
            reading["ci_failed"] = "failed" in outcomes
            reading["ci_complete"] = bool(outcomes) and "pending" not in outcomes
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise Unavailable("gh pr view output unreadable") from exc
    return reading


def _read_pr_view(
    label: str, fields: list[str], rc: int, out: bytes, prior: Observation | None
) -> Reading:
    """The head sha, and optionally the PR state and the head's checks."""
    if rc != 0:
        raise Unavailable(f"gh exit {rc}")
    reading = _parse_pr_view(fields, out)
    if prior is None:
        return [], reading
    events: list[Event] = []
    head, prior_head = reading["head"], prior["head"]
    if head != prior_head:
        events.append(Event(label, "head", f"{prior_head}->{head}", reading))
    state, prior_state = reading.get("state"), prior.get("state")
    if state and prior_state and state != prior_state:
        events.append(Event(label, "state", f"{prior_state}->{state}", reading))
    # A first failure and the moment every check is terminal are two events
    # on one head; each fires once.
    reported = prior if head == prior_head else {}
    failed, complete = reading.get("ci_failed"), reading.get("ci_complete")
    if failed and not reported.get("ci_failed"):
        suffix = "" if complete else " (some still running)"
        data = {"checks": "failure", **reading}
        events.append(Event(label, "checks", f"failure head={head}{suffix}", data))
    if complete and not reported.get("ci_complete"):
        conclusion = "failure" if failed else "success"
        data = {"checks": "complete", "conclusion": conclusion, **reading}
        events.append(Event(label, "checks", f"complete {conclusion} head={head}", data))
    return events, reading


# -- files -----------------------------------------------------------------


def _read_lines(
    label: str, regex: re.Pattern[str], rc: int, out: bytes, prior: Observation | None
) -> Reading:
    """New complete lines (matching ``regex``) in a local or remote file.

    The observation is the matching-line count and the last matching line.
    A missing path is no records when nothing was observed yet, and otherwise
    keeps the prior observation. A file that no longer extends the observed
    lines was replaced: its matching lines after the last observed one (or all
    of them) are new.
    """
    if rc == MISSING_RC:
        return [], prior or {"count": 0, "last": None}
    if rc != 0:
        raise Unavailable(f"read exit {rc}")
    # An unterminated last line may still be being written.
    complete = out.decode("utf-8", "replace").split("\n")[:-1]
    lines = [line for line in complete if regex.search(line)]
    if prior is None:
        return [], _line_observation(lines)
    count, last = prior["count"], prior["last"]
    if _line_observation(lines[:count]) == prior:
        start = count
    elif last in lines:
        start = len(lines) - lines[::-1].index(last)
    else:
        start = 0
    delivered = lines[: start + MAX_EVENTS_PER_SOURCE]
    events = [Event(label, "line", _clip(line)) for line in delivered[start:]]
    events += _more(label, "line", len(lines) - len(delivered))
    # The observation ends at the last delivered line.
    return events, _line_observation(delivered)


def _line_observation(lines: list[str]) -> Observation:
    return {"count": len(lines), "last": lines[-1] if lines else None}


def _file_source(flag: str, spec: str, path_and_regex: str, remote: list[str]) -> Source:
    """``cat`` a file, here or behind the ``remote`` ssh command prefix."""
    path, _, pattern = path_and_regex.partition(":")
    if not path:
        raise BusError(f"--{flag}: empty path in {path_and_regex!r}")
    if "\n" in path or "\0" in path:
        raise BusError(f"--{flag}: path has a newline or NUL")
    try:
        regex = re.compile(pattern)
    except re.error as exc:
        raise BusError(f"--{flag}: invalid regex {pattern!r}: {exc}") from exc
    quoted = shlex.quote(path)
    script = f"test -e {quoted} || exit {MISSING_RC}; exec cat -- {quoted}"
    label = f"{flag}:{spec}"
    argv = [*remote, script] if remote else ["/bin/sh", "-c", script]
    return Source(label, argv, partial(_read_lines, label, regex))


# -- choosing sources ------------------------------------------------------


def _tool(name: str, env_name: str) -> str:
    found = shutil.which(os.environ.get(env_name) or name)
    if found is None:
        raise BusError(f"{name} not found on PATH")
    return found


def _github_sources(args: argparse.Namespace) -> list[Source]:
    wanted = args.gh_pr or args.gh_issue
    if wanted and not args.gh_repo:
        raise BusError("--gh-pr and --gh-issue need --gh-repo OWNER/REPO")
    if (args.gh_state or args.gh_checks) and not args.gh_pr:
        raise BusError("--gh-state and --gh-checks need --gh-pr")
    if args.gh_repo is not None and not GH_REPO.fullmatch(args.gh_repo):
        raise BusError(f"--gh-repo must be OWNER/REPO: {args.gh_repo!r}")
    if not wanted:
        return []
    repo = str(args.gh_repo)
    gh = _tool("gh", "AGENT_BUS_GH")
    sources: list[Source] = []
    for number in args.gh_pr:
        if number <= 0:
            raise BusError("--gh-pr takes a positive number")
        sources.append(_pr_view_source(gh, repo, number, args))
        for path, kind in (
            (f"issues/{number}/comments", "comment"),
            (f"pulls/{number}/reviews", "review"),
            (f"pulls/{number}/comments", "review-comment"),
        ):
            sources.append(_gh_items_source(gh, repo, f"pr#{number}", path, kind))
    for number in args.gh_issue:
        if number <= 0:
            raise BusError("--gh-issue takes a positive number")
        path = f"issues/{number}/comments"
        sources.append(_gh_items_source(gh, repo, f"issue#{number}", path, "comment"))
    return sources


def _ssh_source(ssh: str, spec: str) -> Source:
    host, separator, path_and_regex = spec.partition(":")
    if not separator or not SSH_HOST.fullmatch(host):
        raise BusError(f"--ssh must be HOST:PATH[:REGEX] with a plain host: {spec!r}")
    return _file_source("ssh", spec, path_and_regex, [ssh, *SSH_OPTIONS, "--", host])


def build_sources(args: argparse.Namespace) -> list[Source]:
    bus = [] if args.no_bus else [_bus_source(args)]
    observed = _github_sources(args)
    observed += [_file_source("file", spec, spec, []) for spec in args.file]
    ssh = _tool("ssh", "AGENT_BUS_SSH") if args.ssh else ""
    observed += [_ssh_source(ssh, spec) for spec in args.ssh]
    if len({source.key for source in observed}) != len(observed):
        raise BusError("a source is listed twice")
    if not bus and not observed:
        raise BusError("nothing to wait on")
    if not args.arm:
        return bus + observed
    if args.state is None:
        raise BusError("--arm needs --state")
    if not observed:
        raise BusError("--arm needs a --gh-*, --file or --ssh source")
    return observed


# -- polling ---------------------------------------------------------------


@dataclass
class _Child:
    proc: subprocess.Popen[bytes]
    out: IO[bytes]
    kill_at: float

    def kill(self) -> None:
        # Each probe leads its own process group; this kills only that group.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self.proc.pid, signal.SIGKILL)
        self.proc.wait()
        self.out.close()

    def output(self) -> bytes:
        with self.out:
            self.out.seek(0)
            return self.out.read()


@dataclass
class _Probe:
    """One source's schedule and, while a probe runs, its child process."""

    source: Source
    next_at: float
    child: _Child | None = None
    attempted: bool = False
    warned: str = ""

    def start(self, limit: float) -> None:
        now = time.monotonic()
        out = tempfile.TemporaryFile()  # noqa: SIM115 -- outlives this call; _Child closes it
        try:
            proc = subprocess.Popen(
                self.source.argv,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError as exc:
            out.close()
            self.attempted = True
            self.unavailable(f"cannot start probe: {exc}")
        else:
            self.child = _Child(proc, out, now + limit)

    def collect(self, child: _Child, observations: dict[str, Observation]) -> list[Event]:
        """Read a finished or overdue child; nothing while it is still running."""
        rc = child.proc.poll()
        if rc is None and time.monotonic() < child.kill_at:
            return []
        self.child, self.attempted = None, True
        if rc is None:
            child.kill()
            return self.unavailable("probe timed out")
        try:
            events, observation = self.source.read(
                rc, child.output(), observations.get(self.source.key)
            )
        except Unavailable as exc:
            return self.unavailable(str(exc))
        self.warned = ""
        if observation is not None:
            observations[self.source.key] = observation
        return events

    def unavailable(self, reason: str) -> list[Event]:
        if self.warned != reason:
            self.warned = reason
            print(f"agent-bus: wait: {self.source.key} unavailable: {reason}", file=sys.stderr)
        return []


def poll(
    sources: list[Source], observations: dict[str, Observation], args: argparse.Namespace
) -> list[Event]:
    """Probe until an event, the deadline, or (with ``--arm``) one read of each.

    Updates ``observations`` in place and returns the events found.
    """
    now = time.monotonic()
    deadline = now + args.timeout
    probes = [_Probe(source, next_at=now) for source in sources]
    events: list[Event] = []
    try:
        while not events and (now := time.monotonic()) < deadline:
            for probe in probes:
                due = now >= probe.next_at and not (args.arm and probe.attempted)
                if probe.child is None and due:
                    probe.next_at = now + args.interval
                    probe.start(min(args.probe_timeout, deadline - now))
            for probe in probes:
                if probe.child is not None:
                    events += probe.collect(probe.child, observations)
            if args.arm and all(probe.attempted for probe in probes):
                break
            if not events:
                time.sleep(max(0.0, min(POLL_SECONDS, deadline - time.monotonic())))
    finally:
        for probe in probes:
            if probe.child is not None:
                probe.child.kill()
    return events


# -- the command -----------------------------------------------------------


def load_state(path: Path) -> dict[str, Observation]:
    if not path.exists():
        return {}
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise BusError(f"invalid wait state {path}: {exc}") from exc
    match state:
        case {"schema": schema, "sources": dict()} if schema == STATE_SCHEMA:
            return state["sources"]
        case _:
            raise BusError(f"invalid wait state {path}: wrong schema")


def _save_state(path: Path, sources: dict[str, Observation]) -> bool:
    state = {"schema": STATE_SCHEMA, "sources": sources}
    payload = json.dumps(state, sort_keys=True, indent=1) + "\n"
    try:
        write_atomic(path, payload.encode(), ".wait-state.")
    except OSError as exc:
        print(f"agent-bus: wait: state not saved, events will repeat: {exc}", file=sys.stderr)
        return False
    return True


def _check_minimum(value: float, flag: str, minimum: float) -> None:
    if not minimum <= value < math.inf:
        raise BusError(f"{flag} must be finite and at least {minimum:g}")


def run_wait(args: argparse.Namespace) -> int:
    _check_minimum(args.timeout, "--timeout", 0)
    _check_minimum(args.interval, "--interval", 1)
    _check_minimum(args.probe_timeout, "--probe-timeout", 1)
    sources = build_sources(args)
    state_path = Path(args.state).expanduser() if args.state else None
    saved = load_state(state_path) if state_path else {}
    keys = {source.key for source in sources}
    observations = {} if args.arm else {key: saved[key] for key in keys & saved.keys()}
    events = poll(sources, observations, args)
    # Print before saving: a failed write to stdout leaves the saved
    # observations behind the undelivered events, so they repeat, not vanish.
    if args.arm:
        rc = _report_armed(sources, observations, as_json=args.json)
    else:
        rc = _report_events(events, args)
    if state_path and not _save_state(state_path, saved | observations):
        return EXIT_ERROR
    return rc


def _report_armed(
    sources: list[Source], observations: dict[str, Observation], *, as_json: bool
) -> int:
    for source in sources:
        armed = source.key in observations
        word = "ARMED" if armed else "UNAVAILABLE"
        emit({"armed": armed, "source": source.key}, f"{word} {source.key}", as_json=as_json)
    return EXIT_EVENT if len(observations) == len(sources) else EXIT_ERROR


def _report_events(events: list[Event], args: argparse.Namespace) -> int:
    for event in events:
        text = f"EVENT {event.source} {event.kind} {event.detail}"
        emit({"event": asdict(event)}, text, as_json=args.json)
    if events:
        return EXIT_EVENT
    emit({"timeout": args.timeout}, f"TIMEOUT after {args.timeout:g}s", as_json=args.json)
    return EXIT_TIMEOUT
