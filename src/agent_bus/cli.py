from __future__ import annotations

import argparse
import os
import subprocess
import sys
from collections.abc import Callable
from typing import Any

from .core import (
    FULL_HEAD,
    HOST_ACTIONS,
    OPTIONAL,
    ActionableItem,
    Bus,
    BusError,
    InboxBatch,
    Message,
    canonical_json,
    emit,
    emit_json,
    poll_ticks,
)
from .wait import run_wait

AUTO_HEAD_KINDS = ("ask-ready", "verdict")
GIT_LOCATION_ENV = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_NAMESPACE",
)
COMPACT_FIELDS = (
    "verdict",
    "head",
    "prev_head",
    "depends_on",
    "host",
    "action",
    "pid",
    "pgid",
    "count",
    "lock",
    "rearm",
    "rc",
    "receipt",
    "reason",
    "ledger",
    "reply_to",
    "supersedes",
)

WAIT_DESCRIPTION = """\
Block until one source has something new, print it, and exit:
0 an event, 1 the timeout, 2 an error.

The call returns only into a turn that is still running (a blocking tool call).
A turn that has already ended needs an external wake; this never wakes it.

Sources (each probed in its own child with a hard timeout bounded by the
deadline; a probe that fails or stalls is unavailable, never an event):
  bus         messages still pending for --to/--consumer (peeked, never acked,
              so messages from between turns fire). Every pending message and
              the batch token are printed; ack that token after handling them.
              With --actionable only actionable items print, but the token
              still covers the whole pending batch, chatter included.
  --gh-pr N   a comment, review or review comment id above the highest seen, a
              new head sha; with --gh-state a closed/merged/reopened PR; with
              --gh-checks "checks failure" on the observed head's first failed
              check and "checks complete <conclusion>" once all are terminal
  --gh-issue N  a comment id above the highest seen
  --file PATH[:REGEX], --ssh HOST:PATH[:REGEX]
              a complete line matching REGEX (Python re; every line without one)
              beyond the last observed one. Matching runs locally; the path is
              shell-quoted for the remote shell and may not contain ':'.

Non-bus sources start from --state when it holds an observation, else from
their first good read. To lose nothing between turns, run with --arm before
checking PRs and files, then wait with the same --state. A non-bus source
prints at most 20 items per call plus a "more" line; --state saves only what
was printed, so the next call prints the rest.
"""


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent-bus",
        description="Local, untrusted pointer signaling between agent harnesses",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    def command(
        name: str, run: Callable[[Bus, argparse.Namespace], int], summary: str
    ) -> argparse.ArgumentParser:
        added = commands.add_parser(name, help=summary)
        added.set_defaults(run=run)
        added.add_argument(
            "--project", required=True, help="project directory (Git is not required)"
        )
        added.add_argument(
            "--state-root", help="managed state root (defaults outside project repositories)"
        )
        return added

    command("init", _init, "initialize private state for a project")
    _add_send_options(command("send", _send, "append one pointer message"))
    inbox = command("inbox", _inbox, "inbox untrusted pointer messages")
    _add_consumer_options(inbox)
    inbox.add_argument("--json", action="store_true")
    inbox.add_argument(
        "--peek", action="store_true", help="read without advancing this consumer cursor"
    )
    inbox.add_argument(
        "--batch",
        action="store_true",
        help="return one peek envelope with a batch acknowledgement token",
    )
    inbox.add_argument(
        "--actionable",
        action="store_true",
        help="show a compact unresolved view without advancing the cursor",
    )
    watch = command("watch", _watch, "watch untrusted pointer messages")
    _add_consumer_options(watch)
    watch.add_argument("--json", action="store_true")
    watch.add_argument("--timeout", type=float, help="maximum seconds to observe")
    watch.add_argument(
        "--actionable",
        action="store_true",
        help="emit only when the cursor-neutral actionable set changes",
    )
    wait = command("wait", _wait, "block until the inbox, a PR, an issue or a file has news")
    wait.description = WAIT_DESCRIPTION
    wait.formatter_class = argparse.RawDescriptionHelpFormatter
    _add_wait_options(wait)
    status = command("status", _status, "show state size and project ID")
    status.add_argument("--to", dest="to_peer", help="recipient for consumer-lag detail")
    status.add_argument("--consumer", help="consumer for consumer-lag detail")
    status.add_argument("--json", action="store_true")
    ack = command("ack", _ack, "advance one consumer through an exact processed sequence")
    _add_consumer_options(ack)
    target = ack.add_mutually_exclusive_group(required=True)
    target.add_argument("--through", type=int, help="last sequence successfully processed")
    target.add_argument("--batch", help="token returned by inbox --peek --batch")
    ack.add_argument("--json", action="store_true")
    log = command("log", _log, "merge all directions without advancing cursors")
    log.add_argument("--follow", action="store_true")
    log.add_argument(
        "--ref",
        help="show one thread: a ref, a PR URL, or a PR number; "
        "verdicts the thread moved away from are marked STALE",
    )
    log.add_argument("--timeout", type=float, help="bounded follow duration in seconds")
    log.add_argument("--poll-interval", type=float, default=1.0)
    log.add_argument("--json", action="store_true")
    doctor = command("doctor", _doctor, "check private state and logs")
    doctor.add_argument("--json", action="store_true")
    return parser


def _add_consumer_options(command: argparse.ArgumentParser) -> None:
    command.add_argument("--to", dest="to_peer", required=True, help="recipient agent ID")
    command.add_argument("--consumer", required=True)


def _add_send_options(send: argparse.ArgumentParser) -> None:
    send.add_argument("--from", dest="from_peer", required=True, help="sender agent ID")
    send.add_argument("--to", dest="to_peer", required=True, help="recipient agent ID")
    send.add_argument("--kind", required=True)
    send.add_argument("--ref", required=True)
    send.add_argument(
        "--head",
        help="full 40-hex commit sha the message is "
        "about; auto-filled from git rev-parse HEAD of the current "
        "directory for ask-ready/verdict when omitted",
    )
    send.add_argument("--verdict", help="PASS or HOLD on a verdict")
    send.add_argument("--ledger", help=argparse.SUPPRESS)  # deprecated
    send.add_argument("--note", help="one or two sentences; evidence lives at --ref")
    send.add_argument("--reply-to")
    send.add_argument("--supersedes")
    send.add_argument("--seen-peer-sequence", type=int)
    coordination = send.add_argument_group(
        "coordination fields (0.4.0; the recipient must run 0.4.0 or later)"
    )
    coordination.add_argument(
        "--depends-on", help="ask-ready: ref or PR number that needs a PASS first"
    )
    coordination.add_argument("--prev-head", help="head-moved: the sha the thread moved away from")
    coordination.add_argument("--reason", help="head-moved: short reason")
    coordination.add_argument("--host", help="host: machine name")
    coordination.add_argument("--action", choices=sorted(HOST_ACTIONS), help="host: transition")
    coordination.add_argument("--pid", type=int, help="host: process id")
    coordination.add_argument("--pgid", type=int, help="host: process group")
    coordination.add_argument("--lock", help="host: lock path")
    coordination.add_argument("--count", type=int, help="host: a count, for example shards")
    coordination.add_argument(
        "--rearm", help="host: the command that re-arms the job (text, never run)"
    )
    coordination.add_argument("--rc", type=int, help="run-ended/result-ready: exit status")
    coordination.add_argument("--receipt", help="run-ended/result-ready: receipt path")
    send.add_argument(
        "--strict",
        action="store_true",
        help="refuse instead of warning on contract slips (also AGENT_BUS_STRICT=1)",
    )
    send.add_argument(
        "--no-auto-head",
        action="store_true",
        help="never fill --head from the current git checkout",
    )
    send.add_argument(
        "--assume-peer-upgraded",
        action="store_true",
        help="send coordination fields even though the recipient has not "
        "been seen reading with agent-bus 0.4.0+",
    )
    send.add_argument(
        "--once", action="store_true", help="suppress a semantic duplicate in the recent window"
    )
    send.add_argument("--dedupe-window", type=int, default=20)
    send.add_argument("--json", action="store_true")


def _add_wait_options(wait: argparse.ArgumentParser) -> None:
    wait.add_argument("--to", dest="to_peer", help="recipient agent ID (the bus source)")
    wait.add_argument("--consumer", help="consumer cursor to peek (never advanced)")
    wait.add_argument(
        "--actionable",
        action="store_true",
        help="fire on pending actionable items, not every pending message",
    )
    wait.add_argument("--no-bus", action="store_true", help="do not watch the inbox")
    wait.add_argument("--gh-repo", help="OWNER/REPO for --gh-pr and --gh-issue")
    wait.add_argument(
        "--gh-pr",
        type=int,
        action="append",
        default=[],
        metavar="N",
        help="new comment, review, review comment or head sha",
    )
    wait.add_argument(
        "--gh-issue", type=int, action="append", default=[], metavar="N", help="new issue comment"
    )
    wait.add_argument(
        "--gh-state",
        action="store_true",
        help="also fire when a --gh-pr is closed, merged or reopened",
    )
    wait.add_argument(
        "--gh-checks", action="store_true", help="also fire when a --gh-pr head's checks finish"
    )
    wait.add_argument(
        "--file",
        action="append",
        default=[],
        metavar="PATH[:REGEX]",
        help="new complete line (matching REGEX) in a local file",
    )
    wait.add_argument(
        "--ssh",
        action="append",
        default=[],
        metavar="HOST:PATH[:REGEX]",
        help="the same for a file on HOST, read with ssh cat",
    )
    wait.add_argument("--state", metavar="PATH", help="observations to start from and save on exit")
    wait.add_argument(
        "--arm",
        action="store_true",
        help="record one observation of each non-bus source in --state, then exit",
    )
    wait.add_argument(
        "--timeout",
        type=float,
        default=3600.0,
        help="wall-clock bound on the whole wait, probes included (default 3600)",
    )
    wait.add_argument(
        "--interval",
        type=float,
        default=30.0,
        help="seconds between probes of one source (default 30, minimum 1)",
    )
    wait.add_argument(
        "--probe-timeout", type=float, default=30.0, help="hard cap on one probe (default 30)"
    )
    wait.add_argument("--json", action="store_true")


def _annotations(message: Message) -> dict[str, Any]:
    annotations: dict[str, Any] = {}
    if message.stale_premise:
        annotations["stale_premise"] = message.present(
            ("seen_peer_sequence", "peer_sequence_at_send")
        )
    if message.duplicate_suppressed:
        annotations["duplicate_suppressed"] = True
    if message.stale_head is not None:
        annotations["stale_verdict"] = {"head_moved_to": message.stale_head}
    if message.warnings:
        annotations["warnings"] = message.warnings
    return {"annotations": annotations} if annotations else {}


def _show_message(message: Message, *, as_json: bool) -> None:
    payload = {"message": message.as_dict(), **_annotations(message)}
    emit(payload, canonical_json(payload), as_json=as_json)


def _show_log_line(message: Message, *, as_json: bool) -> None:
    line = (
        f"{message.ts[11:19]} {message.from_peer}->{message.to_peer} {message.kind} {message.ref}"
    )
    for name, value in message.present(COMPACT_FIELDS).items():
        line += f" {name}={value}"
    if message.stale_head is not None:
        line += f" STALE(head-moved-to={message.stale_head})"
    if message.stale_premise:
        seen, available = message.seen_peer_sequence, message.peer_sequence_at_send
        line += f" STALE(seen={seen},available={available})"
    emit({"message": message.as_dict(), **_annotations(message)}, line, as_json=as_json)


def _show_batch(
    entries: dict[str, list[Message]] | dict[str, list[ActionableItem]],
    issues: list[str],
    batch: InboxBatch | None,
    *,
    as_json: bool,
    **extra: bool,
) -> int:
    payload = {
        **{name: [entry.as_dict() for entry in listed] for name, listed in entries.items()},
        "issues": issues,
        "batch": batch.as_dict() if batch else None,
        **extra,
    }
    emit(payload, canonical_json({"status": "NON_AUTHORITATIVE", **payload}), as_json=as_json)
    return _exit_code(issues)


def _show_messages(messages: list[Message], issues: list[str], *, as_json: bool) -> int:
    for message in messages:
        _show_message(message, as_json=as_json)
    for issue in issues:
        if as_json:
            emit_json({"issue": issue})
        else:
            _warn_issue(issue)
    return _exit_code(issues)


def _warn_issue(issue: str) -> None:
    print(f"NON_AUTHORITATIVE issue: {issue}", file=sys.stderr)


def _exit_code(issues: list[str]) -> int:
    return 2 if issues else 0


def _git_head() -> str | None:
    """The checked-out commit of the current directory, if it is a repo.

    A fixed argv that never includes bus text; the only other subprocesses
    are the probes of ``wait``, built from its own arguments. It is a
    convenience for the sender's own checkout and nothing else; pass --head
    when the reviewed commit lives elsewhere.
    """
    # An inherited GIT_DIR/GIT_WORK_TREE would select another repository;
    # the head of the current directory is the only one this means.
    env = {key: value for key, value in os.environ.items() if key not in GIT_LOCATION_ENV}
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
            env=env,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    head = completed.stdout.strip()
    return head if FULL_HEAD.fullmatch(head) else None


def _init(bus: Bus, _args: argparse.Namespace) -> int:
    bus.init()
    print(f"initialized {bus.project_id} at {bus.state_dir}")
    return 0


def _send(bus: Bus, args: argparse.Namespace) -> int:
    optional = {
        name: value for name, value in vars(args).items() if name in OPTIONAL and value is not None
    }
    if "head" not in optional and args.kind in AUTO_HEAD_KINDS and not args.no_auto_head:
        head = _git_head()
        if head is not None:
            optional["head"] = head
            print(
                f"agent-bus: --head auto-filled from git rev-parse HEAD in {os.getcwd()}: "
                f"{head} (pass --head if the {args.kind} is about another checkout)",
                file=sys.stderr,
            )
    message = bus.send(
        args.from_peer,
        args.to_peer,
        args.kind,
        args.ref,
        once=args.once,
        dedupe_window=args.dedupe_window,
        strict=args.strict or None,
        assume_peer_upgraded=args.assume_peer_upgraded,
        **optional,
    )
    for warning in message.warnings:
        print(f"agent-bus: warning: {warning}", file=sys.stderr)
    _show_message(message, as_json=args.json)
    return 0


def _inbox(bus: Bus, args: argparse.Namespace) -> int:
    if args.actionable:
        if args.peek:
            raise BusError("--actionable is already cursor-neutral; omit --peek")
        items, issues, batch = bus.actionable_inbox(args.to_peer, args.consumer)
        return _show_batch({"actionable": items}, issues, batch, as_json=args.json)
    if args.batch:
        if not args.peek:
            raise BusError("--batch requires --peek")
        messages, issues, batch = bus.peek_batch(args.to_peer, args.consumer)
        return _show_batch({"messages": messages}, issues, batch, as_json=args.json)
    messages, issues = bus.inbox(args.to_peer, args.consumer, peek=args.peek)
    return _show_messages(messages, issues, as_json=args.json)


def _watch(bus: Bus, args: argparse.Namespace) -> int:
    if not args.actionable:
        messages, issues = bus.watch(args.to_peer, args.consumer, timeout=args.timeout)
        return _show_messages(messages, issues, as_json=args.json)
    items, issues, batch, changed = bus.watch_actionable(
        args.to_peer, args.consumer, timeout=args.timeout
    )
    if not changed:
        return 0
    return _show_batch({"actionable": items}, issues, batch, as_json=args.json, changed=True)


def _wait(bus: Bus, args: argparse.Namespace) -> int:
    if not args.no_bus:
        if args.to_peer is None or args.consumer is None:
            raise BusError("wait needs --to and --consumer, or --no-bus")
        bus.inbox(args.to_peer, args.consumer, peek=True)
    return run_wait(args)


def _status(bus: Bus, args: argparse.Namespace) -> int:
    status = bus.status()
    if (args.to_peer is None) != (args.consumer is None):
        raise BusError("status requires --to and --consumer together")
    lag = None if args.to_peer is None else bus.consumer_status(args.to_peer, args.consumer)
    if args.json:
        print(canonical_json({**status, "consumer": lag} if lag else status))
        return 0
    print(
        f"project_id={status['project_id']} state_dir={status['state_dir']} "
        f"total_bytes={status['total_bytes']}"
    )
    if status["warning"]:
        print(f"warning: {status['warning']}", file=sys.stderr)
    if lag:
        print(
            f"consumer={lag['consumer']} recipient={lag['recipient']} "
            f"acked={lag['acked_sequence']} last={lag['last_sequence']} "
            f"pending={lag['pending_count']}"
        )
    return 0


def _ack(bus: Bus, args: argparse.Namespace) -> int:
    if args.batch is None:
        result = bus.ack(args.to_peer, args.consumer, through_sequence=args.through)
    else:
        result = bus.ack_batch(args.to_peer, args.consumer, token=args.batch)
    emit({"ack": result}, canonical_json(result), as_json=args.json)
    return 0


def _log(bus: Bus, args: argparse.Namespace) -> int:
    seen: set[str] = set()
    issues: list[str] = []
    for _ in poll_ticks(args.timeout, args.poll_interval):
        messages, issues = bus.log() if args.ref is None else bus.thread(args.ref)
        for message in messages:
            if message.message_sha256 not in seen:
                seen.add(message.message_sha256)
                _show_log_line(message, as_json=args.json)
        if issues or not args.follow:
            break
    for issue in issues:
        _warn_issue(issue)
    return _exit_code(issues)


def _doctor(bus: Bus, args: argparse.Namespace) -> int:
    findings = bus.doctor()
    if args.json:
        emit_json({"findings": findings})
    else:
        print("\n".join(findings))
    return 0 if findings == ["ok"] else 1


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return args.run(Bus(args.project, args.state_root), args)
    except (BusError, OSError) as exc:
        print(f"agent-bus: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
