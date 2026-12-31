from __future__ import annotations

import base64
import fcntl
import hashlib
import json
import math
import os
import re
import stat
import tempfile
import time
from bisect import bisect_right
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TypeVar, get_args

SCHEMA = "agent-bus/message"
# Version 2 is the pre-0.4.0 envelope. Version 3 is written only when a
# message carries a coordination kind or field introduced in 0.4.0, so an
# unchanged sender keeps producing byte-identical version 2 lines.
VERSION = 2
COORDINATION_VERSION = 3
CoordinationKind = Literal["head-moved", "host", "decision"]
Kind = Literal[
    "ask-ready",
    "ask-withdrawn",
    "receipt-sealed",
    "run-started",
    "run-ended",
    "verdict",
    "blocker",
    "ruling",
    "task-ready",
    "result-ready",
    "status",
    "error",
    "fyi",
    "ack",
    CoordinationKind,
]
HostAction = Literal["armed", "started", "preempted", "resumed", "released", "nominated"]
COORDINATION_KINDS: tuple[str, ...] = get_args(CoordinationKind)
KINDS: tuple[str, ...] = get_args(Kind)
CHATTER_KINDS = ("ack", "status", "fyi")
HOST_ACTIONS: tuple[str, ...] = get_args(HostAction)
# Host transitions that hand something to the recipient. The others describe
# the sender's own state and collapse silently into the latest host line.
HOST_ACTIONABLE_ACTIONS = ("preempted", "released", "nominated")
VERDICTS = ("PASS", "HOLD")

REQUIRED = frozenset(("schema", "version", "sequence", "ts", "from", "to", "kind", "ref"))
LEGACY_TEXT = frozenset(("head", "verdict", "ledger", "note"))
OPTIONAL_LINKS = frozenset(("reply_to", "supersedes"))
OPTIONAL_INTEGERS = frozenset(("seen_peer_sequence", "peer_sequence_at_send"))
COORDINATION_TEXT = frozenset(
    ("prev_head", "reason", "host", "action", "lock", "rearm", "receipt", "depends_on")
)
COORDINATION_INTEGERS = frozenset(("pid", "pgid", "count", "rc"))
COORDINATION_FIELDS = COORDINATION_TEXT | COORDINATION_INTEGERS
OPTIONAL = LEGACY_TEXT | OPTIONAL_LINKS | OPTIONAL_INTEGERS | COORDINATION_FIELDS
# These names are rejected explicitly even though unknown fields are rejected too.
FORBIDDEN = frozenset(("authority", "grant", "execute"))
DETAIL_FIELDS = (
    "verdict",
    "depends_on",
    "host",
    "action",
    "count",
    "rc",
    "receipt",
    "prev_head",
    "reason",
)

SAFE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
MESSAGE_LINK = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}:[1-9][0-9]{0,18}")
FULL_HEAD = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
_WEB_URL = re.compile(r"https?://", re.IGNORECASE)
_GITHUB_THREAD = re.compile(r"((https?://[^\s#?]+?)/(?:pull|issues)/([0-9]+))", re.IGNORECASE)
_PR_NUMBER = re.compile(r"^#?([1-9][0-9]{0,9})$")
TEXT_LIMIT = 8192
NOTE_SOFT_LIMIT = 280
STATE_WARNING_BYTES = 1024 * 1024
STRICT_ENV = "AGENT_BUS_STRICT"
# Readers at or above this version accept version 3 lines. A reader records
# the marker when it reads an inbox so senders can refuse to append a line an
# older reader would report as malformed.
READER_VERSION = "0.4.0"
_BATCH_SCHEMA = "agent-bus/inbox-batch-v1"
_BATCH_PREFIX = "agent-bus-batch-v1."
_BATCH_TOKEN_LIMIT = 2048

_State = TypeVar("_State", int, str)


class BusError(Exception):
    """A user-facing, safe failure (never executes message content)."""


@dataclass(frozen=True)
class Message:
    schema: str
    version: int
    sequence: int
    ts: str
    from_peer: str
    to_peer: str
    kind: Kind
    ref: str
    head: str | None = None
    verdict: str | None = None
    ledger: str | None = None
    note: str | None = None
    reply_to: str | None = None
    supersedes: str | None = None
    seen_peer_sequence: int | None = None
    peer_sequence_at_send: int | None = None
    # Coordination fields (0.4.0, schema version 3).
    prev_head: str | None = None
    reason: str | None = None
    host: str | None = None
    action: HostAction | None = None
    lock: str | None = None
    rearm: str | None = None
    receipt: str | None = None
    depends_on: str | None = None
    pid: int | None = None
    pgid: int | None = None
    count: int | None = None
    rc: int | None = None
    message_sha256: str = ""
    duplicate_suppressed: bool = False
    # Send-time advisories (never stored; strict mode turns them into errors).
    warnings: tuple[str, ...] = ()
    # Derived by thread/actionable views: a later head-moved or re-ask reported
    # this head for the same thread, so a verdict no longer binds.
    stale_head: str | None = None

    def body(self) -> dict[str, str | int]:
        """The stored envelope without its hash."""
        return {
            "schema": self.schema,
            "version": self.version,
            "sequence": self.sequence,
            "ts": self.ts,
            "from": self.from_peer,
            "to": self.to_peer,
            "kind": self.kind,
            "ref": self.ref,
            **self.present(OPTIONAL),
        }

    def present(self, names: Iterable[str]) -> dict[str, str | int]:
        """The named optional fields this message carries, in the given order."""
        return {name: value for name in names if (value := getattr(self, name)) is not None}

    def as_dict(self) -> dict[str, str | int]:
        return {**self.body(), "message_sha256": self.message_sha256}

    @property
    def stale_premise(self) -> bool:
        """Whether the sender admitted unread peer messages at send time."""
        return (self.seen_peer_sequence or 0) < (self.peer_sequence_at_send or 0)


@dataclass(frozen=True)
class InboxBatch:
    """Opaque acknowledgement token and human-readable range metadata."""

    token: str
    recipient: str
    consumer: str
    start_sequence: int
    end_sequence: int
    message_count: int

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ActionableItem:
    """One conservative unresolved item derived from pending raw messages."""

    kind: Kind
    ref: str
    head: str | None
    sender: str
    newest_sequence: int
    collapsed_transition_count: int
    sequence_anchors: tuple[str, ...]
    # A verdict whose thread moved to another head after it was sent.
    stale_head: str | None = None
    # An ask whose dependency has no current PASS verdict.
    blocked_on: str | None = None
    # An ask whose thread moved after it was sent (``head`` is the new one).
    head_moved_from: str | None = None
    # Kind-specific fields worth showing without opening the raw message.
    detail: dict[str, str | int] = field(default_factory=dict[str, str | int])

    def as_dict(self) -> dict[str, Any]:
        return {**asdict(self), "sequence_anchors": list(self.sequence_anchors)}


def strict_default() -> bool:
    """Whether ``AGENT_BUS_STRICT`` asks for refusals instead of warnings."""
    value = os.environ.get(STRICT_ENV, "").strip().lower()
    return value not in ("", "0", "false", "no", "off")


# -- threads ---------------------------------------------------------------


def thread_key(ref: str) -> str:
    """Collapse a ref to the thread it belongs to.

    GitHub PR and issue URLs collapse to the PR/issue URL without comment
    anchors, so a verdict posted as a comment URL threads with the ask that
    pointed at the PR. Anything else keeps its text without a fragment.
    """
    match = _GITHUB_THREAD.match(ref)
    return match[1].lower() if match else ref.split("#", 1)[0]


def repo_of(ref: str) -> str | None:
    """The repository URL a GitHub PR/issue ref belongs to, lowercased."""
    match = _GITHUB_THREAD.match(ref)
    return match[2].lower() if match else None


def same_thread(query: str, ref: str, *, repo: str | None = None) -> bool:
    """Whether ``ref`` belongs to the thread named by ``query``.

    ``query`` may be a ref (threaded like ``thread_key``) or a bare PR/issue
    number such as ``680`` or ``#680``. A bare number is scoped to ``repo``
    when one is given (a dependency resolves inside the asking ref's own
    repository); without ``repo`` it matches that number in any repository,
    which is what an interactive ``log --ref 680`` wants.
    """
    number = _PR_NUMBER.match(query.strip())
    if number is None:
        return thread_key(query) == thread_key(ref)
    thread = _GITHUB_THREAD.match(ref)
    return thread is not None and thread[3] == number[1] and repo in (None, thread[2].lower())


# -- envelopes -------------------------------------------------------------


def canonical_json(data: object) -> str:
    return json.dumps(data, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _canonical(data: object) -> bytes:
    return canonical_json(data).encode("ascii")


def emit(payload: dict[str, Any], text: str, *, as_json: bool) -> None:
    """Print one result line, always marked as non-authoritative."""
    if as_json:
        emit_json(payload)
    else:
        print(f"NON_AUTHORITATIVE {text}", flush=True)


def emit_json(payload: dict[str, Any]) -> None:
    print(canonical_json({"status": "NON_AUTHORITATIVE", **payload}), flush=True)


def _hash_body(data: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical(data)).hexdigest()


def _require(condition: object, problem: str) -> None:
    if not condition:
        raise BusError(problem)


def _check_name(value: object, label: str) -> None:
    _require(isinstance(value, str) and SAFE_NAME.fullmatch(value), f"invalid {label}")


def _check_direction(from_peer: object, to_peer: object, to_label: str) -> None:
    _check_name(from_peer, "sender")
    _check_name(to_peer, to_label)
    _require(from_peer != to_peer, "sender and recipient must differ")


def _check_kind_and_ref(kind: object, ref: object) -> None:
    _require(kind in KINDS, "invalid message kind")
    _require(_is_text(ref) and ref, "invalid message ref")


def _is_text(value: object) -> bool:
    return isinstance(value, str) and len(value) <= TEXT_LIMIT


def _is_link(value: object) -> bool:
    return isinstance(value, str) and MESSAGE_LINK.fullmatch(value) is not None


def _is_integer(value: object) -> bool:
    # bool is an int; JSON true/false is never a number here.
    return type(value) is int


def _is_count(value: object) -> bool:
    return type(value) is int and value >= 0


def _check_timestamp(ts: object) -> None:
    if not isinstance(ts, str) or not ts.endswith("Z"):
        raise BusError("timestamp must be UTC")
    try:
        parsed = datetime.fromisoformat(f"{ts[:-1]}+00:00")
    except ValueError as exc:
        raise BusError("invalid timestamp") from exc
    # A bare date would read the offset as its time of day.
    _require(parsed.tzinfo, "timestamp must be UTC")


def _parse_message(data: Any, to_peer: str, previous: int) -> Message:  # noqa: ANN401 -- raw JSON
    """Turn one untrusted JSON value into the message after ``previous``.

    This is the only way a stored or outgoing envelope becomes a ``Message``;
    everything past it trusts the types.
    """
    _require(isinstance(data, dict), "message is not a JSON object")
    keys = frozenset[str](data)
    unknown = keys - REQUIRED - OPTIONAL - {"message_sha256"}
    missing = (REQUIRED | {"message_sha256"}) - keys
    _require(not keys & FORBIDDEN, "forbidden authority/grant/execute field")
    _require(not unknown, f"unexpected message fields: {', '.join(sorted(unknown))}")
    _require(not missing, f"message missing fields: {', '.join(sorted(missing))}")

    version, kind, sequence = data["version"], data["kind"], data["sequence"]
    _require(
        data["schema"] == SCHEMA and version in (1, VERSION, COORDINATION_VERSION),
        "unsupported message schema/version",
    )
    _require(version > 1 or not keys & OPTIONAL_LINKS, "message links require schema version 2")
    if keys & COORDINATION_FIELDS or kind in COORDINATION_KINDS:
        _require(version == COORDINATION_VERSION, "coordination fields require schema version 3")
    else:
        _require(version <= VERSION, "schema version 3 without coordination fields")
    _require(_is_count(sequence) and sequence, "invalid message sequence")
    _require(sequence == previous + 1, "non-contiguous message sequence")
    _check_direction(data["from"], data["to"], "message peers")
    _require(data["to"] == to_peer, "message is in the wrong direction")
    _check_kind_and_ref(kind, data["ref"])
    _check_timestamp(data["ts"])
    for names, valid in (
        (LEGACY_TEXT | COORDINATION_TEXT, _is_text),
        (OPTIONAL_LINKS, _is_link),
        (OPTIONAL_INTEGERS | COORDINATION_INTEGERS - {"rc"}, _is_count),
        (frozenset(("rc",)), _is_integer),
    ):
        for name in sorted(keys & names):
            _require(valid(data[name]), f"invalid message {name}")
    causal = keys & OPTIONAL_INTEGERS
    _require(version > 1 or not causal, "causal metadata requires schema version 2")
    _require(
        causal in (frozenset(), OPTIONAL_INTEGERS),
        "causal metadata must include seen and available sequences",
    )
    _require(
        not causal or data["seen_peer_sequence"] <= data["peer_sequence_at_send"],
        "seen peer sequence exceeds available peer sequence",
    )
    message = Message(
        from_peer=data["from"],
        to_peer=data["to"],
        **{name: value for name, value in data.items() if name not in ("from", "to")},
    )
    _check_kind_shape(message)
    digest = data["message_sha256"]
    _require(isinstance(digest, str) and SHA256.fullmatch(digest), "invalid message hash")
    _require(_hash_body(message.body()) == digest, "message hash verification failed")
    return message


def _check_kind_shape(message: Message) -> None:
    """Hard requirements of the 0.4.0 kinds and fields.

    These are new, so no existing sender is broken by refusing a malformed
    one outright; the advisory checks for legacy kinds live in
    ``_advisories`` and only refuse under strict mode.
    """
    if message.kind == "head-moved":
        for name in ("head", "prev_head"):
            _require(
                FULL_HEAD.fullmatch(getattr(message, name) or ""),
                f"head-moved requires a full 40-hex {name}",
            )
        _require(message.head != message.prev_head, "head-moved head equals prev_head")
    elif message.kind == "host":
        _require(message.host, "host requires a host name")
        _require(
            message.action in HOST_ACTIONS,
            f"host action must be one of {', '.join(sorted(HOST_ACTIONS))}",
        )
    elif message.kind == "decision":
        # The bus is not an authorisation surface; a decision must point at
        # the place a human said it.
        _require(
            _WEB_URL.match(message.ref),
            "decision requires --ref pointing at the comment URL where the human decided",
        )
    _require(
        not _PR_NUMBER.match((message.depends_on or "").strip()) or repo_of(message.ref),
        "a numeric --depends-on resolves inside the ref's own repository; "
        "give a full PR URL when --ref is not a GitHub PR or issue URL",
    )
    _require(message.action in (None, *HOST_ACTIONS), "invalid message action")


def _advisories(message: Message) -> tuple[str, ...]:
    """Soft contract checks: warnings by default, refusals under strict."""
    kind, head = message.kind, message.head
    note_size, reason_size = len(message.note or ""), len(message.reason or "")
    checks = (
        (
            head is not None and not FULL_HEAD.fullmatch(head),
            f"--head should be a full 40-hex commit sha, got {head!r}",
        ),
        (
            kind == "verdict" and message.verdict not in VERDICTS,
            "verdict should carry --verdict PASS|HOLD",
        ),
        (
            kind == "verdict" and head is None,
            "verdict should carry --head (the reviewed commit)",
        ),
        (
            kind == "ask-ready" and head is None,
            "ask-ready should carry --head (the commit to review)",
        ),
        (
            kind == "decision" and "#" not in message.ref,
            "decision ref should be a comment URL (with a # anchor)",
        ),
        (
            note_size > NOTE_SOFT_LIMIT,
            f"note is {note_size} chars; keep it under {NOTE_SOFT_LIMIT} and put "
            "the evidence at the ref",
        ),
        (reason_size > NOTE_SOFT_LIMIT, f"reason is {reason_size} chars; keep it short"),
        (
            message.ledger is not None,
            "--ledger is deprecated and ignored by readers; point --ref at the ledger instead",
        ),
    )
    return tuple(warning for slipped, warning in checks if slipped)


def _semantic_identity(message: Message) -> Message:
    """What ``--once`` compares: the message without its position in the log."""
    return replace(message, sequence=0, ts="", message_sha256="", peer_sequence_at_send=None)


# -- private files ---------------------------------------------------------


def _is_private(info: os.stat_result) -> bool:
    return info.st_uid == os.geteuid() and not info.st_mode & 0o077


def _check_private(path: Path, label: str, *, directory: bool) -> os.stat_result:
    try:
        info = path.lstat()
    except FileNotFoundError as exc:
        raise BusError(f"missing {label}: {path}") from exc
    _require(not stat.S_ISLNK(info.st_mode), f"refusing symlink {label}: {path}")
    if directory:
        _require(stat.S_ISDIR(info.st_mode), f"{label} is not a directory: {path}")
    else:
        _require(stat.S_ISREG(info.st_mode), f"{label} is not a regular file: {path}")
    _require(info.st_uid == os.geteuid(), f"{label} is not owned by this user: {path}")
    _require(_is_private(info), f"{label} is writable/readable by group or other: {path}")
    return info


def _ensure_dir(path: Path, label: str) -> None:
    if not os.path.lexists(path):
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    _check_private(path, label, directory=True)


def _read_state(path: Path, label: str, key: str, expected: type[_State]) -> _State | None:
    """One value of a small private JSON file, or None when there is no file."""
    if not os.path.lexists(path):
        return None
    _check_private(path, label, directory=False)
    try:
        value = json.loads(path.read_text(encoding="ascii"))[key]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise BusError(f"invalid {label}: {path}") from exc
    if type(value) is not expected:
        raise BusError(f"invalid {label}: {path}")
    return value


def write_atomic(path: Path, payload: bytes, prefix: str) -> None:
    """Durably replace ``path``; a reader sees the old or the new content."""
    fd, name = tempfile.mkstemp(prefix=prefix, dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)
    parent = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


# -- recipient logs --------------------------------------------------------


@dataclass(frozen=True)
class _Log:
    """One recipient log, held under its exclusive lock.

    ``messages`` is the valid prefix and ``ends`` the byte offset after each
    of them. Sequences run 1, 2, 3, ... without gaps, so the message count up
    to an offset is also the last sequence there. ``issue`` says why the
    prefix stops before the end of the file.
    """

    fd: int
    raw: bytes
    messages: list[Message]
    ends: list[int]
    issue: str | None

    def valid_messages(self) -> list[Message]:
        if self.issue is not None:
            raise BusError(self.issue)
        return self.messages

    def sequence_at(self, offset: int) -> int:
        return bisect_right(self.ends, offset)

    def cursor_issue(self, offset: int) -> str | None:
        if offset > len(self.raw):
            return "cursor is beyond log end"
        if offset and self.raw[offset - 1] != ord("\n"):
            return "cursor does not point to a line boundary"
        return None

    def acked_sequence(self, offset: int) -> int:
        """The last sequence a cursor covers; refuses a cursor outside the log."""
        if self.cursor_issue(offset):
            raise BusError("cursor is outside log or not on a line boundary")
        return self.sequence_at(offset)

    def pending(self, offset: int) -> tuple[list[Message], list[str]]:
        issues = [issue for issue in (self.issue, self.cursor_issue(offset)) if issue]
        return self.messages[self.sequence_at(offset) :], issues

    def append(self, line: bytes) -> None:
        if os.write(self.fd, line) != len(line):
            raise BusError("short append; message was not safely written")
        os.fsync(self.fd)


def _parse_log(
    raw: bytes, to_peer: str, *, name_blank_lines: bool = True
) -> tuple[list[Message], list[int], str | None]:
    """The valid message prefix, each message's end offset, and what stopped it."""
    messages: list[Message] = []
    ends: list[int] = []
    start = 0
    while start < len(raw):
        newline = raw.find(b"\n", start)
        if newline < 0:
            return messages, ends, f"malformed trailing line at byte {start}"
        line = raw[start:newline]
        if name_blank_lines and not line.strip():
            return messages, ends, f"malformed blank line at byte {newline}"
        try:
            message = _parse_message(json.loads(line.decode("ascii")), to_peer, len(messages))
        except (ValueError, BusError) as exc:
            return messages, ends, f"malformed message at byte {start}: {exc}"
        start = newline + 1
        messages.append(message)
        ends.append(start)
    return messages, ends, None


@contextmanager
def _locked_log(path: Path) -> Generator[_Log]:
    """Open (creating if missing), lock, read and parse ``path``."""
    _require(not path.is_symlink(), f"refusing symlink log: {path}")
    fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        _require(_is_private(info) and stat.S_ISREG(info.st_mode), f"unsafe log file: {path}")
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            raw = os.pread(fd, os.fstat(fd).st_size, 0)
            yield _Log(fd, raw, *_parse_log(raw, path.stem))
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _batch_payload(log: _Log, to_peer: str, consumer: str, start: int, end: int) -> dict[str, Any]:
    """What a token binds: the log file and the exact bytes ``start`` to ``end``."""
    info = os.fstat(log.fd)
    start_sequence, end_sequence = log.sequence_at(start), log.sequence_at(end)
    selected = log.messages[start_sequence:end_sequence]
    bound = {
        "recipient": to_peer,
        "consumer": consumer,
        "start_offset": start,
        "start_sequence": start_sequence,
        "end_offset": end,
        "end_sequence": end_sequence,
        "device": info.st_dev,
        "inode": info.st_ino,
    }
    digest = _hash_body({**bound, "message_sha256s": [item.message_sha256 for item in selected]})
    return {**bound, "schema": _BATCH_SCHEMA, "digest": digest}


def _encode_batch_token(payload: dict[str, Any]) -> str:
    encoded = base64.urlsafe_b64encode(_canonical(payload)).decode("ascii")
    return _BATCH_PREFIX + encoded.rstrip("=")


def _decode_batch_token(token: str) -> dict[str, Any]:
    if not token.startswith(_BATCH_PREFIX) or len(token) > _BATCH_TOKEN_LIMIT:
        raise BusError("invalid batch token")
    encoded = token.removeprefix(_BATCH_PREFIX)
    try:
        padded = encoded + "=" * (-len(encoded) % 4)
        payload = json.loads(base64.b64decode(padded, altchars=b"-_", validate=True))
    except ValueError as exc:
        raise BusError("invalid batch token") from exc
    _require(isinstance(payload, dict), "invalid batch token fields")
    return payload


# -- views -----------------------------------------------------------------


def _chronological(message: Message) -> tuple[str, str, int, str, str]:
    return (
        message.ts,
        message.to_peer,
        message.sequence,
        message.from_peer,
        message.message_sha256,
    )


def _threads(messages: Iterable[Message]) -> dict[str, list[Message]]:
    threads: dict[str, list[Message]] = {}
    for message in messages:
        threads.setdefault(thread_key(message.ref), []).append(message)
    return threads


def _verdict_stale_head(verdict: Message, thread: list[Message]) -> str | None:
    """The head that makes ``verdict`` stale, if any.

    A verdict that names a head is stale whenever the thread's current head
    (the latest ask-ready or head-moved head) differs from it, regardless of
    message order: a PASS at A that arrives after the thread moved to B does
    not become current. A verdict without a head cannot be compared, so it
    is stale only once a head-moved follows it; a later re-ask alone is a
    nudge, not a rebase.
    """
    if verdict.head is None:
        later = thread[thread.index(verdict) + 1 :]
        heads = [message.head for message in later if message.kind == "head-moved"]
    else:
        heads = [
            m.head for m in thread if m.head is not None and m.kind in ("ask-ready", "head-moved")
        ]
    current = heads[-1] if heads else None
    return current if current != verdict.head else None


def annotate_stale(messages: list[Message]) -> list[Message]:
    """Sort chronologically and mark verdicts not at their thread's current head."""
    ordered = sorted(messages, key=_chronological)
    threads = _threads(ordered)
    return [
        replace(message, stale_head=_verdict_stale_head(message, threads[thread_key(message.ref)]))
        if message.kind == "verdict"
        else message
        for message in ordered
    ]


def _dependency_satisfied(dependency: str, repo: str | None, annotated: list[Message]) -> bool:
    """Whether the latest verdict on the dependency is a current PASS.

    ``annotated`` is the project context after ``annotate_stale``; a bare
    PR number resolves inside ``repo``, the asking ref's own repository.
    """
    for message in reversed(annotated):
        if message.kind == "verdict" and same_thread(dependency, message.ref, repo=repo):
            return message.verdict == "PASS" and message.stale_head is None
    return False


def _resolved_anchors(nodes: dict[str, Message]) -> set[str]:
    """Anchors that explicit replacements, closers and host updates settle.

    Only the named exact transitions count. A reply to an older chain member
    must not close a newer successor, and a generic reply or chatter is
    delivery context, not proof that the underlying work is resolved.
    """
    resolved: set[str] = set()
    run_starts: dict[str, str] = {}
    latest_host = {
        message.host: anchor for anchor, message in nodes.items() if message.kind == "host"
    }
    for anchor, message in nodes.items():
        if message.supersedes in nodes and message.kind not in CHATTER_KINDS:
            resolved.add(message.supersedes)
        closed = None
        match message.kind:
            case "ask-withdrawn":
                closed = message.reply_to if message.reply_to in nodes else message.supersedes
            case "verdict":
                closed = message.reply_to
            case "run-started":
                run_starts[message.ref] = anchor
            case "run-ended":
                closed = run_starts.get(message.ref)
            case "host" if (
                latest_host[message.host] != anchor or message.action not in HOST_ACTIONABLE_ACTIONS
            ):
                resolved.add(anchor)
            case _:
                pass
        if closed in nodes:
            resolved |= {closed, anchor}
    return resolved


def _head_moves(nodes: dict[str, Message], resolved: set[str]) -> dict[str, str]:
    """Each head move that re-heads an earlier open ask, mapped to that ask."""
    open_asks: dict[str, str] = {}
    moves: dict[str, str] = {}
    for anchor, message in nodes.items():
        key = thread_key(message.ref)
        if message.kind == "ask-ready" and anchor not in resolved:
            open_asks[key] = anchor
        elif message.kind == "head-moved" and key in open_asks:
            moves[anchor] = open_asks[key]
    return moves


def _current_ask_head(ask: Message, thread: list[Message]) -> tuple[str | None, str | None]:
    """The head an ask is at now, and the one it moved from."""
    head, moved_from = ask.head, None
    for later in thread:
        if (
            later.kind == "head-moved"
            and later.head != head
            and _chronological(later) > _chronological(ask)
        ):
            head, moved_from = later.head, moved_from or head
    return head, moved_from


def _actionable_items(messages: list[Message], context: list[Message]) -> list[ActionableItem]:
    """Reduce one recipient's pending messages without optimistic closure.

    ``context`` is the whole project log: head moves and the verdicts that
    satisfy a dependency usually live in another inbox.
    """
    nodes = {f"{message.to_peer}:{message.sequence}": message for message in messages}
    resolved = _resolved_anchors(nodes)
    moves = _head_moves(nodes, resolved)
    annotated = annotate_stale(context)
    stale_heads = {message.message_sha256: message.stale_head for message in annotated}
    threads = _threads(context)

    items: list[ActionableItem] = []
    for anchor, message in nodes.items():
        if (
            anchor in resolved
            or anchor in moves
            or message.kind in (*CHATTER_KINDS, "ask-withdrawn")
        ):
            continue
        ancestry = [anchor]
        while (prior := nodes[ancestry[-1]].supersedes) in nodes and prior not in ancestry:
            ancestry.append(prior)
        ancestry += [move for move, ask in moves.items() if ask == anchor]
        ancestry.sort(key=lambda item: nodes[item].sequence)
        head, moved_from = message.head, None
        if message.kind == "ask-ready":
            head, moved_from = _current_ask_head(message, threads.get(thread_key(message.ref), []))
        dependency = message.depends_on if message.kind in ("ask-ready", "task-ready") else None
        if dependency is not None and _dependency_satisfied(
            dependency, repo_of(message.ref), annotated
        ):
            dependency = None
        items.append(
            ActionableItem(
                kind=message.kind,
                ref=message.ref,
                head=head,
                sender=message.from_peer,
                newest_sequence=nodes[ancestry[-1]].sequence,
                collapsed_transition_count=len(ancestry) - 1,
                sequence_anchors=tuple(ancestry),
                stale_head=stale_heads.get(message.message_sha256),
                blocked_on=dependency,
                head_moved_from=moved_from,
                detail=message.present(DETAIL_FIELDS),
            )
        )
    return sorted(items, key=lambda item: (item.blocked_on is not None, item.newest_sequence))


# -- the bus ---------------------------------------------------------------


def _resolve_project(project: str | os.PathLike[str]) -> tuple[Path, str]:
    try:
        resolved = Path(project).expanduser().resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise BusError(f"project cannot be resolved: {project}: {exc}") from exc
    _require(resolved.is_dir(), f"project is not a directory: {resolved}")
    return resolved, hashlib.sha256(os.fsencode(str(resolved))).hexdigest()


def project_id(project: str | os.PathLike[str]) -> str:
    """Return the stable ID for a resolved project directory."""
    return _resolve_project(project)[1]


def poll_ticks(timeout: float | None, poll_interval: float) -> Generator[None]:
    """Yield at once, then after every interval until the timeout has passed."""
    if isinstance(timeout, bool) or not (timeout is None or 0 <= timeout < math.inf):
        raise BusError("timeout must be finite and non-negative")
    if isinstance(poll_interval, bool) or not 0 < poll_interval < math.inf:
        raise BusError("poll interval must be finite and positive")
    deadline = math.inf if timeout is None else time.monotonic() + timeout
    yield
    while (remaining := deadline - time.monotonic()) > 0:
        time.sleep(min(poll_interval, remaining))
        yield


class Bus:
    """Filesystem-backed, append-only signaling for one resolved project."""

    def __init__(
        self, project: str | os.PathLike[str], state_root: str | os.PathLike[str] | None = None
    ) -> None:
        self.project, self.project_id = _resolve_project(project)
        root = "~/.local/state/agent-bus" if state_root is None else state_root
        self.state_root = Path(root).expanduser()
        self.state_dir = self.state_root / "projects" / self.project_id
        self._private_dirs = (
            (self.state_root, "state root"),
            (self.state_root / "projects", "projects directory"),
            (self.state_dir, "project state directory"),
            (self.state_dir / "inboxes", "inbox directory"),
            (self.state_dir / "cursors", "cursor directory"),
        )

    @property
    def initialized(self) -> bool:
        return self.state_dir.exists() and not self.state_dir.is_symlink()

    def init(self) -> None:
        for path, label in self._private_dirs:
            _ensure_dir(path, label)

    def _require_init(self) -> None:
        _require(self.initialized, "project is not initialized; run init first")
        for path, label in self._private_dirs:
            _check_private(path, label, directory=True)

    def _log_path(self, recipient: str) -> Path:
        return self.state_dir / "inboxes" / f"{recipient}.jsonl"

    def _log_paths(self) -> list[Path]:
        return sorted((self.state_dir / "inboxes").glob("*.jsonl"))

    def _cursor_path(self, to_peer: str, consumer: str) -> Path:
        """Where an initialized project keeps this consumer's position."""
        self._require_init()
        _check_name(to_peer, "recipient")
        _check_name(consumer, "consumer")
        # Length prefixes make the two safe-name components unambiguous even
        # when either contains dots (for example ``a``/``b.jsonl.c`` versus
        # ``a.jsonl.b``/``c``).
        name = f"{len(to_peer)}-{to_peer}.{len(consumer)}-{consumer}.cursor"
        return self.state_dir / "cursors" / name

    def _read_cursor(self, path: Path) -> int:
        offset = _read_state(path, "cursor", "offset", int) or 0
        _require(offset >= 0, f"invalid cursor: {path}")
        return offset

    def _peer_marker(self, peer: str) -> Path:
        return self.state_dir / "peers" / f"{len(peer)}-{peer}.reader"

    def _record_reader(self, to_peer: str) -> None:
        """Remember that ``to_peer`` was consumed by a 0.4.0+ reader.

        Only a cursor-advancing read or an acknowledgement counts: those are
        made by the automation that actually consumes the inbox. A peek or
        actionable view is diagnostic and may come from a human while an
        older automation still reads the same inbox. Senders consult the
        marker before appending a version 3 line, which a 0.3.0 reader
        reports as malformed and then blocks on until it is upgraded.
        """
        marker = self._peer_marker(to_peer)
        _ensure_dir(marker.parent, "peer directory")
        payload = _canonical({"reader_version": READER_VERSION}) + b"\n"
        if marker.exists() and not marker.is_symlink():
            _check_private(marker, "peer marker", directory=False)
            if marker.read_bytes() == payload:
                return
        write_atomic(marker, payload, ".cursor.")

    def peer_reader_version(self, peer: str) -> str | None:
        return _read_state(self._peer_marker(peer), "peer marker", "reader_version", str)

    def _last_sequence(self, recipient: str) -> int:
        with _locked_log(self._log_path(recipient)) as log:
            return len(log.valid_messages())

    def send(  # noqa: PLR0913 -- public API; everything after ref is keyword-only
        self,
        from_peer: str,
        to_peer: str,
        kind: str,
        ref: str,
        *,
        once: bool = False,
        dedupe_window: int = 20,
        strict: bool | None = None,
        assume_peer_upgraded: bool = False,
        **optional: str | int,
    ) -> Message:
        self._require_init()
        _check_direction(from_peer, to_peer, "recipient")
        _check_kind_and_ref(kind, ref)
        _require(dedupe_window > 0, "dedupe window must be a positive integer")
        unexpected = set(optional) - (OPTIONAL - {"peer_sequence_at_send"})
        _require(not unexpected, f"unexpected message fields: {', '.join(sorted(unexpected))}")
        seen = optional.get("seen_peer_sequence")
        if isinstance(seen, int):
            _require(_is_count(seen), "invalid message seen_peer_sequence")
            available = self._last_sequence(from_peer)
            _require(seen <= available, "seen peer sequence is not present in sender inbox")
            optional["peer_sequence_at_send"] = available
        path = self._log_path(to_peer)
        if os.path.lexists(path):
            _check_private(path, "inbox log", directory=False)
        with _locked_log(path) as log:
            if log.issue is not None:
                raise BusError(f"existing inbox is malformed; refusing append: {log.issue}")
            coordination = set(optional) & COORDINATION_FIELDS or kind in COORDINATION_KINDS
            now = datetime.now(UTC).isoformat(timespec="microseconds")
            body = {
                "schema": SCHEMA,
                "version": COORDINATION_VERSION if coordination else VERSION,
                "sequence": len(log.messages) + 1,
                "ts": now.replace("+00:00", "Z"),
                "from": from_peer,
                "to": to_peer,
                "kind": kind,
                "ref": ref,
                **optional,
            }
            # A bad argument must never poison an otherwise valid recipient
            # log, so the line goes through the same parser its readers use.
            envelope = {**body, "message_sha256": _hash_body(body)}
            message = _parse_message(envelope, to_peer, len(log.messages))
            warnings = _advisories(message)
            if warnings and (strict_default() if strict is None else strict):
                raise BusError("strict: " + "; ".join(warnings))
            if coordination and not assume_peer_upgraded:
                _require(
                    self.peer_reader_version(to_peer),
                    f"{to_peer} has not read this project with agent-bus >= "
                    f"{READER_VERSION}; an older reader would report this "
                    "coordination message as malformed and block its inbox. "
                    "Upgrade the recipient first, or pass --assume-peer-upgraded",
                )
            if once:
                identity = _semantic_identity(message)
                for candidate in reversed(log.messages[-dedupe_window:]):
                    if _semantic_identity(candidate) == identity:
                        return replace(candidate, duplicate_suppressed=True, warnings=warnings)
            log.append(_canonical(envelope) + b"\n")
            return replace(message, warnings=warnings)

    def inbox(
        self, to_peer: str, consumer: str, *, peek: bool = False
    ) -> tuple[list[Message], list[str]]:
        cursor = self._cursor_path(to_peer, consumer)
        with _locked_log(self._log_path(to_peer)) as log:
            messages, issues = log.pending(self._read_cursor(cursor))
            if not peek:
                if messages and not issues:
                    self._write_cursor(cursor, log.ends[-1])
                self._record_reader(to_peer)
            return messages, issues

    def _write_cursor(self, path: Path, offset: int) -> None:
        write_atomic(path, _canonical({"offset": offset}) + b"\n", ".cursor.")

    def peek_batch(
        self, to_peer: str, consumer: str
    ) -> tuple[list[Message], list[str], InboxBatch | None]:
        """Peek pending messages and bind the exact range to a stateless token."""
        cursor = self._cursor_path(to_peer, consumer)
        with _locked_log(self._log_path(to_peer)) as log:
            offset = self._read_cursor(cursor)
            messages, issues = log.pending(offset)
            if issues or not messages:
                return messages, issues, None
            payload = _batch_payload(log, to_peer, consumer, offset, log.ends[-1])
        batch = InboxBatch(
            token=_encode_batch_token(payload),
            recipient=to_peer,
            consumer=consumer,
            start_sequence=payload["start_sequence"],
            end_sequence=payload["end_sequence"],
            message_count=len(messages),
        )
        return messages, issues, batch

    def actionable_inbox(
        self, to_peer: str, consumer: str
    ) -> tuple[list[ActionableItem], list[str], InboxBatch | None]:
        """Return a compact, cursor-neutral view of unresolved pending items.

        Items come only from this recipient's pending batch. The whole
        project log (every direction, read without cursors) is consulted
        for context: PASS verdicts that satisfy a dependency and head moves
        that make a verdict stale usually live in the other inbox. A malformed
        peer log is reported by doctor and by that recipient's own reads;
        context stays best-effort.
        """
        messages, issues, batch = self.peek_batch(to_peer, consumer)
        context = self.log()[0] if messages else []
        return _actionable_items(messages, context), issues, batch

    def _acknowledge(self, log: _Log, to_peer: str, cursor: Path, sequence: int) -> dict[str, int]:
        offset = log.ends[sequence - 1]
        if offset != self._read_cursor(cursor):
            self._write_cursor(cursor, offset)
        self._record_reader(to_peer)
        return {
            "acked_sequence": sequence,
            "offset": offset,
            "pending_count": len(log.messages) - sequence,
        }

    def ack(self, to_peer: str, consumer: str, *, through_sequence: int) -> dict[str, int]:
        """Advance one consumer through exactly an already-observed sequence.

        This is the commit half of a safe ``peek -> process -> ack`` adapter.
        Messages appended after the peek remain pending because acknowledgement
        targets an exact sequence instead of draining the live tail.
        """
        cursor = self._cursor_path(to_peer, consumer)
        _require(through_sequence > 0, "ack sequence must be a positive integer")
        with _locked_log(self._log_path(to_peer)) as log:
            last = len(log.valid_messages())
            acked = log.acked_sequence(self._read_cursor(cursor))
            _require(through_sequence >= acked, "ack sequence is behind cursor")
            _require(through_sequence <= last, "ack sequence is not present in inbox")
            return self._acknowledge(log, to_peer, cursor, through_sequence)

    def ack_batch(self, to_peer: str, consumer: str, *, token: str) -> dict[str, int]:
        """Acknowledge only if the token still describes this log and cursor."""
        cursor = self._cursor_path(to_peer, consumer)
        payload = _decode_batch_token(token)
        path = self._log_path(to_peer)
        _require(
            (payload.get("recipient"), payload.get("consumer")) == (to_peer, consumer),
            "batch token recipient or consumer mismatch",
        )
        _require(os.path.lexists(path), "batch inbox log is missing")
        with _locked_log(path) as log:
            info = os.fstat(log.fd)
            _require(
                (payload.get("device"), payload.get("inode")) == (info.st_dev, info.st_ino),
                "batch inbox log was rotated",
            )
            log.valid_messages()
            offset = self._read_cursor(cursor)
            _require(offset == payload.get("start_offset"), "batch cursor changed after peek")
            end = payload.get("end_offset", 0)
            _require(
                end in log.ends[log.sequence_at(offset) :], "batch end is missing or rewritten"
            )
            current = _batch_payload(log, to_peer, consumer, offset, end)
            _require(current == payload, "batch token verification failed")
            return self._acknowledge(log, to_peer, cursor, current["end_sequence"])

    def consumer_status(self, to_peer: str, consumer: str) -> dict[str, str | int | None]:
        """Report exact, read-only lag for one recipient/consumer cursor."""
        cursor = self._cursor_path(to_peer, consumer)
        with _locked_log(self._log_path(to_peer)) as log:
            last = len(log.valid_messages())
            offset = self._read_cursor(cursor)
            acked = log.acked_sequence(offset)
            return {
                "recipient": to_peer,
                "consumer": consumer,
                "cursor_offset": offset,
                "log_bytes": len(log.raw),
                "acked_sequence": acked,
                "last_sequence": last,
                "pending_count": last - acked,
                "first_pending_sequence": acked + 1 if acked < last else None,
                "last_message_ts": log.messages[-1].ts if last else None,
                "last_acked_ts": log.messages[acked - 1].ts if acked else None,
            }

    def log(self) -> tuple[list[Message], list[str]]:
        """Return one merged, cursor-free chronological project view."""
        self._require_init()
        messages: list[Message] = []
        issues: list[str] = []
        for path in self._log_paths():
            try:
                with _locked_log(path) as log:
                    messages += log.valid_messages()
            except BusError as exc:
                issues.append(f"{path.name}: {exc}")
        return sorted(messages, key=_chronological), issues

    def thread(self, query: str) -> tuple[list[Message], list[str]]:
        """Return the merged log restricted to one thread, verdicts annotated.

        ``query`` is a ref or a bare PR/issue number. Verdicts whose thread
        moved to another head afterwards carry ``stale_head``.
        """
        messages, issues = self.log()
        return annotate_stale([m for m in messages if same_thread(query, m.ref)]), issues

    def status(self) -> dict[str, Any]:
        self._require_init()
        sizes = {
            path.name: _check_private(path, path.name, directory=False).st_size
            for path in self._log_paths()
        }
        total = sum(sizes.values())
        oversized = total > STATE_WARNING_BYTES
        return {
            "project": str(self.project),
            "project_id": self.project_id,
            "state_dir": str(self.state_dir),
            "files": {name: {"bytes": size} for name, size in sizes.items()},
            "total_bytes": total,
            "warning": "state exceeds 1 MiB; manual export/rotation only" if oversized else None,
        }

    def doctor(self) -> list[str]:
        warning = self.status()["warning"]
        findings: list[str] = [warning] if warning else []
        for path in self._log_paths():
            with _locked_log(path) as log:
                issue = _parse_log(log.raw, path.stem, name_blank_lines=False)[2]
            if issue:
                findings.append(f"{path.name}: {issue}")
        for path in sorted((self.state_dir / "cursors").iterdir()):
            try:
                # An interrupted atomic write leaves a harmless ".cursor." file.
                if not path.name.startswith(".cursor."):
                    self._read_cursor(path)
            except BusError as exc:
                findings.append(f"{path.name}: {exc}")
        return findings or ["ok"]

    def watch(
        self,
        to_peer: str,
        consumer: str,
        *,
        timeout: float | None = None,
        poll_interval: float = 1.0,
    ) -> tuple[list[Message], list[str]]:
        for _ in poll_ticks(timeout, poll_interval):
            messages, issues = self.inbox(to_peer, consumer)
            if messages or issues:
                return messages, issues
        return [], []

    def watch_actionable(
        self,
        to_peer: str,
        consumer: str,
        *,
        timeout: float | None = None,
        poll_interval: float = 1.0,
    ) -> tuple[list[ActionableItem], list[str], InboxBatch | None, bool]:
        """Wait for the actionable set to change without advancing a cursor.

        Callers should inspect ``actionable_inbox`` once before entering this
        passive watch. The baseline is the current set, so chatter appended
        after startup does not wake the consumer.
        """
        baseline: list[ActionableItem] | None = None
        for _ in poll_ticks(timeout, poll_interval):
            items, issues, batch = self.actionable_inbox(to_peer, consumer)
            if baseline is None:
                baseline = items
            if issues or items != baseline:
                return items, issues, batch, True
        return [], [], None, False
