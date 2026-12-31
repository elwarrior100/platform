#!/usr/bin/env python3
"""Offline regression tests for kubectl exec -i stdin handling.

No cluster, cloud account, or network is used. The test creates pre-fix copies in a
temporary directory, runs both variants against a fake kubectl, and uses a real PTY
for the interactive case. It also scans production shell scripts for exec -i calls
without explicit stdin.
"""

import base64
import json
import os
from pathlib import Path
import pty
import select
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
TMP = Path(tempfile.mkdtemp(prefix="bootstrap-tty-test-"))
FAKE_BIN = TMP / "bin"
FAKE_BIN.mkdir()

PROJECTS = {
    "despesas": {
        "script": "despesas-bootstrap.sh",
        "revoke": "REVOKE CONNECT, TEMPORARY ON DATABASE despesas FROM PUBLIC",
        "grant": "GRANT CONNECT ON DATABASE despesas TO despesas_owner, despesas_app",
        "success": "database despesas ready (closed to PUBLIC)",
        "redirect": "  -c 'GRANT CONNECT ON DATABASE despesas TO despesas_owner, despesas_app' </dev/null >/dev/null",
        "min_sql_pipes": 2,
    },
    "mlflow": {
        "script": "mlflow-bootstrap.sh",
        "revoke": "REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC",
        "grant": None,
        "success": "database and role mlflow ready (closed to PUBLIC)",
        "redirect": "  -c 'REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC' </dev/null >/dev/null",
        "min_sql_pipes": 1,
    },
}
COPY_FILES = (
    "lib.sh",
    "bootstrap-postgres-despesas.sh",
    "despesas-bootstrap.sh",
    "mlflow-bootstrap.sh",
)

FAKE_KUBECTL = r'''#!/usr/bin/env python3
import base64
import json
import os
import shlex
import sys

args = sys.argv[1:]
log = os.environ["FAKE_LOG"]
project = os.environ["FAKE_PROJECT"]


def record(kind, data=b""):
    with open(log, "a") as fh:
        fh.write(kind + "\t" + json.dumps(args) + "\t" + base64.b64encode(data).decode() + "\n")


def out_b64(text):
    sys.stdout.write(base64.b64encode(text.encode()).decode())


record("CALL")

if "get" in args and "nodes" in args:
    print("fake-node")
    raise SystemExit(0)

if "exec" in args:
    if "seaweedfs-0" in args:
        print("  " + project + " ")
        record("EXEC_OK")
        raise SystemExit(0)
    if "postgres-0" in args:
        if "-i" in args and os.isatty(0):
            print("TEST REFUSAL: kubectl exec -i inherited a TTY; pipe stdin or use </dev/null", file=sys.stderr)
            raise SystemExit(1)
        data = sys.stdin.buffer.read() if "-i" in args else b""
        record("EXEC_OK", data)
        raise SystemExit(0)
    print("UNHANDLED exec " + shlex.join(args), file=sys.stderr)
    raise SystemExit(2)

if "get" in args and "secret" in args:
    i = args.index("get")
    name = args[i + 2] if len(args) > i + 2 else ""
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    jp = next((a for a in args if a.startswith("jsonpath=")), "")
    if name == "seaweedfs-s3-config":
        out_b64(json.dumps({"identities": [{"name": project}]}))
    elif project == "despesas" and ns == "despesas" and name == "despesas":
        if "owner-db-url" in jp:
            out_b64("postgresql://despesas_owner:ownerpw@example.invalid/despesas")
        elif "app-db-url" in jp:
            out_b64("postgresql://despesas_app:apppw@example.invalid/despesas")
    elif project == "mlflow" and ns == "mlflow" and name == "mlflow" and "DB_PASSWORD" in jp:
        out_b64("mlflowpw")
    # wait_secret without jsonpath succeeds without output.
    raise SystemExit(0)

if any(word in args for word in ("annotate", "delete", "wait")):
    raise SystemExit(0)

print("UNHANDLED kubectl " + shlex.join(args), file=sys.stderr)
raise SystemExit(2)
'''


def write_fake_bin():
    kubectl = FAKE_BIN / "kubectl"
    kubectl.write_text(FAKE_KUBECTL)
    kubectl.chmod(0o755)
    sleep = FAKE_BIN / "sleep"
    sleep.write_text("#!/bin/sh\nexit 0\n")
    sleep.chmod(0o755)


def shell_tokens(text):
    lex = shlex.shlex(text, posix=True, punctuation_chars="|;&<>()")
    lex.whitespace_split = True
    # logical_lines removes real comments; disabling them here preserves # in ${x#foo}.
    lex.commenters = ""
    return list(lex)


def heredoc_specs(tokens):
    """Return (delimiter, strip_tabs) pairs for here-document operators."""
    specs = []
    for index, token in enumerate(tokens[:-1]):
        if token != "<<":
            continue
        delimiter = tokens[index + 1]
        strip_tabs = delimiter.startswith("-")
        if strip_tabs:
            delimiter = delimiter[1:]
        if delimiter:
            specs.append((delimiter, strip_tabs))
    return specs


def logical_lines(text):
    """Yield shell logical lines, including multiline quotes, excluding comments/heredoc bodies."""
    lines = text.splitlines()
    heredocs = []
    i = 0
    while i < len(lines):
        if heredocs:
            delimiter, strip_tabs = heredocs[0]
            candidate = lines[i].lstrip("\t") if strip_tabs else lines[i]
            i += 1
            if candidate == delimiter:
                heredocs.pop(0)
            continue

        start = i + 1
        buf = []
        quote = None
        word_start = True
        complete = False
        while i < len(lines) and not complete:
            line = lines[i]
            i += 1
            continuation = False
            in_comment = False
            j = 0
            while j < len(line):
                ch = line[j]
                if in_comment:
                    break
                if quote == "'":
                    buf.append(ch)
                    if ch == "'":
                        quote = None
                    j += 1
                    continue
                if ch == "\\":
                    if j + 1 == len(line):
                        # Backslash-newline is removed outside single quotes.
                        continuation = True
                        j += 1
                        continue
                    buf.extend((ch, line[j + 1]))
                    word_start = False
                    j += 2
                    continue
                if quote == '"':
                    buf.append(ch)
                    if ch == '"':
                        quote = None
                    j += 1
                    continue
                if ch in ("'", '"'):
                    quote = ch
                    buf.append(ch)
                    word_start = False
                    j += 1
                    continue
                if ch == "#" and word_start:
                    in_comment = True
                    j += 1
                    continue
                buf.append(ch)
                word_start = ch.isspace() or ch in ";|&()<>"
                j += 1

            if continuation:
                continue
            if quote is not None:
                buf.append("\n")
                continue
            complete = True

        logical = "".join(buf)
        if not logical.strip():
            continue
        yield start, logical
        try:
            tokens = shell_tokens(logical)
        except ValueError:
            # scan_text reports the parse error with its original line number.
            continue
        heredocs.extend(heredoc_specs(tokens))


def scan_text(text, label="<memory>"):
    """Return exec -i calls without pipe, heredoc, or input redirection."""
    violations = []
    for line_number, line in logical_lines(text):
        try:
            tokens = shell_tokens(line)
        except ValueError as exc:
            violations.append((label, line_number, f"unparseable shell: {exc}"))
            continue
        for index, token in enumerate(tokens):
            if token != "kubectl":
                continue
            has_input = index > 0 and tokens[index - 1] == "|"
            has_exec = False
            has_i = False
            cursor = index + 1
            while cursor < len(tokens) and tokens[cursor] not in {"|", ";", "&&", "||", "&"}:
                current = tokens[cursor]
                if current == "exec":
                    has_exec = True
                elif current == "-i":
                    has_i = True
                elif current in {"<", "<<", "<<<"}:
                    has_input = True
                cursor += 1
            if has_exec and has_i and not has_input:
                violations.append((label, line_number, line.strip()))
    return violations


def scan_paths(paths):
    violations = []
    for path in sorted(paths):
        violations.extend(scan_text(path.read_text(), str(path)))
    return violations


def production_paths(root=ROOT):
    paths = list((root / "scripts").glob("*.sh"))
    paths.extend((root / "envs" / "oracle").glob("*.sh"))
    return paths


def make_variant(project, prefix):
    spec = PROJECTS[project]
    variant = Path(tempfile.mkdtemp(prefix=f"{project}-{'pre' if prefix else 'post'}-", dir=TMP))
    scripts = variant / "scripts"
    scripts.mkdir()
    for name in COPY_FILES:
        shutil.copy2(SCRIPTS / name, scripts / name)
    target = scripts / spec["script"]
    text = target.read_text()
    if prefix:
        assert text.count(spec["redirect"]) == 1, f"redirect not found exactly once in {target}"
        target.write_text(text.replace(spec["redirect"], spec["redirect"].replace(" </dev/null", "")))
    else:
        assert text.count(spec["redirect"]) == 1, f"post-fix redirect missing in {target}"
    return variant


def run_pty(argv, env, timeout=30):
    """Run argv with stdin/stdout/stderr attached to a real PTY."""
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        argv,
        stdin=slave,
        stdout=slave,
        stderr=slave,
        env=env,
        close_fds=True,
        start_new_session=True,
    )
    os.close(slave)
    chunks = []

    def reader():
        while True:
            try:
                ready, _, _ = select.select([master], [], [], 0.1)
                if not ready:
                    if proc.poll() is not None:
                        return
                    continue
                data = os.read(master, 65536)
                if not data:
                    return
                chunks.append(data)
            except OSError:
                return

    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        try:
            os.killpg(proc.pid, 9)
        except ProcessLookupError:
            pass
        proc.wait()
        raise AssertionError(f"PTY command timed out: {argv}")
    finally:
        thread.join(timeout=2)
        os.close(master)
    return rc, b"".join(chunks).decode("utf-8", errors="replace")


def run_script(variant, project, log_name, use_pty):
    spec = PROJECTS[project]
    log = TMP / log_name
    config = TMP / f"{log_name}.kubeconfig"
    config.touch()
    env = os.environ.copy()
    env.update(
        {
            "PATH": str(FAKE_BIN) + os.pathsep + env.get("PATH", ""),
            "FAKE_LOG": str(log),
            "FAKE_PROJECT": project,
            "KUBECONFIG": str(config),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )
    argv = ["bash", str(variant / "scripts" / spec["script"]), "--apply"]
    if use_pty:
        rc, output = run_pty(argv, env)
    else:
        completed = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env,
            timeout=30,
            check=False,
        )
        rc, output = completed.returncode, completed.stdout.decode("utf-8", errors="replace")
    entries = []
    if log.exists():
        for line in log.read_text().splitlines():
            kind, payload, data = line.split("\t")
            entries.append((kind, json.loads(payload), base64.b64decode(data)))
    return rc, output, entries


def target_entries(entries, project, kind=None):
    revoke = PROJECTS[project]["revoke"]
    return [entry for entry in entries if revoke in entry[1] and (kind is None or entry[0] == kind)]


def check_project(project):
    spec = PROJECTS[project]
    pre = make_variant(project, prefix=True)
    post = make_variant(project, prefix=False)

    pre_scan = scan_paths(list((pre / "scripts").glob("*.sh")))
    assert any(spec["script"] in item[0] for item in pre_scan), f"{project}: static scan has no pre-fix teeth: {pre_scan}"
    post_scan = scan_paths(list((post / "scripts").glob("*.sh")))
    assert not post_scan, f"{project}: post-fix static violations: {post_scan}"
    print(f"ok - {project}: static scan fails pre-fix and passes post-fix")

    pre_rc, pre_output, pre_entries = run_script(pre, project, f"{project}-pre-pty.log", use_pty=True)
    assert pre_rc != 0, f"{project}: pre-fix PTY unexpectedly passed: {pre_output}"
    assert "TEST REFUSAL: kubectl exec -i inherited a TTY" in pre_output, pre_output
    pre_target_calls = target_entries(pre_entries, project, "CALL")
    assert len(pre_target_calls) == 1, f"{project}: expected one pre-fix target CALL: {pre_target_calls}"
    assert not target_entries(pre_entries, project, "EXEC_OK"), f"{project}: pre-fix REVOKE/GRANT executed"
    assert pre_entries[-1][0] == "CALL" and spec["revoke"] in pre_entries[-1][1], (
        f"{project}: mutations occurred after the TTY refusal: {pre_entries[-3:]}"
    )
    print(f"ok - {project}: pre-fix PTY refuses before REVOKE/GRANT with no later mutation")

    post_rc, post_output, post_entries = run_script(post, project, f"{project}-post-pty.log", use_pty=True)
    assert post_rc == 0, f"{project}: post-fix PTY failed ({post_rc}): {post_output}"
    assert spec["success"] in post_output, post_output
    assert "TEST REFUSAL" not in post_output, post_output
    post_target_ok = target_entries(post_entries, project, "EXEC_OK")
    assert len(post_target_ok) == 1, f"{project}: expected one successful target exec: {post_target_ok}"
    assert post_target_ok[0][2] == b"", f"{project}: psql -c stdin was not empty: {post_target_ok[0][2]!r}"
    assert pre_target_calls[0][1] == post_target_ok[0][1], f"{project}: argv changed between pre and post"
    if spec["grant"]:
        assert spec["grant"] in post_target_ok[0][1], f"{project}: GRANT argv was not preserved"
    print(f"ok - {project}: post-fix PTY succeeds with identical argv/SQL and empty psql -c stdin")

    sql_pipes = [entry for entry in post_entries if entry[0] == "EXEC_OK" and b"SELECT" in entry[2]]
    assert len(sql_pipes) >= spec["min_sql_pipes"], (
        f"{project}: expected {spec['min_sql_pipes']} non-TTY SQL pipes, got {len(sql_pipes)}"
    )
    print(f"ok - {project}: {len(sql_pipes)} pipe-fed SQL calls still deliver stdin")

    # Control: without a TTY, even the pre-fix copy sees EOF and succeeds. This pins the bug to TTY inheritance.
    control_rc, control_output, control_entries = run_script(pre, project, f"{project}-pre-nopty.log", use_pty=False)
    assert control_rc == 0, f"{project}: non-PTY pre-fix control failed: {control_output}"
    control_ok = target_entries(control_entries, project, "EXEC_OK")
    assert len(control_ok) == 1 and control_ok[0][2] == b"", f"{project}: bad non-PTY control: {control_ok}"
    print(f"ok - {project}: non-PTY control proves the failure is specific to TTY inheritance")

    post_control_rc, post_control_output, _ = run_script(post, project, f"{project}-post-nopty.log", use_pty=False)
    assert post_control_rc == 0, f"{project}: non-PTY post-fix control failed: {post_control_output}"
    print(f"ok - {project}: non-PTY post-fix control passes")


def check_scanner_units():
    bad = "kubectl -n data exec -i postgres-0 -- psql -c 'REVOKE X' >/dev/null"
    good_redirect = "kubectl -n data exec -i postgres-0 -- psql -c 'REVOKE X' </dev/null >/dev/null"
    good_pipe = "echo pw | kubectl -n data exec -i postgres-0 -- sh -c 'read PW' | grep ok"
    output_only_pipe = "kubectl -n data exec -i postgres-0 -- psql -c 'REVOKE X' | grep ok"
    heredoc = "kubectl -n data exec -i postgres-0 -- psql <<'SQL'\nSELECT 1;\nkubectl exec -i ignored-body\nSQL\n"
    multiline_bad = "kubectl -n data exec -i postgres-0 -- psql \\\n  -c 'REVOKE X' >/dev/null"
    multiline_good = "kubectl -n data exec -i postgres-0 -- psql \\\n  -c 'REVOKE X' </dev/null >/dev/null"

    assert len(scan_text(bad)) == 1
    assert not scan_text(good_redirect)
    assert not scan_text(good_pipe)
    assert len(scan_text(output_only_pipe)) == 1, "output pipe must not count as stdin"
    assert not scan_text(heredoc), "heredoc and its body must be accepted/ignored"
    assert not scan_text("# kubectl exec -i commented-out\n")
    assert len(scan_text(multiline_bad)) == 1
    assert not scan_text(multiline_good)
    print("ok - scanner units: redirect, input/output pipes, heredoc, comments and continuations")


def main():
    try:
        write_fake_bin()
        check_scanner_units()
        for project in PROJECTS:
            check_project(project)
        violations = scan_paths(production_paths())
        assert not violations, f"production exec -i violations: {violations}"
        print("ok - all production scripts/*.sh and envs/oracle/*.sh have explicit exec -i stdin")
        print("bootstrap TTY/static tests: OK")
        return 0
    except Exception as exc:
        print(f"not ok - {exc}", file=sys.stderr)
        return 1
    finally:
        shutil.rmtree(TMP, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
