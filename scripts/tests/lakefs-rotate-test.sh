#!/usr/bin/env bash
# Offline behavioral tests for lakefs-rotate.sh; STATEFUL fake kubectl/curl/uv, no cluster or cloud account.
# The fake kubectl keeps its state in files (CronJob suspend flags, Argo automated flags, deployment replicas,
# ConfigMaps) so a scenario can mutate the world BETWEEN calls (late Argo reset, consumer flip, OLD recreated)
# and every call is appended to an ordered log.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/state"
export FAKE_LOG="$TMP/calls.log"
export FAKE_STATE="$TMP/state"
: > "$FAKE_LOG"

# ---------------------------------------------------------------- STATEFUL fake kubectl
cat > "$TMP/bin/kubectl" <<'PY'
#!/usr/bin/env python3
"""Stateful fake kubectl. State lives in $FAKE_STATE as JSON files; every call is logged in order.
Scenario knobs come from $FAKE_SCENARIO. Mutations (patch/scale/create/delete/apply) UPDATE the state, so a
test can flip the world between two reads (late Argo reset, consumer flip, OLD 404->200)."""
import base64, json, os, sys, time

args = sys.argv[1:]
STATE = os.environ["FAKE_STATE"]
LOG = os.environ["FAKE_LOG"]
scenario = os.environ.get("FAKE_SCENARIO", "safe")

with open(LOG, "a") as log:
    log.write("kubectl " + " ".join(args) + "\n")

def load(name, default):
    try:
        with open(os.path.join(STATE, name)) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default

def save(name, value):
    with open(os.path.join(STATE, name), "w") as fh:
        json.dump(value, fh)

def bump(counter):
    """Call-counted mutation hook: scenarios use it to flip the world after N reads of a resource."""
    n = load(counter, 0) + 1
    save(counter, n)
    return n

def maybe_fire_pre_flip():
    """M2/item-1 hook: once Argo root is reactivated (root_automated true in state) and the marker file
    $FAKE_STATE/flip-pre-after-argo exists (content: the cronjob ref to flip, default backup/pg-backup),
    flip that PRE CronJob to suspend=false EXACTLY ONCE — simulating Git declaring suspend:false and Argo
    syncing it the moment automation resumed. Fires only on cronjob reads, only while root is ON, once."""
    marker = os.path.join(STATE, "flip-pre-after-argo")
    fired = os.path.join(STATE, "flip-pre-fired")
    if not os.path.exists(marker) or os.path.exists(fired):
        return
    if not load("argo", {}).get("root_automated"):
        return
    try:
        ref = open(marker).read().strip() or "backup/pg-backup"
    except OSError:
        ref = "backup/pg-backup"
    cj = load("cronjobs", {})
    if ref in cj and cj[ref].get("present"):
        cj[ref]["suspend"] = False
        save("cronjobs", cj)
    open(fired, "w").close()

def serve_override(name):
    """If $FAKE_STATE/<name> exists, print it verbatim and return True (test-controlled API payloads)."""
    path = os.path.join(STATE, name)
    if os.path.exists(path):
        with open(path) as fh:
            sys.stdout.write(fh.read())
        return True
    return False

# ---- init defaults on first call
if not os.path.exists(os.path.join(STATE, "init")):
    save("init", True)
    save("argo", {"root_automated": True, "appsets": {"projects": True},
                  "applications": {"root": True, "ingest": True, "lake-config": True}})
    # Environment-dependent: the LOCAL cluster has no backup/ops namespaces (envs/local has no backup/),
    # so those CronJobs are ABSENT there; on ORACLE they exist. This matches verify_env's markers.
    # cost-guard is a pure environment marker (not a rotation writer); lake-sync is both.
    is_oracle = os.environ.get("LAKEFS_ROTATE_ENV") == "oracle"
    cronjobs = {"ingest/spool-retention": {"present": True, "suspend": False},
                "data/lakefs-gc": {"present": True, "suspend": False},
                "ops/cost-guard": {"present": is_oracle, "suspend": False}}
    for ref in ("backup/pg-backup", "backup/lake-sync", "ops/lake-restore-drill"):
        cronjobs[ref] = {"present": is_oracle, "suspend": False}
    # scenario overrides for the verify_env marker tests
    scenario = os.environ.get("FAKE_SCENARIO", "safe")
    if scenario == "oracle":
        for ref in ("backup/pg-backup", "backup/lake-sync", "ops/lake-restore-drill", "ops/cost-guard"):
            cronjobs[ref] = {"present": True, "suspend": False}
    elif scenario == "oracle-incomplete":
        cronjobs["ops/cost-guard"] = {"present": False, "suspend": False}   # missing marker
        cronjobs["backup/lake-sync"] = {"present": True, "suspend": False}
    save("cronjobs", cronjobs)
    save("deployments", {"ingest/writer": 1, "airflow/airflow-scheduler": 1, "airflow/airflow-api-server": 1})
    save("configmaps", {})
    # scenario: mixed baseline (one PRE, one ABSENT) — force presence regardless of the environment
    if scenario == "mixed-baseline":
        cj = load("cronjobs", {})
        cj["backup/pg-backup"] = {"present": True, "suspend": True}   # PRE: already suspended before
        cj["ops/lake-restore-drill"] = {"present": False, "suspend": False}  # ABSENT
        save("cronjobs", cj)
    if scenario == "pre-in-git-false":
        cj = load("cronjobs", {})
        cj["backup/pg-backup"] = {"present": True, "suspend": True}   # PRE
        save("cronjobs", cj)

# ---- config (context/cluster for the baseline key)
if args[:2] == ["config", "current-context"]:
    print(os.environ.get("FAKE_CONTEXT", "fake-context")); raise SystemExit(0)
if args[:2] == ["config", "view"]:
    print(os.environ.get("FAKE_CLUSTER", "fake-cluster")); raise SystemExit(0)

# ---- port-forward: stay alive unless the scenario kills the child
if "port-forward" in args:
    if scenario == "forward-dead-child":
        raise SystemExit(1)                               # the child dies immediately
    # For postgres (remote port 5432), open a REAL TCP listener on the local port that answers the
    # SSLRequest probe with 'N' (SSL refused) — the pg_probe identity check needs a real socket answer.
    # The socket is bound SYNCHRONOUSLY before sleeping so the probe never races the listener.
    pf_index = args.index("port-forward")
    mapping = args[pf_index + 2] if len(args) > pf_index + 2 else ""
    if ":5432" in mapping:
        local_port = int(mapping.split(":")[0])
        import socket, threading
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", local_port))
        srv.listen(5)
        def pg_accept_loop():
            while True:
                try:
                    conn, _ = srv.accept()
                    conn.recv(8)
                    conn.sendall(b"N")
                    conn.close()
                except OSError:
                    break
        threading.Thread(target=pg_accept_loop, daemon=True).start()
    time.sleep(300)

# ---- exec
if "exec" in args:
    if any("s3.bucket.delete" in a for a in args):
        # A reached weed-shell delete always "succeeds" in the fake and drops the marker; whether the
        # bucket still exists afterwards is controlled ONLY by the uv bucket-exists knob (scenario or
        # FAKE_BUCKET_EXISTS), so bucket-stuck still refuses at the post-delete verification.
        open(LOG + ".bucket-deleted", "w").close()
        raise SystemExit(0)
    if "df -Pk" in " ".join(args):
        print("Filesystem 1024-blocks Used Available Capacity Mounted on")
        print("/dev/disk 1000000000 1 999999999 1% /data")
        raise SystemExit(0)
    if "printenv" in args:
        # writer pod env: scenario can make one pod report the WRONG repository
        pod = next((a for a in args if a.startswith("pod/")), "")
        if scenario == "writer-wrong-env" and "writer" in pod:
            print("old")
        else:
            print(os.environ.get("FAKE_WRITER_REPO", "new"))
        raise SystemExit(0)
    raise SystemExit(0)

# ---- mutations update the state
if "patch" in args:
    i = args.index("patch")
    resource, name = args[i + 1], args[i + 2]
    patch = next((a for a in args if a.startswith("{")), "{}")
    try:
        body = json.loads(patch)
    except ValueError:
        body = {}
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    if resource == "application" and ns == "argocd":
        argo = load("argo", {})
        automated = (((body.get("spec") or {}).get("syncPolicy") or {}).get("automated", "KEEP"))
        if name == "root":
            argo["root_automated"] = isinstance(automated, dict)
        else:
            argo.setdefault("applications", {})[name] = isinstance(automated, dict)
        save("argo", argo)
    elif resource == "applicationset":
        argo = load("argo", {})
        automated = ((((body.get("spec") or {}).get("template") or {}).get("spec") or {}).get("syncPolicy") or {}).get("automated", "KEEP")
        argo.setdefault("appsets", {})[name] = isinstance(automated, dict)
        save("argo", argo)
    elif resource == "cronjob":
        ref = f"{ns}/{name}"
        cj = load("cronjobs", {})
        suspend = ((body.get("spec") or {}).get("suspend", "KEEP"))
        # F1: a real patch error (distinct from NotFound) must still make rollback CRITICAL.
        if os.environ.get("FAKE_PATCH_FAIL") == ref:
            print(f"simulated API failure patching {ref}", file=sys.stderr)
            raise SystemExit(1)
        # F1/F6e: realistic NotFound — patching an ABSENT CronJob fails (kubectl does NOT create on patch).
        # Behind FAKE_NOTFOUND_REALISTIC=1 so existing tests keeping the old auto-create behaviour pass.
        if os.environ.get("FAKE_NOTFOUND_REALISTIC") == "1":
            entry = cj.get(ref)
            if entry is None or not entry.get("present"):
                print(f'Error from server (NotFound): cronjobs.batch "{name}" not found', file=sys.stderr)
                raise SystemExit(1)
        entry = cj.setdefault(ref, {"present": True, "suspend": False})
        if isinstance(suspend, bool):
            entry["suspend"] = suspend
            entry["present"] = True
        save("cronjobs", cj)
    raise SystemExit(0)

if "scale" in args:
    i = args.index("scale")
    resource, name = args[i + 1], args[i + 2]
    replicas = 0
    for a in args:
        if a.startswith("--replicas="):
            replicas = int(a.split("=", 1)[1])
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    deps = load("deployments", {})
    deps[f"{ns}/{name}"] = replicas
    save("deployments", deps)
    # F6b: after the LAST deployment is restored in step 5, flip one MAIN CronJob before step 6 reads it.
    if (os.environ.get("FAKE_FINALIZE_FLIP") == "1" and replicas > 0
            and ns == "airflow" and name == "airflow-api-server"
            and load("argo", {}).get("root_automated")):
        cj = load("cronjobs", {})
        entry = cj.get("ingest/spool-retention")
        if entry and entry.get("present"):
            entry["suspend"] = True
            save("cronjobs", cj)
            open(os.path.join(STATE, "finalize-flip-fired"), "w").close()
    raise SystemExit(0)

if "delete" in args and "pod" in args:
    raise SystemExit(0)                                   # writer pod delete: always succeeds here

if "create" in args and "configmap" in args:
    # narrow lake-config sync: --dry-run=client -o yaml | kubectl apply -f - ; record the apply
    if "apply" in args:
        pass
    raise SystemExit(0)

if "apply" in args:
    # the narrow sync pipe: record which namespace got the ConfigMap
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    cms = load("configmaps", {})
    cms[ns] = os.environ.get("FAKE_WRITER_REPO", "new")
    save("configmaps", cms)
    raise SystemExit(0)

if "create" in args and "job" in args:
    raise SystemExit(0)

if "wait" in args or "rollout" in args:
    if scenario == "rollout-fails" and "rollout" in args:
        print("error: rollout failed", file=sys.stderr); raise SystemExit(1)
    raise SystemExit(0)

if "logs" in args:
    # FAKE_DRILL_LOG: the line a restore-drill job log prints (Oracle delete-old drill gate / resume phase 5)
    drill_log = os.environ.get("FAKE_DRILL_LOG", "")
    if drill_log:
        print(drill_log)
    raise SystemExit(0)

# ---- reads
if "get" not in args:
    raise SystemExit(0)
i = args.index("get")
resource = args[i + 1]
name = args[i + 2] if len(args) > i + 2 else ""
ns = args[args.index("-n") + 1] if "-n" in args else ""
jsonpath = next((a for a in args if a.startswith("jsonpath=")), "")
as_json = "-o" in args and "json" in args

if resource == "namespace":
    if scenario == "env-error":
        print("simulated namespace API error", file=sys.stderr); raise SystemExit(1)
    # The backup namespace exists whenever the declared environment is oracle (same driver as the
    # cronjob markers in init), so oracle flows can combine any scenario with --env oracle.
    if scenario in ("oracle", "oracle-incomplete") or os.environ.get("LAKEFS_ROTATE_ENV") == "oracle":
        print("backup")
    raise SystemExit(0)

if resource == "nodes":
    print("fake-node"); raise SystemExit(0)

if resource == "cronjob" and not as_json:
    # jsonpath read of a single cronjob. Purely state-driven: present cronjobs answer, absent ones return
    # empty success (--ignore-not-found). The verify_env markers (backup/lake-sync, ops/cost-guard) are
    # ordinary entries in the state: present on oracle, absent on local.
    maybe_fire_pre_flip()
    ref = f"{ns}/{name}"
    cj = load("cronjobs", {}).get(ref)
    if scenario == "env-error" and name in ("lake-sync", "cost-guard"):
        print("simulated environment API error", file=sys.stderr); raise SystemExit(1)
    if not cj or not cj.get("present"):
        raise SystemExit(0)                               # --ignore-not-found: empty success
    if "spec.suspend" in jsonpath:
        suspend = cj.get("suspend")
        if suspend is None:
            raise SystemExit(0)                           # field absent: jsonpath prints empty
        print("true" if suspend else "false")
    else:
        print(name)
    raise SystemExit(0)

if resource == "cronjob" and as_json:
    maybe_fire_pre_flip()
    ref = f"{ns}/{name}"
    # LOW-2: tests export this only immediately before finalize_rollback, so earlier baseline/pause
    # reads are unaffected. A real API read error must never turn into a blind patch.
    if os.environ.get("FAKE_CRONJOB_READ_FAIL") == ref:
        print(f"simulated API read failure for {ref}", file=sys.stderr)
        raise SystemExit(1)
    cj = load("cronjobs", {}).get(ref)
    if not cj or not cj.get("present"):
        raise SystemExit(0)                               # --ignore-not-found: empty
    spec = {}
    suspend = cj.get("suspend")
    if suspend is not None:
        spec["suspend"] = bool(suspend)
    # suspend=None means the FIELD IS ABSENT (simulating an Argo reset that removed it)
    print(json.dumps({"metadata": {"name": name, "namespace": ns}, "spec": spec}))
    raise SystemExit(0)

if resource == "deployment" and as_json:
    ref = f"{ns}/{name}"
    deps = load("deployments", {})
    if ref not in deps:
        raise SystemExit(0)
    print(json.dumps({"metadata": {"name": name, "namespace": ns}, "spec": {"replicas": deps[ref]}}))
    raise SystemExit(0)

if resource == "deployment" and not as_json:
    ref = f"{ns}/{name}"
    # LOW-1/read-back probes: exported only immediately before finalize_rollback.
    if os.environ.get("FAKE_DEPLOYMENT_READ_FAIL") == ref:
        print(f"simulated API read failure for deployment {ref}", file=sys.stderr)
        raise SystemExit(1)
    if os.environ.get("FAKE_DEPLOYMENT_READ_VALUE_REF") == ref:
        print(os.environ.get("FAKE_DEPLOYMENT_READ_VALUE", ""))
        raise SystemExit(0)
    deps = load("deployments", {})
    replicas = deps.get(ref, 0)
    if "spec.replicas" in jsonpath and '{"/"}' not in jsonpath:
        # verify_pause_intact reads {.spec.replicas} alone: print just the count
        if ref not in deps:
            raise SystemExit(0)                       # --ignore-not-found: absent
        print(replicas)
    elif scenario == "writer-running" and name == "writer":
        print("0/1")                                   # status never catches up: wait_deployment_zero must refuse
    else:
        print(f"{replicas}/{replicas}")
    raise SystemExit(0)

if resource == "application" and ns == "argocd":
    argo = load("argo", {})
    if as_json:
        # Test-controlled payload override (item 4): serve arbitrary root Application JSON so the REAL
        # capture_baseline/rigid_automated schema validation can be driven with malformed shapes.
        if name == "root" and serve_override("root-app.json"):
            raise SystemExit(0)
        if name == "root":
            automated = {"prune": True, "selfHeal": True} if argo.get("root_automated") else None
            spec = {"syncPolicy": ({"automated": automated} if automated else {})}
            print(json.dumps({"metadata": {"name": "root", "namespace": "argocd"}, "spec": spec}))
        else:
            app_auto = argo.get("applications", {}).get(name, False)
            spec = {"syncPolicy": ({"automated": {"prune": True}} if app_auto else {})}
            print(json.dumps({"metadata": {"name": name, "namespace": "argocd"}, "spec": spec}))
        raise SystemExit(0)
    if "syncPolicy.automated" in jsonpath:
        # Single-application jsonpath read: root uses root_automated, others use applications[name]
        if name == "root":
            # LOW-1: exported only immediately before finalize_rollback's structured read-back.
            if os.environ.get("FAKE_ROOT_READBACK_FAIL") == "1":
                print("simulated rollback root read-back failure", file=sys.stderr)
                raise SystemExit(1)
            # F4/F6d: step 1 = first read, convergence step 4 = second, final step 6 = third.
            count = bump("root-jsonpath-count")
            if os.environ.get("FAKE_ROOT_READ_FAIL_AT") == str(count):
                print(f"simulated root read failure at read {count}", file=sys.stderr)
                raise SystemExit(1)
            if os.environ.get("FAKE_ROOT_FLIP_AT") == str(count):
                argo["root_automated"] = True
                save("argo", argo)
                open(os.path.join(STATE, "root-flip-fired"), "w").close()
            print('{"prune":true}' if argo.get("root_automated") else "")
        else:
            print('{"prune":true}' if argo.get("applications", {}).get(name, False) else "")
    raise SystemExit(0)

if resource == "applicationset" and ns == "argocd":
    # Singular ApplicationSet read (verify_pause_intact checks each baseline appset individually)
    argo = load("argo", {})
    if as_json:
        app_auto = argo.get("appsets", {}).get(name, False)
        spec = {"template": {"spec": {"syncPolicy": ({"automated": {"prune": True}} if app_auto else {})}}}
        print(json.dumps({"metadata": {"name": name, "namespace": "argocd"}, "spec": spec}))
        raise SystemExit(0)
    if "syncPolicy.automated" in jsonpath:
        print('{"prune":true}' if argo.get("appsets", {}).get(name, False) else "")
    raise SystemExit(0)

if resource == "applicationsets":
    argo = load("argo", {})
    if as_json:
        if serve_override("sets-list.json"):
            raise SystemExit(0)
        items = [{"metadata": {"name": n, "namespace": "argocd"},
                  "spec": {"template": {"spec": {"syncPolicy": ({"automated": {"prune": True}} if v else {})}}}}
                 for n, v in argo.get("appsets", {}).items()]
        print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
    else:
        for n in argo.get("appsets", {}):
            print(n)
    raise SystemExit(0)

if resource == "applications":
    argo = load("argo", {})
    if as_json:
        if serve_override("apps-list.json"):
            raise SystemExit(0)
        items = [{"metadata": {"name": n, "namespace": "argocd"},
                  "spec": {"syncPolicy": ({"automated": {"prune": True}} if v else {})}}
                 for n, v in argo.get("applications", {}).items()]
        print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
    else:
        for n in argo.get("applications", {}):
            print(n)
    raise SystemExit(0)

if resource == "configmaps" and as_json:
    # structured all-namespace listing for all_repo_consumers / check_consumers.
    # Validation-refusal shapes (invalid JSON, duplicates, missing/malformed values, wrong repo) are
    # tested DIRECTLY against the real check_consumers with file fixtures (see the check_consumers
    # section), so this fake keeps only the mutable between-reads flip scenarios.
    bump("consumers-count")
    count = load("consumers-count", 0)
    namespaces = ["data", "ingest", "airflow"] + (["backup", "ops"] if os.environ.get("LAKEFS_ROTATE_ENV") == "oracle" else [])
    repo = os.environ.get("FAKE_CONSUMER_REPO", "new")
    # late-reset-convergence: after the convergence sleep fired the delayed reset, consumers flip back
    if scenario == "late-reset-convergence" and os.path.exists(os.path.join(STATE, "late-reset-fired")):
        repo = "old"
    items = []
    for n in namespaces:
        value = repo
        if scenario == "consumers-flip-delete" and count >= 2 and n == "ingest":
            value = "old"                                # flips back between the first and second read
        elif scenario == "bucket-boundary-consumer-flip" and count >= 3 and n == "ingest":
            value = "old"                                # flips at the item-12 bucket-delete boundary (normal)
        elif scenario == "bucket-only-boundary-consumer-flip" and count >= 3 and n == "ingest":
            value = "old"                                # flips at the item-12 bucket-delete boundary (--bucket-only)
        elif scenario == "consumers-flip-undo" and count >= 2 and n == "data":
            value = "new"                                # flips between the undo early check and its revalidation
        elif scenario == "rotate-mixed" and n == "ingest":
            value = "someone-else"                      # one consumer does NOT name the rotate source
        item = {"metadata": {"name": "lake-repository", "namespace": n}}
        if value is not None:
            item["data"] = {"LAKEFS_REPOSITORY": value}
        items.append(item)
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
    raise SystemExit(0)

if resource == "configmap":
    cms = load("configmaps", {})
    print(cms.get(ns, ""))
    raise SystemExit(0)

if resource == "secret":
    key = jsonpath.split(".")[-1].rstrip("}") if jsonpath else ""
    if scenario == "secret-empty" and key == "ADMIN_SECRET_ACCESS_KEY":
        raise SystemExit(0)                               # empty secret: must refuse
    if key == "DATABASE_URL":
        # a realistic DSN naming the cluster-internal postgres host (the rewrite target)
        value = "postgresql://ingest:pw@postgres.data.svc.cluster.local:5432/ingest"
    else:
        value = f"SENTINEL-{key}"
    print(base64.b64encode(value.encode()).decode())
    raise SystemExit(0)

if resource == "pods":
    if any(a.startswith("jsonpath=") for a in args):
        if scenario == "pending":
            print("task=Pending")
        elif scenario == "pod-error":
            raise SystemExit(1)
        elif "-l" in args and "app=writer" in args:
            print("writer-abc123\nwriter-def456")
        raise SystemExit(0)
    if scenario == "pods-list-error":
        print("simulated pods API error", file=sys.stderr); raise SystemExit(1)
    # structured pod listing for assert_no_active_jobs
    pods = load("pods", [])
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": pods}))
    raise SystemExit(0)

if resource == "jobs":
    if any(a.startswith("jsonpath=") for a in args):
        # FAKE_DRILL_JOB: name of a succeeded lake-restore-drill job (Oracle delete-old drill gate)
        drill_job = os.environ.get("FAKE_DRILL_JOB", "")
        if drill_job:
            print(drill_job)
        raise SystemExit(0)
    if scenario == "jobs-list-error":
        print("simulated jobs API error", file=sys.stderr); raise SystemExit(1)
    jobs = load("jobs", [])
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": jobs}))
    raise SystemExit(0)

print(f"unexpected resource {resource}: {args}", file=sys.stderr)
raise SystemExit(2)
PY

# ---------------------------------------------------------------- fake curl (lakeFS API)
cat > "$TMP/bin/curl" <<'PY'
#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
scenario = os.environ.get("FAKE_SCENARIO", "safe")
STATE = os.environ["FAKE_STATE"]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write("curl " + " ".join(args) + "\n")
url = args[-1]

# forward-dead-child: the port-forward child died, so NOTHING listens on the probe port. Simulate
# "connection refused" (curl exit 7, no output) — otherwise this very fake would answer the identity
# probe for any URL and forward() would succeed before the dead child is noticed.
if scenario == "forward-dead-child":
    raise SystemExit(7)

def load(name, default):
    try:
        with open(os.path.join(STATE, name)) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default

def save(name, value):
    with open(os.path.join(STATE, name), "w") as fh:
        json.dump(value, fh)

def default_repos():
    """The repository inventory the fake lakeFS API starts from. FAKE_REPOS_JSON overrides it wholesale
    (test-controlled: e.g. NEW absent for the rotate fresh-create path)."""
    override = os.environ.get("FAKE_REPOS_JSON", "")
    if override:
        return json.loads(override)
    repos = {"old": {"storage_namespace": "s3://old-bucket", "default_branch": "main"},
             "new": {"storage_namespace": "s3://new-bucket", "default_branch": "main"}}
    if scenario in ("bucket-only-ready", "bucket-only-boundary-old-appears"):
        repos = {"new": {"storage_namespace": "s3://new-bucket", "default_branch": "main"}}  # old absent
    return repos

# identity probes (unauthenticated, before credentials)
if "/api/v1/health" in url:
    print('{"status":"healthy"}'); raise SystemExit(0)
if url.rstrip("/").endswith(":8333") or url.endswith("/") and "127.0.0.1" in url and "api" not in url:
    print('<?xml version="1.0"?><ListAllMyBucketsResult></ListAllMyBucketsResult>'); raise SystemExit(0)

method = "GET"
if "-X" in args:
    method = args[args.index("-X") + 1]

if "-w" in args and "%{http_code}" in args:
    # status-capturing call; body goes to -o file
    out_file = args[args.index("-o") + 1] if "-o" in args else "/dev/null"
    code = "200"
    body = "{}"
    if method == "DELETE":
        repo = url.rstrip("/").split("/")[-1]
        repos = load("repos", default_repos())
        if scenario == "delete-fails":
            code, body = "500", '{"message":"boom"}'
        elif repo in repos:
            del repos[repo]
            save("repos", repos)
            code, body = "200", "{}"
        else:
            code, body = "404", '{"message":"not found"}'
    elif "/metadata" in url:
        repo = url.rstrip("/").split("/")[-2]
        default_meta = {"old": {"rotation_state": "read-only", "rotated_to": "new", "rotation_id": "rot-1",
                                "read_only_at": "2000-01-01T00:00:00Z",
                                "delete_not_before": "2000-01-31T00:00:00Z",
                                "rotation_resume_id": "rot-1",
                                "rotation_resumed_at": "2000-01-02T00:00:00Z"}}
        meta = load("meta", default_meta).get(repo, {})
        code, body = "200", json.dumps(meta)
    elif "/commits" in url:
        # L3 bronze poll: controlled HTTP/status/schema sequences, counted per fake world.
        n = load("bronze-polls", 0) + 1
        save("bronze-polls", n)
        if scenario == "bronze-network-then-ok" and n == 1:
            print("simulated bronze network failure", file=sys.stderr)
            raise SystemExit(1)
        if scenario == "bronze-500":
            code, body = "500", '{"message":"internal"}'
        elif scenario == "bronze-500-then-ok" and n == 1:
            code, body = "500", '{"message":"internal"}'
        elif scenario == "bronze-401":
            code, body = "401", '{"message":"unauthorized"}'
        elif scenario == "bronze-malformed":
            code, body = "200", "not json {"
        elif scenario == "bronze-schema":
            code, body = "200", json.dumps({"results": [{"message": "bronze dt=2026-01-01"}]})
        elif scenario == "bronze-empty":
            code, body = "200", json.dumps({"results": []})
        else:
            code, body = "200", json.dumps({"results": [{"message": "bronze dt=2026-01-01",
                                                          "creation_date": 9999999999}],
                                                     "pagination": {"has_more": False}})
    elif "/repositories/" in url:
        repo = url.rstrip("/").split("/")[-1].split("?")[0]
        repos = load("repos", default_repos())
        # item 12 boundary (normal path): OLD was DELETEd, the post-DELETE read sees 404, then OLD is
        # "recreated" before the item-12 bucket-delete boundary read — which must refuse the bucket DELETE.
        if scenario == "bucket-boundary-old-recreated" and repo == "old" and repo not in repos:
            n = load("old-postdelete-reads", 0) + 1
            save("old-postdelete-reads", n)
            if n >= 2:
                repos["old"] = {"storage_namespace": "s3://old-bucket", "default_branch": "main"}
                save("repos", repos)
        # item 12 boundary (--bucket-only): OLD starts absent; early reads see 404; at the item-12
        # boundary read (3rd read of OLD) it "appears" — which must refuse the bucket DELETE.
        if scenario == "bucket-only-boundary-old-appears" and repo == "old":
            n = load("old-reads", 0) + 1
            save("old-reads", n)
            if n >= 3:
                repos["old"] = {"storage_namespace": "s3://old-bucket", "default_branch": "main"}
                save("repos", repos)
        if scenario == "get-500":
            code, body = "500", '{"message":"internal"}'
        elif scenario == "get-403":
            code, body = "403", '{"message":"forbidden"}'
        elif scenario == "get-malformed":
            code, body = "200", "not json {"
        elif repo in repos:
            code, body = "200", json.dumps(repos[repo])
        else:
            code, body = "404", '{"message":"not found"}'
    with open(out_file, "w") as fh:
        fh.write(body)
    # Status proof line: tests assert the exact HTTP status each call returned (e.g. the NEW 404 of the
    # rotate fresh-create path), not just that a call happened.
    with open(os.environ["FAKE_LOG"], "a") as log:
        log.write(f"curl-status {code} {method} {url}\n")
    print(code)
    raise SystemExit(0)

# plain GET (body to stdout)
if method == "GET" and "/repositories/" in url and "/commits" in url:
    print(json.dumps({"results": [{"message": "bronze dt=2026-01-01", "creation_date": 9999999999}],"pagination": {"has_more": False}}))
    raise SystemExit(0)
if method == "GET" and "/metadata" in url:
    repo = url.rstrip("/").split("/")[-2]
    default_meta = {"old": {"rotation_state": "read-only", "rotated_to": "new", "rotation_id": "rot-1",
                            "read_only_at": "2000-01-01T00:00:00Z",
                            "delete_not_before": "2000-01-31T00:00:00Z",
                            "rotation_resume_id": "rot-1",
                            "rotation_resumed_at": "2000-01-02T00:00:00Z"}}
    print(json.dumps(load("meta", default_meta).get(repo, {})))
    raise SystemExit(0)
if method == "GET" and "/repositories/" in url:
    repo = url.rstrip("/").split("/")[-1].split("?")[0]
    repos = load("repos", default_repos())
    if repo in repos:
        print(json.dumps(repos[repo]))
    else:
        print(json.dumps({}))
    raise SystemExit(0)
print(f"unexpected curl: {args}", file=sys.stderr)
raise SystemExit(2)
PY

# ---------------------------------------------------------------- fake uv (the py() helper)
cat > "$TMP/bin/uv" <<'SH'
#!/bin/sh
echo "uv $*" >> "$FAKE_LOG"
case " $* " in
  *" resume-check "*)
    [ "$FAKE_SCENARIO" = resume-check-error ] && { echo "REFUSED: simulated resume-check failure" >&2; exit 1; }
    echo "new: destination, bucket and rotation state verified"; exit 0 ;;
  *" mark-resumed "*)
    [ "$FAKE_SCENARIO" = mark-resumed-error ] && { echo "REFUSED: simulated mark-resumed failure" >&2; exit 1; }
    echo "old: resume rot-1 recorded"; exit 0 ;;
  *" undo-check "*) echo "new"; exit 0 ;;
  *" source-head "*)
    [ "$FAKE_SCENARIO" = source-advanced ] && { echo "REFUSED: main of old has advanced" >&2; exit 1; }
    echo "old: main still at the seeded commit abc123"; exit 0 ;;
  *" check-retention "*)
    n=0; [ -f "$FAKE_STATE/retention-count" ] && n=$(cat "$FAKE_STATE/retention-count")
    n=$((n+1)); echo "$n" > "$FAKE_STATE/retention-count"
    case "$FAKE_SCENARIO" in
      retention-fails) echo "REFUSED: simulated retention failure" >&2; exit 1 ;;
      bucket-boundary-proof-flip)
        # Normal path: calls 1 (early) + 2 (pre-DELETE) pass; call 3 (item 12, before bucket DELETE) fails
        [ "$n" -ge 3 ] && { echo "REFUSED: proof changed at the bucket-delete boundary" >&2; exit 1; } ;;
      bucket-only-boundary-proof-flip)
        # --bucket-only: calls 1 (early) + 2 (pre-delete revalidation) pass; call 3 (item 12) fails
        [ "$n" -ge 3 ] && { echo "REFUSED: proof changed at the bucket-delete boundary" >&2; exit 1; } ;;
    esac
    echo "retention proof verified"; exit 0 ;;
  *" status "*)
    cat <<'JSON'
{"repository":"new","storage_namespace":"s3://new-bucket","metadata":{"rotation_from":"old","rotation_id":"rot-1","rotation_resume_id":"rot-1","rotation_started_at":"2000-01-01T00:00:00Z","rotation_old_bucket":"old-bucket","rotation_resumed_at":"2000-01-02T00:00:00Z","rotation_read_only_at":"2000-01-01T00:00:00Z","rotation_delete_not_before":"2000-01-31T00:00:00Z"},"releases":["gold-v1.0.0_202601010000"],"release_count":25,"latest_stable":{"release":"gold-v1.0.0_202601010000"}}
JSON
    exit 0 ;;
  *" bucket-others "*)
    # mutable fake: a sharing repository appears late (call-counted)
    case "$FAKE_SCENARIO" in
      sharing-late)
        n=0; [ -f "$FAKE_STATE/bothers-count" ] && n=$(cat "$FAKE_STATE/bothers-count")
        n=$((n+1)); echo "$n" > "$FAKE_STATE/bothers-count"
        [ "$n" -ge 2 ] && echo "sharing-repo" || echo "" ;;
      *) echo "" ;;
    esac
    exit 0 ;;
  *" bucket-exists "*)
    # FAKE_BUCKET_EXISTS overrides the scenario: true | false | auto (true until the weed-delete marker
    # exists) | any other string (returned verbatim -> the script must refuse it as unrecognized).
    if [ -n "${FAKE_BUCKET_EXISTS:-}" ]; then
      case "$FAKE_BUCKET_EXISTS" in
        true) echo true ;;
        false) echo false ;;
        auto) [ -f "$FAKE_LOG.bucket-deleted" ] && echo false || echo true ;;
        *) echo "$FAKE_BUCKET_EXISTS" ;;
      esac
      exit 0
    fi
    case "$FAKE_SCENARIO" in
      bucket-stuck) echo true ;;
      bucket-error) echo "Error: s3.bucket.list failed" ;;
      bucket-delete-ok|bucket-only-ready) [ -f "$FAKE_LOG.bucket-deleted" ] && echo false || echo true ;;
      *) echo false ;;
    esac
    exit 0 ;;
  *" measure "*)
    echo "repository old: storage namespace s3://old-bucket, 1 branches, 1 tags"
    echo "  TO COPY (main without _lakefs_actions/): 10 objects, 100.0 MB"
    exit 0 ;;
  *" seed "*|*" bootstrap "*|*" read-only "*|*" writable "*)
    [ "$FAKE_SCENARIO" = "py-step-fails" ] && { echo "REFUSED: simulated py failure" >&2; exit 1; }
    echo "ok: $*"; exit 0 ;;
  *reconcile.py*)
    [ "$FAKE_SCENARIO" = "reconcile-fails" ] && { echo "REFUSED: simulated reconcile failure" >&2; exit 1; }
    echo "OK reconcile ${LAKEFS_REPOSITORY:-new}"; exit 0 ;;
  *install_hooks.py*)
    [ "$FAKE_SCENARIO" = "hooks-fail" ] && { echo "REFUSED: simulated hooks failure" >&2; exit 1; }
    echo "hooks installed for ${LAKEFS_REPOSITORY:-new}"; exit 0 ;;
esac
exit "${FAKE_UV_RC:-0}"
SH

# fake lakefs-repo.sh (phase 2 of rotate --apply)
cat > "$TMP/bin/lakefs-repo.sh" <<'SH'
#!/bin/sh
echo "lakefs-repo.sh $*" >> "$FAKE_LOG"
[ "$FAKE_SCENARIO" = "repo-script-fails" ] && exit 1
exit 0
SH

# fake lake-restore-test.sh (oracle resume phase 5)
cat > "$TMP/bin/lake-restore-test.sh" <<'SH'
#!/bin/sh
echo "lake-restore-test.sh $*" >> "$FAKE_LOG"
[ "$FAKE_SCENARIO" = "restore-test-fails" ] && exit 1
exit 0
SH

cat > "$TMP/bin/nc" <<'SH'
#!/bin/sh
exit 0
SH
cat > "$TMP/bin/seq" <<'SH'
#!/bin/sh
# Real sequence but capped at 50 iterations: retry loops need several attempts (background fakes need
# wall-clock time to start), but 90-120 iterations would make the suite slow.
last="${2:-${1:-1}}"
[ "$last" -gt 50 ] 2>/dev/null && last=50
i=1
while [ "$i" -le "$last" ]; do echo "$i"; i=$((i+1)); done
SH
cat > "$TMP/bin/sleep" <<'SH'
#!/bin/sh
# Real but capped at 0.05s: retry loops need wall-clock time for background fakes (port-forward
# listeners) to start, but a requested `sleep 10` must not actually take 10 seconds in tests.
# Scenario late-reset-convergence: a sleep >= 5 that happens AFTER the Argo root reactivation
# (root_automated=true in state, i.e. resume_finalize step 3 already ran) triggers a simulated
# delayed Git reset DURING the convergence window — flips CronJobs (including field REMOVAL),
# Applications/ApplicationSets and ConfigMaps, all of which step 4/6/7 must catch.
# The pre-reactivation sleep 10 calls (Airflow/deployment waits) see root_automated=false and do NOT fire.
if [ "$FAKE_SCENARIO" = "late-reset-convergence" ] && [ "${1:-0}" -ge 5 ] 2>/dev/null; then
  root_on=$(python3 -c 'import json,os,sys
try:
    a=json.load(open(os.path.join(sys.argv[1],"argo")))
    print("1" if a.get("root_automated") else "0")
except Exception:
    print("0")' "$FAKE_STATE" 2>/dev/null)
  if [ "$root_on" = "1" ] && [ ! -f "$FAKE_STATE/late-reset-fired" ]; then
    python3 - "$FAKE_STATE" <<'PY'
import json, os, sys
state = sys.argv[1]
def load(n, d):
    try:
        return json.load(open(os.path.join(state, n)))
    except (OSError, ValueError):
        return d
def save(n, v):
    json.dump(v, open(os.path.join(state, n), "w"))
# Flip a MAIN cronjob to suspend=false
cj = load("cronjobs", {})
for ref in ("ingest/spool-retention", "data/lakefs-gc"):
    if ref in cj and cj[ref].get("present"):
        cj[ref]["suspend"] = False
# Remove the suspend FIELD from a cronjob (Argo reset that deletes the field)
for ref in ("backup/pg-backup", "ops/lake-restore-drill"):
    if ref in cj and cj[ref].get("present"):
        cj[ref]["suspend"] = None
save("cronjobs", cj)
# Reactivate an Application and an ApplicationSet that the baseline had OFF
argo = load("argo", {})
if "applications" in argo:
    for k in list(argo["applications"].keys()):
        argo["applications"][k] = True
if "appsets" in argo:
    for k in list(argo["appsets"].keys()):
        argo["appsets"][k] = True
save("argo", argo)
# Marker: the delayed reset fired; consumer ConfigMaps now read "old" (caught at step 7)
with open(os.path.join(state, "late-reset-fired"), "w") as f:
    f.write("1")
PY
  fi
fi
/usr/bin/sleep 0.05 2>/dev/null || /bin/sleep 0.05 2>/dev/null || true
SH
# L10: shasum fake removed — the script now uses Python hashlib (portable); the real python3 is used
chmod +x "$TMP/bin/kubectl" "$TMP/bin/curl" "$TMP/bin/uv" "$TMP/bin/nc" "$TMP/bin/seq" "$TMP/bin/sleep" "$TMP/bin/lakefs-repo.sh" "$TMP/bin/lake-restore-test.sh"

# ---------------------------------------------------------------- fake git (M3: sync_lake_config_narrow)
# Controlled `git show HEAD:<path>` / `rev-parse` output via $FAKE_GIT_HEAD_CONTENT / $FAKE_GIT_HEAD_SHA /
# $FAKE_GIT_PROMOTE_SHA. $FAKE_GIT_FAIL=1 makes every command fail.
cat > "$TMP/bin/git" <<'SH'
#!/bin/sh
[ "$FAKE_GIT_FAIL" = "1" ] && exit 1
# git -C <dir> show HEAD:<path>
case " $* " in
  *" show HEAD:"*)
    [ -n "$FAKE_GIT_HEAD_CONTENT" ] && printf '%s' "$FAKE_GIT_HEAD_CONTENT" && exit 0
    exit 1 ;;
  *" rev-parse HEAD"*)
    [ -n "$FAKE_GIT_HEAD_SHA" ] && echo "$FAKE_GIT_HEAD_SHA" && exit 0
    exit 1 ;;
  *" rev-parse refs/remotes/origin/promote-oracle"*)
    [ -n "$FAKE_GIT_PROMOTE_SHA" ] && echo "$FAKE_GIT_PROMOTE_SHA" && exit 0
    exit 1 ;;
esac
exit 0
SH
chmod +x "$TMP/bin/git"

# ---------------------------------------------------------------- fake oci (item 7: oracle_copy_checks offline)
# Zero real OCI operations: every call is logged and answered from FAKE_OCI_* env knobs.
#   FAKE_OCI_NS        namespace answer (default "fakens"); FAKE_OCI_NS_FAIL=1 -> the call fails
#   FAKE_OCI_LIST      JSON array of object names (default "[]"); FAKE_OCI_LIST_RAW -> verbatim stdout
#                      (invalid JSON); FAKE_OCI_LIST_FAIL=1 -> the call fails
#   FAKE_OCI_CATALOG_GZ path of a gzip file copied to the --file target of `os object get`;
#                      FAKE_OCI_GET_FAIL=1 -> the call fails
#   FAKE_OCI_SIZE      approximateSize answer (default 5000000000); FAKE_OCI_SIZE_FAIL=1 -> the call fails
cat > "$TMP/bin/oci" <<'SH'
#!/bin/sh
echo "oci $*" >> "$FAKE_LOG"
file=""
prev=""
for a in "$@"; do
  [ "$prev" = "--file" ] && file=$a
  prev=$a
done
case " $* " in
  *" os ns get "*)
    [ "${FAKE_OCI_NS_FAIL:-}" = "1" ] && exit 1
    printf '%s\n' "${FAKE_OCI_NS:-fakens}" ;;
  *" os object list "*)
    [ "${FAKE_OCI_LIST_FAIL:-}" = "1" ] && exit 1
    if [ -n "${FAKE_OCI_LIST_RAW:-}" ]; then printf '%s\n' "$FAKE_OCI_LIST_RAW"
    else printf '%s\n' "${FAKE_OCI_LIST:-[]}"; fi ;;
  *" os object get "*)
    [ "${FAKE_OCI_GET_FAIL:-}" = "1" ] && exit 1
    [ -n "$file" ] && [ -n "${FAKE_OCI_CATALOG_GZ:-}" ] && cp "$FAKE_OCI_CATALOG_GZ" "$file" ;;
  *" os bucket get "*)
    [ "${FAKE_OCI_SIZE_FAIL:-}" = "1" ] && exit 1
    printf '%s\n' "${FAKE_OCI_SIZE:-5000000000}" ;;
esac
exit 0
SH
chmod +x "$TMP/bin/oci"

# the modbus checkout fixture (non-empty scripts now required)
mkdir -p "$TMP/modbus/ingest" "$TMP/modbus/pipelines" "$TMP/modbus/quality" "$TMP/modbus/tests/phase3"
echo "# hooks" > "$TMP/modbus/quality/install_hooks.py"
echo "print('OK reconcile new')" > "$TMP/modbus/tests/phase3/reconcile.py"

# lake.env fixture for the narrow sync (names new/new-bucket)
mkdir -p "$TMP/envs/local/lake" "$TMP/envs/oracle/lake"
printf 'LAKEFS_REPOSITORY=new\nLAKE_BUCKET=new-bucket\n' > "$TMP/envs/local/lake/lake.env"
printf 'LAKEFS_REPOSITORY=new\nLAKE_BUCKET=new-bucket\n' > "$TMP/envs/oracle/lake/lake.env"
cat > "$TMP/envs/local/lake/kustomization.yaml" <<'YAML'
configMapGenerator:
  - {name: lake-repository, namespace: ingest, envs: [lake.env]}
  - {name: lake-repository, namespace: airflow, envs: [lake.env]}
  - {name: lake-repository, namespace: data, envs: [lake.env]}
YAML
cat > "$TMP/envs/oracle/lake/kustomization.yaml" <<'YAML'
configMapGenerator:
  - {name: lake-repository, namespace: ingest, envs: [lake.env]}
  - {name: lake-repository, namespace: airflow, envs: [lake.env]}
  - {name: lake-repository, namespace: data, envs: [lake.env]}
  - {name: lake-repository, namespace: ops, envs: [lake.env]}
  - {name: lake-repository, namespace: backup, envs: [lake.env]}
YAML

# M2 fixtures: CronJob manifests declaring suspend:true (PRE CronJobs must prove this in Git before
# Argo reactivation). ROTATION_ENVS_ROOT points the verify_pre_git_suspend check at these fixtures.
mkdir -p "$TMP/envs/local/backup" "$TMP/envs/local/ops" "$TMP/envs/oracle/backup" "$TMP/envs/oracle/ops"
for env in local oracle; do
  for cj in pg-backup lake-sync; do
    cat > "$TMP/envs/$env/backup/$cj.yaml" <<YAML
apiVersion: batch/v1
kind: CronJob
metadata:
  name: $cj
  namespace: backup
spec:
  suspend: true
  schedule: "0 * * * *"
YAML
  done
  cat > "$TMP/envs/$env/ops/lake-restore-drill.yaml" <<YAML
apiVersion: batch/v1
kind: CronJob
metadata:
  name: lake-restore-drill
  namespace: ops
spec:
  suspend: true
  schedule: "0 * * * *"
YAML
done

# M2: point verify_pre_git_suspend at the fixture manifests (not the real repo envs)
export ROTATION_ENVS_ROOT="$TMP/envs"

# shellcheck disable=SC2016
sed '/^case "\$CMD" in/,$d' "$ROOT/scripts/lakefs-rotate.sh" > "$TMP/rotate-lib.sh"

PASS=0; FAIL=0
ok()   { PASS=$((PASS+1)); echo "ok - $1"; }
bad()  { FAIL=$((FAIL+1)); echo "not ok - $1"; }
note() { echo "# $*"; }

run_lib() {   # run_lib <function> <scenario> [declared-env] [fn-arg...]
  local function=$1 scenario=$2 declared=${3:-local}
  shift 3 2>/dev/null || shift 2
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"
  : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$scenario" \
    LAKEFS_ROTATE_ENV="$declared" LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" \
    bash -c 'lib="$1"; fn="$2"; shift 2; fn_args=("$@"); source "$lib"; "$fn" ${fn_args[@]+"${fn_args[@]}"}' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$function" "$@" 2>&1)
  RC=$?
  set -e
}

assert_rc() {
  if [ "$RC" -eq "$1" ]; then ok "$2 (rc=$1)"; else bad "$2 (expected rc=$1, got $RC): $OUTPUT"; fi
}
assert_output() {
  if grep -F -- "$1" <<< "$OUTPUT" >/dev/null; then ok "$2"; else bad "$2 (missing '$1' in: $OUTPUT)"; fi
}
assert_log_has() {
  if grep -F -- "$1" "$FAKE_LOG" >/dev/null; then ok "$2"; else bad "$2 (missing '$1' in log)"; fi
}
assert_log_lacks() {
  if grep -F -- "$1" "$FAKE_LOG" >/dev/null; then bad "$2 (unexpected '$1' in log)"; else ok "$2"; fi
}
assert_log_matches() {   # assert_log_matches <extended-regex> <label>
  if grep -E -- "$1" "$FAKE_LOG" >/dev/null; then ok "$2"; else bad "$2 (missing /$1/ in log)"; fi
}
assert_output_lacks() {
  if grep -F -- "$1" <<< "$OUTPUT" >/dev/null; then bad "$2 (unexpected '$1' in output)"; else ok "$2"; fi
}

# ================================================================ verify_env
run_lib verify_env safe local
assert_rc 0 "verify_env local passes"
run_lib verify_env oracle oracle
assert_rc 0 "verify_env oracle passes"
assert_output "environment: oracle" "verify_env prints the declared env"
run_lib verify_env env-error local
assert_rc 1 "verify_env refuses on API error"
run_lib verify_env oracle-incomplete oracle
assert_rc 1 "verify_env refuses oracle with missing markers"

# ================================================================ capture_baseline
run_lib capture_baseline safe local old new
assert_rc 0 "capture_baseline persists a baseline"
assert_output "baseline persisted" "baseline persistence is reported"
BASELINE_FILE=$(find "$FAKE_STATE/baselines" -name '*.json' | head -1)
[ -n "$BASELINE_FILE" ] && ok "baseline file exists" || bad "baseline file missing"
python3 - "$BASELINE_FILE" <<'PY' && ok "baseline classifies MAIN/PRE/ABSENT" || bad "baseline classification wrong"
import json, sys
doc = json.load(open(sys.argv[1]))
assert doc["version"] == 2
assert doc["rotation"] == "old->new"
# local cluster: backup/* and ops/* CronJobs are ABSENT (no backup/ops namespaces on local)
assert set(doc["cronjobs"]["main"]) == {"ingest/spool-retention", "data/lakefs-gc"}, doc["cronjobs"]
assert set(doc["cronjobs"]["absent"]) == {"backup/pg-backup", "backup/lake-sync", "ops/lake-restore-drill"}, doc["cronjobs"]
assert doc["cronjobs"]["pre"] == []
assert doc["deployments"]["ingest/writer"] == 1
# H2: root_automated is the FULL automated object (dict), not a bool
assert isinstance(doc["argo"]["root_automated"], dict), doc["argo"]
PY

run_lib capture_baseline mixed-baseline local old new
assert_rc 0 "capture_baseline with mixed state"
BASELINE_FILE=$(find "$FAKE_STATE/baselines" -name '*.json' | head -1)
python3 - "$BASELINE_FILE" <<'PY' && ok "mixed baseline: PRE and ABSENT classified" || bad "mixed baseline wrong"
import json, sys
doc = json.load(open(sys.argv[1]))
assert doc["cronjobs"]["pre"] == ["backup/pg-backup"], doc["cronjobs"]
assert "ops/lake-restore-drill" in doc["cronjobs"]["absent"], doc["cronjobs"]
assert "backup/pg-backup" not in doc["cronjobs"]["main"]
assert "ops/lake-restore-drill" not in doc["cronjobs"]["main"]
assert set(doc["cronjobs"]["main"]) == {"ingest/spool-retention", "data/lakefs-gc"}, doc["cronjobs"]
PY

# retry: the baseline already exists and the world changed -> the baseline is REUSED, not reclassified
run_lib capture_baseline safe local old new
BASELINE_FILE=$(find "$FAKE_STATE/baselines" -name '*.json' | head -1)
python3 - "$BASELINE_FILE" <<'PY'
import json, sys
p = sys.argv[1]
doc = json.load(open(p))
doc["cronjobs"]["main"] = ["ingest/spool-retention"]     # hand-crafted: only one MAIN
doc["cronjobs"]["pre"] = ["data/lakefs-gc"]
json.dump(doc, open(p, "w"))
PY
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; capture_baseline old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "capture_baseline retry reuses the existing baseline"
assert_output "retries never reclassify" "retry does not reclassify"
python3 - "$BASELINE_FILE" <<'PY' && ok "retry preserved the original classification" || bad "retry reclassified"
import json, sys
doc = json.load(open(sys.argv[1]))
assert doc["cronjobs"]["main"] == ["ingest/spool-retention"], doc["cronjobs"]
assert doc["cronjobs"]["pre"] == ["data/lakefs-gc"], doc["cronjobs"]
PY

# malformed baseline refuses
echo "not json {" > "$BASELINE_FILE"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; capture_baseline old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "malformed baseline refuses"
assert_output "REFUSED" "malformed baseline refusal is clear"

# ================================================================ pause_apply
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
# pause_apply needs a baseline first: capture inside the same state dir
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  MODBUS_DIR="$TMP/modbus" \
  bash -c 'source "$1"; capture_baseline old new && pause_apply old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "pause_apply suspends everything"
assert_log_has '"suspend":true' "pause_apply suspends CronJobs"
assert_log_has '"automated":null' "pause_apply pauses Argo"
assert_log_has "scale deployment writer --replicas=0" "pause_apply scales writer to 0"
assert_log_has "scale deployment airflow-scheduler --replicas=0" "pause_apply scales scheduler to 0"
assert_log_has "scale deployment airflow-api-server --replicas=0" "pause_apply scales api-server to 0 (all trigger paths)"

# pause_apply WITHOUT a baseline refuses (fail-closed)
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; pause_apply old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "pause_apply without baseline refuses"
assert_output "no pause baseline" "missing baseline refusal is clear"
assert_log_lacks '"suspend":true' "no mutation happened without a baseline"

# pause_apply refuses when Airflow task pods never quiesce (scenario pending: a task stays Pending).
# The pause itself stands (fail-safe direction); the refusal stops the rotation before any lake write.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=pending \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  MODBUS_DIR="$TMP/modbus" \
  bash -c 'source "$1"; capture_baseline old new && pause_apply old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "pause_apply refuses when Airflow tasks stay Pending"
assert_output "Airflow tasks still active after 15 min" "pending refusal is clear"
assert_log_lacks "get jobs" "pending: assert_no_active_jobs never reached"

# pause_apply refuses when a deployment never reaches zero pods (scenario writer-running: status stuck 0/1)
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=writer-running \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  MODBUS_DIR="$TMP/modbus" \
  bash -c 'source "$1"; capture_baseline old new && pause_apply old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "pause_apply refuses when the writer deployment never reaches zero pods"
assert_output "did not reach zero pods" "writer-running refusal is clear"

# ================================================================ verify_pause_intact
# clean pause -> intact
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; capture_baseline old new && pause_apply old new >/dev/null 2>&1 && verify_pause_intact old new' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "verify_pause_intact passes on a clean pause"
assert_output "pause intact" "intact pause is reported"

# late Argo reset: root automated back on + a cronjob un-suspended -> drift detected, re-suspended, REFUSED
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# simulate the late reset: Argo root automated back on, one cronjob un-suspended
python3 - "$FAKE_STATE" <<"PY"
import json, sys, os
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
argo["root_automated"] = True
json.dump(argo, open(os.path.join(state, "argo"), "w"))
cj = json.load(open(os.path.join(state, "cronjobs")))
cj["data/lakefs-gc"]["suspend"] = False
json.dump(cj, open(os.path.join(state, "cronjobs"), "w"))
PY
verify_pause_intact old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "late Argo/cronjob reset is detected and refused"
assert_output "pause was broken" "drift refusal is clear"
assert_output "re-suspended" "drift re-suspends everything"
# the re-suspension actually happened in the state
python3 - "$FAKE_STATE" <<'PY' && ok "drift re-suspension persisted" || bad "drift re-suspension missing"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is False, argo
cj = json.load(open(os.path.join(state, "cronjobs")))
assert cj["data/lakefs-gc"]["suspend"] is True, cj
PY

# ================================================================ resume_finalize
# happy path: MAIN restored, PRE never, Argo reactivated per baseline
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; capture_baseline old new && pause_apply old new >/dev/null 2>&1 && resume_finalize old new' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "resume_finalize happy path (mixed baseline)"
assert_output "step 2: reassert+structured read-back" "finalize reasserts and reads back"
# MAIN cronjobs got suspend=false; PRE (backup/pg-backup) NEVER got false
assert_log_has 'patch cronjob spool-retention --type merge -p {"spec":{"suspend":false}}' "MAIN cronjob restored"
if grep -F 'patch cronjob pg-backup --type merge -p {"spec":{"suspend":false}}' "$FAKE_LOG" >/dev/null; then
  bad "PRE cronjob received suspend=false"
else
  ok "PRE cronjob never received suspend=false"
fi
assert_output "stays suspend=true (PRE" "PRE staying suspended is reported"
assert_log_has '"automated":{"prune":true,"selfHeal":true}' "Argo root reactivated per baseline"

# --keep-argo-paused: Argo is NOT mutated
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; KEEP_ARGO=true; capture_baseline old new && pause_apply old new >/dev/null 2>&1 && resume_finalize old new' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "resume_finalize --keep-argo-paused"
assert_output "stays PAUSED" "keep-argo-paused is reported"
if grep -F 'patch application root --type merge -p {"spec":{"syncPolicy":{"automated":{"prune"' "$FAKE_LOG" >/dev/null; then
  bad "--keep-argo-paused mutated Argo root"
else
  ok "--keep-argo-paused did not mutate Argo root"
fi

# PRE in Git false (item 1): a PRE CronJob whose Git manifest flips to suspend:false is synced by Argo the
# moment automation resumes (step 3). The step-4 convergence read-back must detect it, re-suspend, refuse
# and roll back — with the root reactivation strictly BEFORE the re-suspension, the PRE never restored to
# false, and zero restore mutations. The fake kubectl honors the $FAKE_STATE/flip-pre-after-argo marker
# (content: the ref to flip) on the first cronjob read after root_automated becomes true, exactly once.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=pre-in-git-false \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
: > "$FAKE_LOG"
# Arm the flip: Git now declares suspend:false for the PRE CronJob backup/pg-backup.
echo "backup/pg-backup" > "$FAKE_STATE/flip-pre-after-argo"
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "item 1: PRE flipped to false after Argo reactivation refuses"
assert_output "delayed Git reset flipped" "item 1: refusal names the delayed reset"
assert_output "backup/pg-backup(suspend=false)" "item 1: refusal names the flipped PRE CronJob"
[ -f "$FAKE_STATE/flip-pre-fired" ] && ok "item 1: the flip hook actually fired (non-vacuous)" \
  || bad "item 1: the flip hook never fired — test is vacuous"
# Order: the root reactivation patch (step 3) MUST come before the PRE re-suspension patch (step 4).
root_line=$(grep -n 'patch application root' "$FAKE_LOG" | head -1 | cut -d: -f1)
resuspend_line=$(grep -n 'patch cronjob pg-backup --type merge -p {"spec":{"suspend":true}}' "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$root_line" ] && [ -n "$resuspend_line" ] && [ "$root_line" -lt "$resuspend_line" ]; then
  ok "item 1: order — root reactivated (line $root_line) BEFORE the PRE re-suspension (line $resuspend_line)"
else
  bad "item 1: order wrong (root=$root_line resuspend=$resuspend_line)"
fi
# Zero restore mutations: the PRE never received suspend=false and no deployment was scaled back up.
assert_log_lacks 'patch cronjob pg-backup --type merge -p {"spec":{"suspend":false}}' "item 1: PRE never restored to false"
assert_log_lacks "--replicas=1" "item 1: no deployment scaled back up (step 5 never reached)"
assert_log_lacks "apply -f -" "item 1: no ConfigMap apply happened"
# Rollback final state: Argo OFF, deployments at 0, every present CronJob suspend=true; baseline retained.
python3 - "$FAKE_STATE" <<'PY' && ok "item 1: rollback state — Argo OFF, deployments 0, CronJobs suspended" || bad "item 1: rollback state wrong"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is False, argo
deps = json.load(open(os.path.join(state, "deployments")))
for ref, r in deps.items():
    assert r == 0, f"{ref} not at 0: {deps}"
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref, entry in cj.items():
    if entry.get("present"):
        assert entry.get("suspend") is True, f"{ref} not suspended: {entry}"
PY
baseline_file=$(find "$FAKE_STATE/baselines" -name '*.json' 2>/dev/null | head -1)
[ -n "$baseline_file" ] && ok "item 1: baseline retained for retry" || bad "item 1: baseline LOST"

# resume_finalize without baseline refuses
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "resume_finalize without baseline refuses"
assert_log_lacks '"suspend":false' "no cronjob restored without a baseline"

# ================================================================ assert_no_active_jobs (ownerReferences)
run_jobs_pods() {   # run_jobs_pods <jobs-json> <pods-json> [scenario]
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  printf '%s' "$1" > "$FAKE_STATE/jobs"
  printf '%s' "$2" > "$FAKE_STATE/pods"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="${3:-safe}" \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'source "$1"; assert_no_active_jobs' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}

JOB_COMPLETE='[{"metadata":{"namespace":"backup","name":"pg-backup"},"status":{"conditions":[{"type":"Complete","status":"True"}]},"spec":{}}]'
run_jobs_pods "$JOB_COMPLETE" '[]'
assert_rc 0 "assert_no_active_jobs: complete Job passes"

JOB_ACTIVE='[{"metadata":{"namespace":"backup","name":"pg-backup"},"status":{"active":1},"spec":{}}]'
run_jobs_pods "$JOB_ACTIVE" '[]'
assert_rc 1 "assert_no_active_jobs: active Job refuses"
assert_output "Jobs still active" "active Job refusal is clear"

# pod with job-name label but NO ownerReference: ownership unknown -> refuses
run_jobs_pods '[]' '[{"metadata":{"namespace":"backup","name":"p1","labels":{"job-name":"ghost"}},"status":{"phase":"Running"}}]'
assert_rc 1 "pod with job-name label but no ownerReference refuses"
assert_output "ownership unknown" "unknown ownership refusal is clear"

# pod with Job ownerReference, Running: refuses
run_jobs_pods '[]' '[{"metadata":{"namespace":"backup","name":"p1","ownerReferences":[{"kind":"Job","name":"ghost"}]},"status":{"phase":"Running"}}]'
assert_rc 1 "nonterminal pod with Job ownerReference refuses"
assert_output "not in the Jobs listing" "orphan pod refusal is clear"

# pod with Job ownerReference, Succeeded, Job complete: passes
run_jobs_pods "$JOB_COMPLETE" '[{"metadata":{"namespace":"backup","name":"p1","ownerReferences":[{"kind":"Job","name":"pg-backup"}]},"status":{"phase":"Succeeded"}}]'
assert_rc 0 "terminal pod with ownerReference passes"

# malformed labels (non-string value) refuse, never become {}
run_jobs_pods '[]' '[{"metadata":{"namespace":"backup","name":"p1","labels":{"job-name":123}},"status":{"phase":"Running"}}]'
assert_rc 1 "malformed labels refuse (not silently {})"
assert_output "malformed label" "malformed labels refusal is clear"

# malformed metadata (non-dict) refuses
run_jobs_pods '[]' '[{"metadata":"not-a-dict","status":{"phase":"Running"}}]'
assert_rc 1 "malformed pod metadata refuses"

# conflicting ownership (ownerRef Job A vs label job-name B) refuses
run_jobs_pods '[]' '[{"metadata":{"namespace":"backup","name":"p1","labels":{"job-name":"B"},"ownerReferences":[{"kind":"Job","name":"A"}]},"status":{"phase":"Running"}}]'
assert_rc 1 "conflicting ownership refuses"
assert_output "conflicting ownership" "conflicting ownership refusal is clear"

# API listing failures refuse fail-closed (an unreadable listing is never treated as "no active jobs")
run_jobs_pods '[]' '[]' pods-list-error
assert_rc 1 "assert_no_active_jobs refuses when the Pods listing fails"
assert_output "cannot read Pods" "pods-list-error refusal is clear"

run_jobs_pods '[]' '[]' jobs-list-error
assert_rc 1 "assert_no_active_jobs refuses when the Jobs listing fails"
assert_output "cannot read Jobs" "jobs-list-error refusal is clear"

# ================================================================ secret_to_file / load_secret
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
secret_to_file data lakefs-auth ADMIN_ACCESS_KEY_ID "$TMP/sec1" && \
load_secret "$TMP/sec1" MY_VAR && \
printf "mode=%s value=%s\n" "$(stat -f "%Lp" "$TMP/sec1" 2>/dev/null || stat -c "%a" "$TMP/sec1")" "$MY_VAR"' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "secret_to_file + load_secret round-trip"
assert_output "mode=600" "secret file is 0600"
assert_output "value=SENTINEL-ADMIN_ACCESS_KEY_ID" "secret value loaded via read builtin"

# empty secret refuses
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=secret-empty \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; secret_to_file data lakefs-auth ADMIN_SECRET_ACCESS_KEY "$TMP/sec2"' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "empty secret refuses"
assert_output "absent or empty" "empty secret refusal is clear"

# ================================================================ connect: dead port-forward child refuses
# The endpoint identity must be proven BEFORE any credential is read; a port-forward child that dies
# immediately (or is a zombie) refuses the connection.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=forward-dead-child \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; connect' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "connect refuses when the port-forward child dies"
assert_output "died (or is a zombie)" "forward-dead-child refusal is clear"
assert_log_lacks "get secret" "forward-dead-child: NO credentials read before the identity is proven"

# ================================================================ preflight_modbus (non-empty files)
run_preflight() {
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" MODBUS_DIR="$1" \
    bash -c 'source "$1"; preflight_modbus' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
run_preflight "$TMP/modbus"
assert_rc 0 "preflight passes with non-empty scripts"
: > "$TMP/modbus/quality/install_hooks.py"               # empty now
run_preflight "$TMP/modbus"
assert_rc 1 "preflight refuses an EMPTY install_hooks.py"
assert_output "install_hooks.py" "empty hooks refusal names the file"
echo "# hooks" > "$TMP/modbus/quality/install_hooks.py"
: > "$TMP/modbus/tests/phase3/reconcile.py"              # empty now
run_preflight "$TMP/modbus"
assert_rc 1 "preflight refuses an EMPTY reconcile.py"
echo "print('OK reconcile new')" > "$TMP/modbus/tests/phase3/reconcile.py"
run_preflight "$TMP/missing"
assert_rc 1 "preflight refuses a missing checkout"

# ================================================================ repo_get_field (status+schema)
run_repo_get() {
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$1" \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" LAKEFS_ENDPOINT="http://127.0.0.1:1" \
    CURL_CONFIG="$TMP/curl.cfg" \
    bash -c 'field="$2"; source "$1"; printf "user = \"x:y\"\n" > "$CURL_CONFIG"; repo_get_field old "$field"' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$2" 2>&1)
  RC=$?
  set -e
}
run_repo_get safe storage_namespace
assert_rc 0 "repo_get_field happy path"
assert_output "s3://old-bucket" "repo_get_field returns the field"
run_repo_get get-500 storage_namespace
assert_rc 2 "repo_get_field refuses HTTP 500"
assert_output "HTTP 500" "500 refusal is clear"
run_repo_get get-403 storage_namespace
assert_rc 2 "repo_get_field refuses HTTP 403"
run_repo_get get-malformed storage_namespace
assert_rc 1 "repo_get_field refuses malformed JSON"
assert_output "malformed JSON" "malformed refusal is clear"
run_repo_get safe default_branch
assert_rc 0 "repo_get_field default_branch=main passes"

# ================================================================ L3: bronze poll HTTP+schema and bounded retry
run_bronze() {   # run_bronze <scenario> <attempts>
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$1" \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" CURL_CONFIG="$TMP/curl.cfg" \
    ROTATION_BRONZE_ATTEMPTS="$2" ROTATION_BRONZE_SLEEP=0 \
    bash -c 'source "$1"; printf "user = \"x:y\"\n" > "$CURL_CONFIG"; bronze_commit_poll new 1' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
assert_bronze_calls() {
  local actual
  actual=$(cat "$FAKE_STATE/bronze-polls" 2>/dev/null || echo 0)
  if [ "$actual" = "$1" ]; then ok "bronze poll made exactly $1 call(s)"; else bad "bronze poll expected $1 calls, got $actual"; fi
}
run_bronze safe 2
assert_rc 0 "bronze poll happy path"
assert_output "bronze dt=2026-01-01" "bronze poll returns the validated commit"
assert_bronze_calls 1
run_bronze bronze-500-then-ok 2
assert_rc 0 "bronze poll retries HTTP 500 then succeeds"
assert_output "HTTP 500" "bronze poll reports the transient HTTP status"
assert_bronze_calls 2
run_bronze bronze-network-then-ok 2
assert_rc 0 "bronze poll retries a network failure then succeeds"
assert_output "retrying" "bronze poll reports the transient network retry"
assert_bronze_calls 2
run_bronze bronze-401 3
assert_rc 1 "bronze poll refuses HTTP 401 immediately"
assert_output "HTTP 401" "bronze poll 401 refusal is clear"
assert_bronze_calls 1
run_bronze bronze-malformed 3
assert_rc 1 "bronze poll refuses malformed JSON without a traceback"
assert_output "not valid JSON" "bronze poll JSON refusal is clear"
assert_output_lacks "Traceback" "bronze poll malformed JSON has no Python traceback"
assert_bronze_calls 1
run_bronze bronze-schema 3
assert_rc 1 "bronze poll refuses a malformed commit schema without a traceback"
assert_output "malformed commit" "bronze poll schema refusal is clear"
assert_output_lacks "Traceback" "bronze poll malformed schema has no Python traceback"
assert_bronze_calls 1
run_bronze bronze-empty 2
assert_rc 1 "bronze poll times out after the configured attempts"
assert_output "after 2 attempts" "bronze poll timeout names the attempt bound"
assert_bronze_calls 2
run_bronze bronze-500 2
assert_rc 1 "bronze poll persistent HTTP 500 stops at the attempt bound"
assert_output "after 2 attempts" "bronze poll persistent-500 timeout is clear"
assert_bronze_calls 2
run_bronze safe 0
assert_rc 1 "bronze poll refuses an invalid attempt bound before any request"
assert_bronze_calls 0

# ================================================================ verify_writer_env (every pod, printenv-checked)
run_lib verify_writer_env safe local new
assert_rc 0 "verify_writer_env happy path (all writer pods name NEW)"
assert_output "writer pod writer-abc123: LAKEFS_REPOSITORY=new (verified)" "verify_writer_env: per-pod proof printed"
assert_output "writer pod writer-def456: LAKEFS_REPOSITORY=new (verified)" "verify_writer_env: EVERY pod checked, not just one"

run_lib verify_writer_env writer-wrong-env local new
assert_rc 1 "verify_writer_env refuses when a writer pod names the OLD repository"
assert_output "has LAKEFS_REPOSITORY=old, expected new" "verify_writer_env: wrong-env refusal names the pod value"

run_lib verify_writer_env pod-error local new
assert_rc 1 "verify_writer_env refuses when the pod listing fails"
assert_output "cannot list the writer pods" "verify_writer_env: pod-list refusal is clear"

# ================================================================ delete-old revalidation (mutable fakes)
# The full delete-old flow with the fake uv/curl/kubectl. Each scenario mutates the world between the early
# check and the pre-DELETE revalidation; NO destructive call may happen when the revalidation fails.
run_delete_old() {   # run_delete_old <scenario> [args...]
  local scenario=$1; shift
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"; rm -f "$FAKE_LOG.bucket-deleted"
  set +e
  OUTPUT=$(printf 'old\n' | PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" \
    FAKE_SCENARIO="$scenario" LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" \
    KUBECONFIG="$TMP/config" MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" \
    CURL_CONFIG="$TMP/curl.cfg" FAKE_CONSUMER_REPO=new \
    bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
    "$ROOT/scripts/lakefs-rotate.sh" delete-old "$@" --env local --apply 2>&1)
  RC=$?
  set -e
}

# happy path: normal delete-old --apply with the bucket PRESENT (FAKE_BUCKET_EXISTS=auto: exists until the
# weed-shell delete drops the marker). The full destructive sequence must run: repository DELETE exactly
# once, then the weed shell bucket delete EXACTLY once and AFTER it, then the absence verification.
export FAKE_BUCKET_EXISTS=auto
run_delete_old safe old
unset FAKE_BUCKET_EXISTS
assert_rc 0 "delete-old --apply happy path (bucket present) rc=0"
assert_log_has "-X DELETE" "repository DELETE happened"
assert_output "lakeFS repository old deleted" "repository delete is reported"
assert_output "deletion verified absent" "bucket deletion verified absent afterwards"
DEL_REPO_DELETE_CALLS=$(grep -c -- '-X DELETE' "$FAKE_LOG" || true)
DEL_WEED_CALLS=$(grep -c 'weed shell' "$FAKE_LOG" || true)
DEL_BUCKET_EXISTS_CALLS=$(grep -c 'bucket-exists' "$FAKE_LOG" || true)
[ "$DEL_REPO_DELETE_CALLS" -eq 1 ] && ok "delete-old happy: repository DELETE happened EXACTLY once (count=$DEL_REPO_DELETE_CALLS)" \
  || bad "delete-old happy: repository DELETE count=$DEL_REPO_DELETE_CALLS, expected 1"
[ "$DEL_WEED_CALLS" -eq 1 ] && ok "delete-old happy: weed shell bucket delete happened EXACTLY once (count=$DEL_WEED_CALLS)" \
  || bad "delete-old happy: weed shell count=$DEL_WEED_CALLS, expected 1"
[ "$DEL_BUCKET_EXISTS_CALLS" -eq 2 ] && ok "delete-old happy: bucket existence checked twice (before+after the weed delete, count=$DEL_BUCKET_EXISTS_CALLS)" \
  || bad "delete-old happy: bucket-exists count=$DEL_BUCKET_EXISTS_CALLS, expected 2"
# Order: the repository DELETE must come BEFORE the weed shell bucket delete.
delete_line=$(grep -n -- '-X DELETE' "$FAKE_LOG" | head -1 | cut -d: -f1)
weed_line=$(grep -n 'weed shell' "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$delete_line" ] && [ -n "$weed_line" ] && [ "$delete_line" -lt "$weed_line" ]; then
  ok "delete-old happy: order — repository DELETE (line $delete_line) BEFORE weed shell (line $weed_line)"
else
  bad "delete-old happy: order wrong (delete=$delete_line weed=$weed_line)"
fi

# happy path variant: the bucket is ALREADY ABSENT (idempotent re-run) — no weed shell may fire, and the
# branch must be pinned explicitly so it cannot silently degrade into a vacuous pass.
run_delete_old safe old
assert_rc 0 "delete-old --apply with the bucket already absent rc=0"
assert_output "already absent; nothing to delete" "delete-old already-absent: branch message pinned"
assert_log_has "-X DELETE" "delete-old already-absent: repository DELETE still happened"
assert_log_lacks "weed shell" "delete-old already-absent: NO weed shell call when the bucket is absent"

# consumers flip back to old between the early check and the pre-DELETE revalidation
run_delete_old consumers-flip-delete old
assert_rc 1 "delete-old refuses when a consumer flips back"
assert_log_lacks "-X DELETE" "NO repository DELETE when consumers flipped"
assert_log_lacks "s3.bucket.delete" "NO bucket delete when consumers flipped"

# retention proof fails at the revalidation
run_delete_old retention-fails old
assert_rc 1 "delete-old refuses when the retention proof fails"
assert_log_lacks "-X DELETE" "NO repository DELETE when retention fails"

# source head advanced
run_delete_old source-advanced old
assert_rc 1 "delete-old refuses when the source advanced"
assert_log_lacks "-X DELETE" "NO repository DELETE when the source advanced"

# the mandatory spool <-> bronze reconciliation fails -> refuse BEFORE any DELETE
run_delete_old reconcile-fails old
assert_rc 1 "delete-old refuses when the reconciliation fails"
assert_output "reconciliation of new failed" "reconcile-fails refusal is clear"
assert_log_lacks "-X DELETE" "reconcile-fails: NO repository DELETE"
assert_log_lacks "weed shell" "reconcile-fails: NO bucket delete"

# the repository DELETE itself fails (HTTP 500) -> refuse; NO bucket delete may follow, and the
# repository must still be present in the inventory (no partial delete)
run_delete_old delete-fails old
assert_rc 1 "delete-old refuses when the repository DELETE returns HTTP 500"
assert_output "DELETE old returned HTTP 500" "delete-fails refusal is clear"
assert_log_lacks "weed shell" "delete-fails: NO weed shell after a failed repository DELETE"
python3 - "$FAKE_STATE" <<'PY' && ok "delete-fails: the repository was NOT removed from the inventory" || bad "delete-fails: repository removed despite the 500"
import json, os, sys
p = os.path.join(sys.argv[1], "repos")
repos = json.load(open(p)) if os.path.exists(p) else {"old": {}, "new": {}}
assert "old" in repos, repos
PY

# a sharing repository appears late (call-counted bucket-others)
run_delete_old sharing-late old
assert_rc 1 "delete-old refuses when a sharing repository appears late"
assert_log_lacks "s3.bucket.delete" "NO bucket delete when sharing appears late"

# resume-check fails at the revalidation
run_delete_old resume-check-error old
assert_rc 1 "delete-old refuses when resume-check fails at revalidation"
assert_log_lacks "-X DELETE" "NO repository DELETE when resume-check fails"

# OLD==NEW refuses (--bucket-only checks it early, before any API call)
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" MODBUS_DIR="$TMP/modbus" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old same same bucket --bucket-only --env local 2>&1)
RC=$?
set -e
assert_rc 1 "delete-old refuses OLD==NEW"
assert_output "same repository" "OLD==NEW refusal is clear"
assert_log_lacks "port-forward" "no connection attempted before the OLD==NEW refusal"

# --bucket-only: OLD must be absent; retention from NEW proof
run_delete_old bucket-only-ready old new old-bucket --bucket-only
assert_rc 0 "delete-old --bucket-only happy path"
assert_log_lacks "-X DELETE" "--bucket-only never DELETEs a repository"
assert_log_has "s3.bucket.delete" "--bucket-only deletes the bucket"

# --bucket-only with OLD present refuses
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" \
  CURL_CONFIG="$TMP/curl.cfg" \
  bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"
# OLD exists in the fake repos
python3 - "$FAKE_STATE" <<"PY"
import json, os, sys
json.dump({"old": {"storage_namespace": "s3://old-bucket", "default_branch": "main"},
           "new": {"storage_namespace": "s3://new-bucket", "default_branch": "main"}},
          open(os.path.join(sys.argv[1], "repos"), "w"))
PY
exec "$0" delete-old old new old-bucket --bucket-only --env local' \
  "$ROOT/scripts/lakefs-rotate.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "--bucket-only refuses when OLD exists"
assert_output "absent" "--bucket-only OLD-present refusal is clear"
assert_log_lacks "s3.bucket.delete" "NO bucket delete when OLD exists"

# ================================================================ item 4: mutable bucket-delete boundary (item 12)
# Consumers/proof/OLD change BETWEEN the repository DELETE and the bucket DELETE.
# The item-12 final revalidation must prevent the bucket DELETE in every case.

# --- Normal path: consumer flips to OLD at the item-12 boundary (after the repo DELETE) ---
run_delete_old bucket-boundary-consumer-flip old
assert_rc 1 "item 4 normal: consumer flip at bucket boundary refuses"
assert_log_has "-X DELETE" "item 4 normal: repository DELETE happened (before the boundary)"
assert_log_lacks "s3.bucket.delete" "item 4 normal: NO bucket delete when consumer flips at boundary"

# --- Normal path: retention proof fails at the item-12 boundary ---
run_delete_old bucket-boundary-proof-flip old
assert_rc 1 "item 4 normal: proof flip at bucket boundary refuses"
assert_log_has "-X DELETE" "item 4 normal: repository DELETE happened (before the boundary)"
assert_log_lacks "s3.bucket.delete" "item 4 normal: NO bucket delete when proof fails at boundary"

# --- Normal path: OLD is recreated (404->200) at the item-12 boundary ---
run_delete_old bucket-boundary-old-recreated old
assert_rc 1 "item 4 normal: OLD recreated at bucket boundary refuses"
assert_log_has "-X DELETE" "item 4 normal: repository DELETE happened (before the boundary)"
assert_log_lacks "s3.bucket.delete" "item 4 normal: NO bucket delete when OLD is recreated at boundary"

# --- --bucket-only: consumer flips to OLD at the item-12 boundary ---
run_delete_old bucket-only-boundary-consumer-flip old new old-bucket --bucket-only
assert_rc 1 "item 4 bucket-only: consumer flip at bucket boundary refuses"
assert_log_lacks "-X DELETE" "item 4 bucket-only: no repository DELETE (--bucket-only)"
assert_log_lacks "s3.bucket.delete" "item 4 bucket-only: NO bucket delete when consumer flips at boundary"

# --- --bucket-only: retention proof fails at the item-12 boundary ---
run_delete_old bucket-only-boundary-proof-flip old new old-bucket --bucket-only
assert_rc 1 "item 4 bucket-only: proof flip at bucket boundary refuses"
assert_log_lacks "s3.bucket.delete" "item 4 bucket-only: NO bucket delete when proof fails at boundary"

# --- --bucket-only: OLD appears (absent->present) at the item-12 boundary ---
run_delete_old bucket-only-boundary-old-appears old new old-bucket --bucket-only
assert_rc 1 "item 4 bucket-only: OLD appears at bucket boundary refuses"
assert_log_lacks "s3.bucket.delete" "item 4 bucket-only: NO bucket delete when OLD appears at boundary"

# ================================================================ undo-read-only flow (race guard)
run_undo() {   # run_undo <scenario> <consumer-repo>
  local scenario=$1 consumer_repo=$2
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$scenario" \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" CURL_CONFIG="$TMP/curl.cfg" \
    FAKE_CONSUMER_REPO="$consumer_repo" \
    bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
    "$ROOT/scripts/lakefs-rotate.sh" undo-read-only old --env local --apply 2>&1)
  RC=$?
  set -e
}

# happy path: every consumer still names OLD -> the protection restore (py writable) runs exactly once
run_undo safe old
assert_rc 0 "undo-read-only happy path rc=0"
assert_output "every consumer still names old" "undo: pre-condition message"
assert_log_has "undo-check" "undo: undo-check called"
UNDO_WRITABLE_CALLS=$(grep -c 'lakefs_rotate.py writable' "$FAKE_LOG" || true)
[ "$UNDO_WRITABLE_CALLS" -eq 1 ] && ok "undo happy: py writable called EXACTLY once (count=$UNDO_WRITABLE_CALLS)" \
  || bad "undo happy: writable count=$UNDO_WRITABLE_CALLS, expected 1"

# a consumer flips to NEW between the early check and the revalidation -> refuse BEFORE writable
run_undo consumers-flip-undo old
assert_rc 1 "undo-read-only refuses when a consumer flips between the checks"
assert_output "names new, expected old" "undo flip refusal names the consumer"
assert_log_lacks "lakefs_rotate.py writable" "undo flip: writable NEVER called"

# ================================================================ check_consumers — direct fail-closed validation
# The real check_consumers (Python inside lakefs-rotate.sh) derives the expected inventory from the REAL
# envs/<env>/lake/kustomization.yaml (local: ingest, airflow, data) and validates the structured listing
# fail-closed. These file-fixture tests cover the validation shapes directly (the fake kubectl keeps only
# the mutable between-reads flip scenarios).
run_check_consumers() {   # run_check_consumers <expected-repo> <json-content>
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  printf '%s' "$2" > "$FAKE_STATE/consumers.json"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'lib=$1; expected=$2; source "$lib"; check_consumers local "$expected" "$FAKE_STATE/consumers.json"' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$1" 2>&1)
  RC=$?
  set -e
}

CM_VALID='{"apiVersion":"v1","kind":"List","items":[{"metadata":{"name":"lake-repository","namespace":"ingest"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"airflow"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"data"},"data":{"LAKEFS_REPOSITORY":"new"}}]}'
run_check_consumers new "$CM_VALID"
assert_rc 0 "check_consumers: valid inventory passes"
assert_output "consumers verified (local)" "check_consumers: success summary printed"

run_check_consumers new 'this is not json {'
assert_rc 1 "check_consumers: invalid JSON refuses"
assert_output "cannot read the lake-repository ConfigMaps as JSON" "check_consumers: invalid-JSON refusal is clear"

run_check_consumers new '{"foo": 1}'
assert_rc 1 "check_consumers: a non-List document refuses"
assert_output "not a Kubernetes List" "check_consumers: non-List refusal is clear"

run_check_consumers new '{"items":[{"metadata":{"name":"lake-repository","namespace":"data"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"data"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"ingest"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"airflow"},"data":{"LAKEFS_REPOSITORY":"new"}}]}'
assert_rc 1 "check_consumers: duplicate namespace refuses"
assert_output "duplicate lake-repository ConfigMap in namespace data" "check_consumers: duplicate refusal is clear"

run_check_consumers new '{"items":[{"metadata":{"name":"lake-repository","namespace":"ingest"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"airflow"},"data":{"LAKEFS_REPOSITORY":"new"}}]}'
assert_rc 1 "check_consumers: a missing expected consumer refuses"
assert_output "expected consumer data/lake-repository is absent" "check_consumers: missing refusal is clear"

run_check_consumers new '{"items":[{"metadata":{"name":"lake-repository","namespace":"ingest"},"data":{"LAKEFS_REPOSITORY":"Bad_Value!"}},{"metadata":{"name":"lake-repository","namespace":"airflow"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"data"},"data":{"LAKEFS_REPOSITORY":"new"}}]}'
assert_rc 1 "check_consumers: a malformed value refuses"
assert_output "missing or malformed LAKEFS_REPOSITORY" "check_consumers: malformed refusal is clear"

run_check_consumers new '{"items":[{"metadata":{"name":"lake-repository","namespace":"ingest"},"data":{"LAKEFS_REPOSITORY":"old"}},{"metadata":{"name":"lake-repository","namespace":"airflow"},"data":{"LAKEFS_REPOSITORY":"old"}},{"metadata":{"name":"lake-repository","namespace":"data"},"data":{"LAKEFS_REPOSITORY":"old"}}]}'
assert_rc 1 "check_consumers: consumers naming another repository refuse"
assert_output "names old, expected new" "check_consumers: wrong-repo refusal is clear"

run_check_consumers new '{"items":[42,{"metadata":{"name":"lake-repository","namespace":"ingest"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"airflow"},"data":{"LAKEFS_REPOSITORY":"new"}},{"metadata":{"name":"lake-repository","namespace":"data"},"data":{"LAKEFS_REPOSITORY":"new"}}]}'
assert_rc 1 "check_consumers: a non-object item refuses"
assert_output "non-object item" "check_consumers: non-object refusal is clear"

# ================================================================ rotate --apply phases (fakes)
run_rotate() {
  local scenario=$1; shift
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$scenario" \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" CURL_CONFIG="$TMP/curl.cfg" \
    LAKEFS_REPO_SCRIPT="$TMP/bin/lakefs-repo.sh" LAKEFS_RESTORE_TEST_SCRIPT="$TMP/bin/lake-restore-test.sh" \
    FAKE_CONSUMER_REPO=old \
    bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
    "$ROOT/scripts/lakefs-rotate.sh" rotate "$@" --env local --apply 2>&1)
  RC=$?
  set -e
}

# rotate refuses OLD==NEW before anything
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" MODBUS_DIR="$TMP/modbus" \
  "$ROOT/scripts/lakefs-rotate.sh" rotate same same bucket --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1 "rotate refuses OLD==NEW"
assert_log_lacks "port-forward" "no mutation before the OLD==NEW refusal"

# ================================================================ item 1: rotate --apply HAPPY PATH rc=0
# IDEMPOTENT branch: both repositories exist in the fake inventory, so NEW is found (HTTP 200) and the
# run continues as "an earlier --apply stopped". The FRESH-CREATE branch (NEW 404 + bucket absent) is
# tested separately below — the two must never be confused.
run_rotate safe old new new-bucket
assert_rc 0 "rotate --apply happy path rc=0"
assert_output "CONTINUING: new already exists" "rotate idempotent: took the CONTINUING branch (NEW present)"
assert_log_matches 'curl-status 200 GET http://127\.0\.0\.1:[0-9]+/api/v1/repositories/new$' \
  "rotate idempotent: the NEW read returned HTTP 200 (branch proof)"
# Order: baseline → pause → repo → seed → hooks → bootstrap → read-only
assert_log_has "get application root -o json" "baseline reads Argo root BEFORE mutating"
first_patch=$(grep -n "patch" "$FAKE_LOG" | head -1 | cut -d: -f1)
first_base=$(grep -n "get application root -o json" "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$first_patch" ] && [ -n "$first_base" ] && [ "$first_base" -lt "$first_patch" ]; then
  ok "baseline captured BEFORE the first mutation (ordered log)"
else
  bad "baseline was not captured before the first mutation (patch at $first_patch, baseline at $first_base)"
fi
# Phase order in the ordered log: pause patches → lakefs-repo.sh → seed → install_hooks → bootstrap → read-only
repo_line=$(grep -n "lakefs-repo.sh" "$FAKE_LOG" | head -1 | cut -d: -f1)
seed_line=$(grep -n "uv.*seed" "$FAKE_LOG" | head -1 | cut -d: -f1)
hooks_line=$(grep -n "install_hooks" "$FAKE_LOG" | head -1 | cut -d: -f1)
bootstrap_line=$(grep -n "uv.*bootstrap" "$FAKE_LOG" | head -1 | cut -d: -f1)
readonly_line=$(grep -n "uv.*read-only" "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$repo_line" ] && [ -n "$seed_line" ] && [ -n "$hooks_line" ] && [ -n "$bootstrap_line" ] && [ -n "$readonly_line" ] \
   && [ "$first_patch" -lt "$repo_line" ] && [ "$repo_line" -lt "$seed_line" ] && [ "$seed_line" -lt "$hooks_line" ] \
   && [ "$hooks_line" -lt "$bootstrap_line" ] && [ "$bootstrap_line" -lt "$readonly_line" ]; then
  ok "rotate phase order: pause→repo→seed→hooks→bootstrap→read-only (ordered log)"
else
  bad "rotate phase order wrong: patch=$first_patch repo=$repo_line seed=$seed_line hooks=$hooks_line bootstrap=$bootstrap_line readonly=$readonly_line"
fi
# Final state: Argo paused, CronJobs suspended, deployments at 0
assert_output "Argo CD auto-sync paused" "rotate: Argo paused"
python3 - "$FAKE_STATE" <<'PY' && ok "rotate final state: CronJobs suspended, deployments at 0" || bad "rotate final state wrong"
import json, os, sys
state = sys.argv[1]
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref, entry in cj.items():
    if entry.get("present"):
        assert entry.get("suspend") is True, f"{ref} not suspended: {entry}"
deps = json.load(open(os.path.join(state, "deployments")))
for ref, replicas in deps.items():
    assert replicas == 0, f"{ref} not at 0: {replicas}"
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is False, argo
PY
# Non-vacuity counts for the final coverage report (item 9).
IDEM_REPO_CALLS=$(grep -c 'lakefs-repo.sh new new-bucket' "$FAKE_LOG" || true)
IDEM_NEW200_CALLS=$(grep -cE 'curl-status 200 GET http://127\.0\.0\.1:[0-9]+/api/v1/repositories/new$' "$FAKE_LOG" || true)

# ================================================================ item 2: rotate --apply FRESH-CREATE path
# FAKE_REPOS_JSON removes NEW from the fake lakeFS inventory (proven 404) and FAKE_BUCKET_EXISTS=false
# proves the bucket absent: the run must take the fresh-create branch (NOT the idempotent CONTINUING one)
# and then execute the full creation pipeline with the calls in order.
export FAKE_REPOS_JSON='{"old": {"storage_namespace": "s3://old-bucket", "default_branch": "main"}}'
export FAKE_BUCKET_EXISTS=false
run_rotate safe old new new-bucket
unset FAKE_REPOS_JSON FAKE_BUCKET_EXISTS
assert_rc 0 "item 2: rotate --apply fresh-create rc=0 (NEW 404 + bucket absent)"
assert_output "ok: old exists, new and bucket new-bucket do not" "item 2: fresh-create branch message"
assert_output_lacks "CONTINUING" "item 2: fresh-create did NOT take the idempotent branch"
assert_log_matches 'curl-status 404 GET http://127\.0\.0\.1:[0-9]+/api/v1/repositories/new$' \
  "item 2: the NEW read returned HTTP 404 (proven absent)"
assert_log_has "bucket-exists new-bucket" "item 2: the bucket absence was proven via ListBuckets"
# Order: the NEW-404 + bucket-absent proof happens BEFORE the first pause mutation.
new404_line=$(grep -n 'curl-status 404' "$FAKE_LOG" | head -1 | cut -d: -f1)
first_patch=$(grep -n "patch" "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$new404_line" ] && [ -n "$first_patch" ] && [ "$new404_line" -lt "$first_patch" ]; then
  ok "item 2: order — NEW 404 proven (line $new404_line) BEFORE the first mutation (line $first_patch)"
else
  bad "item 2: order wrong (new404=$new404_line first_patch=$first_patch)"
fi
# The creation pipeline ran with the right arguments, in phase order.
assert_log_has "lakefs-repo.sh new new-bucket" "item 2: repo script called with NEW/NEW_BUCKET (creation)"
repo_line=$(grep -n "lakefs-repo.sh" "$FAKE_LOG" | head -1 | cut -d: -f1)
seed_line=$(grep -n "lakefs_rotate.py seed" "$FAKE_LOG" | head -1 | cut -d: -f1)
hooks_line=$(grep -n "install_hooks" "$FAKE_LOG" | head -1 | cut -d: -f1)
bootstrap_line=$(grep -n "lakefs_rotate.py bootstrap" "$FAKE_LOG" | head -1 | cut -d: -f1)
readonly_line=$(grep -n "lakefs_rotate.py read-only" "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$repo_line" ] && [ -n "$seed_line" ] && [ -n "$hooks_line" ] && [ -n "$bootstrap_line" ] && [ -n "$readonly_line" ] \
   && [ "$repo_line" -lt "$seed_line" ] && [ "$seed_line" -lt "$hooks_line" ] \
   && [ "$hooks_line" -lt "$bootstrap_line" ] && [ "$bootstrap_line" -lt "$readonly_line" ]; then
  ok "item 2: fresh-create phase order repo→seed→hooks→bootstrap→read-only (ordered log)"
else
  bad "item 2: fresh-create phase order wrong: repo=$repo_line seed=$seed_line hooks=$hooks_line bootstrap=$bootstrap_line readonly=$readonly_line"
fi
# Final state: the lake is paused (baseline captured, Argo off, CronJobs suspended, deployments 0).
python3 - "$FAKE_STATE" <<'PY' && ok "item 2: fresh-create final state — paused" || bad "item 2: fresh-create final state wrong"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is False, argo
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref, entry in cj.items():
    if entry.get("present"):
        assert entry.get("suspend") is True, f"{ref} not suspended: {entry}"
deps = json.load(open(os.path.join(state, "deployments")))
for ref, replicas in deps.items():
    assert replicas == 0, f"{ref} not at 0: {replicas}"
PY
# Non-vacuity counts for the final coverage report (item 9).
FRESH_REPO_CALLS=$(grep -c 'lakefs-repo.sh new new-bucket' "$FAKE_LOG" || true)
FRESH_SEED_CALLS=$(grep -c 'lakefs_rotate.py seed' "$FAKE_LOG" || true)
FRESH_HOOKS_CALLS=$(grep -c 'install_hooks' "$FAKE_LOG" || true)
FRESH_BOOTSTRAP_CALLS=$(grep -c 'lakefs_rotate.py bootstrap' "$FAKE_LOG" || true)
FRESH_READONLY_CALLS=$(grep -c 'lakefs_rotate.py read-only' "$FAKE_LOG" || true)
FRESH_BUCKET_PROOF_CALLS=$(grep -c 'bucket-exists new-bucket' "$FAKE_LOG" || true)

# ---- item 2: the fresh-create GUARDS — bucket present or listing error refuse BEFORE any mutation ----
export FAKE_REPOS_JSON='{"old": {"storage_namespace": "s3://old-bucket", "default_branch": "main"}}'
export FAKE_BUCKET_EXISTS=true
run_rotate safe old new new-bucket
unset FAKE_REPOS_JSON FAKE_BUCKET_EXISTS
assert_rc 1 "item 2: rotate refuses when the bucket exists but NEW does not (interrupted first run)"
assert_output "REFUSED: bucket new-bucket exists but repository new does not" "item 2: bucket-present refusal is clear"
assert_log_lacks "patch" "item 2: no pause mutation before the bucket-present refusal"
assert_log_lacks "lakefs-repo.sh" "item 2: repo script never called on bucket-present refusal"

export FAKE_REPOS_JSON='{"old": {"storage_namespace": "s3://old-bucket", "default_branch": "main"}}'
export FAKE_BUCKET_EXISTS='Error: s3.bucket.list failed'
run_rotate safe old new new-bucket
unset FAKE_REPOS_JSON FAKE_BUCKET_EXISTS
assert_rc 2 "item 2: rotate refuses when the bucket listing errors (never treated as absent)"
assert_output "unrecognized ListBuckets response" "item 2: listing-error refusal is clear"
assert_log_lacks "patch" "item 2: no pause mutation before the listing-error refusal"

# rotate refuses when the consumer inventory is mixed (not all OLD)
run_rotate rotate-mixed old new new-bucket
assert_rc 1 "rotate refuses a mixed consumer inventory"
assert_output "someone-else" "mixed inventory refusal names the wrong consumer"
assert_log_lacks "patch" "no pause mutation when the inventory is mixed"

# ---- rotate --apply phase failures: the lake stays PAUSED (fail-safe) and no later phase may run ----
run_rotate repo-script-fails old new new-bucket
assert_rc 1 "rotate aborts when the repo script fails (phase 2)"
assert_log_has "lakefs-repo.sh new new-bucket" "repo-script-fails: the repo script was attempted"
assert_log_lacks "lakefs_rotate.py seed" "repo-script-fails: seed never ran"
assert_log_lacks "install_hooks" "repo-script-fails: hooks never ran"
assert_log_lacks "lakefs_rotate.py read-only" "repo-script-fails: read-only never ran"
python3 - "$FAKE_STATE" <<'PY' && ok "repo-script-fails: the lake stays paused (Argo off, CronJobs suspended)" || bad "repo-script-fails: pause state wrong"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is False, argo
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref, entry in cj.items():
    if entry.get("present"):
        assert entry.get("suspend") is True, f"{ref} not suspended: {entry}"
PY

run_rotate py-step-fails old new new-bucket
assert_rc 1 "rotate aborts when a py step fails (phase 3 seed)"
assert_output "simulated py failure" "py-step-fails refusal surfaces"
assert_log_has "lakefs-repo.sh new new-bucket" "py-step-fails: phase 2 completed"
assert_log_lacks "lakefs_rotate.py bootstrap" "py-step-fails: bootstrap never ran"
assert_log_lacks "lakefs_rotate.py read-only" "py-step-fails: read-only never ran"

run_rotate hooks-fail old new new-bucket
assert_rc 1 "rotate aborts when the hooks install fails (phase 4)"
assert_output "simulated hooks failure" "hooks-fail refusal surfaces"
assert_log_has "lakefs_rotate.py seed" "hooks-fail: seed completed"
assert_log_lacks "lakefs_rotate.py bootstrap" "hooks-fail: bootstrap never ran"
assert_log_lacks "lakefs_rotate.py read-only" "hooks-fail: read-only never ran"

# ================================================================ resume --apply flow
run_resume() {
  local scenario=$1; shift
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  # first capture+pause so the baseline exists
  PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" \
    bash -c 'source "$1"; capture_baseline old new && pause_apply old new >/dev/null 2>&1' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" >/dev/null 2>&1 || true
  : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$scenario" \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" CURL_CONFIG="$TMP/curl.cfg" \
    LAKEFS_REPO_SCRIPT="$TMP/bin/lakefs-repo.sh" LAKEFS_RESTORE_TEST_SCRIPT="$TMP/bin/lake-restore-test.sh" \
    FAKE_CONSUMER_REPO=new \
    bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
    "$ROOT/scripts/lakefs-rotate.sh" resume "$@" --env local --apply 2>&1)
  RC=$?
  set -e
}

# resume WITHOUT a baseline refuses
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" CURL_CONFIG="$TMP/curl.cfg" \
  bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
  "$ROOT/scripts/lakefs-rotate.sh" resume old new --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1 "resume without baseline refuses"
assert_output "no pause baseline" "missing baseline refusal is clear"
assert_log_lacks "mark-resumed" "nothing mutated without a baseline"

# ================================================================ item 1: resume --apply HAPPY PATH rc=0
run_resume safe old new
assert_rc 0 "resume --apply happy path rc=0"
# Order: verify_pause_intact → mark-resumed → narrow sync/consumers → writer → bronze → reconcile → finalize
assert_output "pause intact" "resume: pause verified intact first"
assert_log_has "mark-resumed" "resume: mark-resumed called"
assert_output "step 2: reassert+structured read-back" "resume: finalize step 2 (reassert)"
assert_output "step 4: convergence read-back" "resume: finalize step 4 (convergence)"
assert_output "step 5:" "resume: finalize step 5 (selective restore)"
assert_output "step 6: final read-back" "resume: finalize step 6 (final read-back)"
assert_output "step 7: all consumers name new" "resume: finalize step 7 (consumers)"
# Final state: MAIN CronJobs restored to false, deployments back to baseline, Argo reactivated
python3 - "$FAKE_STATE" <<'PY' && ok "resume final state: MAIN=false, deployments restored, Argo on" || bad "resume final state wrong"
import json, os, sys
state = sys.argv[1]
cj = json.load(open(os.path.join(state, "cronjobs")))
# On local: ingest/spool-retention and data/lakefs-gc are MAIN (were active), backup/* and ops/* are ABSENT
assert cj["ingest/spool-retention"]["suspend"] is False, cj["ingest/spool-retention"]
assert cj["data/lakefs-gc"]["suspend"] is False, cj["data/lakefs-gc"]
deps = json.load(open(os.path.join(state, "deployments")))
assert deps["ingest/writer"] == 1, deps
assert deps["airflow/airflow-scheduler"] == 1, deps
assert deps["airflow/airflow-api-server"] == 1, deps
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is True, argo
PY

# resume --apply: failure in a check phase leaves EVERYTHING suspended (no suspend=false, no Argo reactivation)
run_resume resume-check-error old new
assert_rc 1 "resume refuses when resume-check fails"
assert_log_lacks '"suspend":false' "no CronJob resumed after a check failure"
if grep -F '"automated":{"prune":true' "$FAKE_LOG" >/dev/null; then
  bad "Argo reactivated after a check failure"
else
  ok "Argo NOT reactivated after a check failure"
fi

run_resume mark-resumed-error old new
assert_rc 1 "resume refuses when mark-resumed fails"
assert_log_lacks '"suspend":false' "no CronJob resumed after mark-resumed failure"

# resume aborts at phase 2 when the writer rollout fails: nothing may be unpaused afterwards
run_resume rollout-fails old new
assert_rc 1 "resume refuses when the writer rollout fails"
assert_log_has "scale deployment writer --replicas=1" "rollout-fails: phase 2 was reached (writer starting)"
assert_log_lacks '"suspend":false' "rollout-fails: no CronJob resumed after the rollout failure"
if grep -F '"automated":{"prune"' "$FAKE_LOG" >/dev/null; then
  bad "rollout-fails: Argo reactivated after the rollout failure"
else
  ok "rollout-fails: Argo NOT reactivated after the rollout failure"
fi

# ================================================================ item 7: suspend field REMOVED (unset) is drift
# A present CronJob whose spec.suspend field is REMOVED (Argo reset) means false in K8s — must be detected.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Simulate Argo reset that REMOVES the suspend field (not sets it false)
python3 - "$FAKE_STATE" <<"PY"
import json, os, sys
p = os.path.join(sys.argv[1], "cronjobs")
cj = json.load(open(p))
# Remove the suspend field entirely from the state representation: present but unset
cj["ingest/spool-retention"] = {"present": True, "suspend": None}
json.dump(cj, open(p, "w"))
PY
verify_pause_intact old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "item 7: suspend field REMOVED (unset) is detected as drift"
assert_output "pause was broken" "item 7: drift refusal is clear"

# ================================================================ item 14: app/appset reactivated while root stays off
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Root stays OFF but the ingest Application is reactivated
python3 - "$FAKE_STATE" <<"PY"
import json, os, sys
p = os.path.join(sys.argv[1], "argo")
argo = json.load(open(p))
argo["root_automated"] = False           # root stays off
argo["applications"]["ingest"] = True     # but ingest app is back on
json.dump(argo, open(p, "w"))
PY
verify_pause_intact old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "item 14: Application reactivated while root stays off is detected"
assert_output "application/ingest-automated-back-on" "item 14: drift names the application"

# item 14: writer scaled back up during the pause
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
python3 - "$FAKE_STATE" <<"PY"
import json, os, sys
p = os.path.join(sys.argv[1], "deployments")
deps = json.load(open(p))
deps["ingest/writer"] = 1                  # writer scaled back up
json.dump(deps, open(p, "w"))
PY
verify_pause_intact old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "item 14: writer scaled back up during pause is detected"
assert_output "ingest/writer-replicas=1" "item 14: drift names the deployment"

# ================================================================ item 18: multiple Job ownerReferences refused
run_jobs_pods '[]' '[{"metadata":{"namespace":"backup","name":"p1","ownerReferences":[{"kind":"Job","name":"A"},{"kind":"Job","name":"B"}]},"status":{"phase":"Running"}}]'
assert_rc 1 "item 18: multiple distinct Job ownerReferences refuse"
assert_output "multiple distinct Job ownerReferences" "item 18: refusal is clear"

# ================================================================ load_secret byte-exact round-trip
# Trailing newline, multiline, quotes, backslash, CR, tab — all preserved byte-exact via read -d ''.
# The expected content is written to a file with printf (same bytes), then load_secret reads it back and
# writes it to another file with printf '%s'; cmp proves byte-exactness without shell/Python quoting games.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
printf 'line1\nline2 with "quotes" and \\backslash\\ and\ttab\r\n' > "$TMP/ml-expected"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" ML_EXPECTED="$TMP/ml-expected" ML_ROUNDTRIP="$TMP/ml-roundtrip" \
  bash -c 'source "$1"
cp "$ML_EXPECTED" "$TMP/ml-secret"
chmod 600 "$TMP/ml-secret"
load_secret "$TMP/ml-secret" ML_VAR
printf "%s" "$ML_VAR" > "$ML_ROUNDTRIP"
' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "load_secret multiline round-trip runs"
if cmp -s "$TMP/ml-expected" "$TMP/ml-roundtrip"; then
  ok "load_secret preserves multiline+trailing-newline+quotes+backslash+CR+tab byte-exact (cmp)"
else
  bad "load_secret multiline round-trip differs: $(cmp "$TMP/ml-expected" "$TMP/ml-roundtrip" 2>&1)"
fi

# Trailing newline ONLY (single line + \n)
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
printf 'secret-with-trailing-newline\n' > "$TMP/tn-expected"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" TN_EXPECTED="$TMP/tn-expected" TN_ROUNDTRIP="$TMP/tn-roundtrip" \
  bash -c 'source "$1"
cp "$TN_EXPECTED" "$TMP/tn-secret"
chmod 600 "$TMP/tn-secret"
load_secret "$TMP/tn-secret" TN_VAR
printf "%s" "$TN_VAR" > "$TN_ROUNDTRIP"
' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "load_secret trailing-newline round-trip runs"
if cmp -s "$TMP/tn-expected" "$TMP/tn-roundtrip"; then
  ok "load_secret preserves a trailing newline byte-exact (cmp)"
else
  bad "load_secret trailing-newline round-trip differs"
fi

# Empty file still refuses
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
: > "$TMP/empty-secret"
chmod 600 "$TMP/empty-secret"
load_secret "$TMP/empty-secret" EMPTY_VAR' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "load_secret refuses an empty file"
assert_output "empty" "empty refusal is clear"

# ================================================================ item 18: rigid_automated — the REAL function
# rigid_automated lives inside capture_baseline's Python in lakefs-rotate.sh. These tests drive the REAL
# capture_baseline (sourced from the production script) with test-controlled Argo API payloads served by
# the fake kubectl (root-app.json / apps-list.json / sets-list.json state overrides) — no copied
# reimplementation. Malformed shapes must refuse BEFORE any baseline file is written; null/absent shapes
# pass and are recorded as null; a full custom policy dict passes and is preserved VERBATIM (H2).
run_capture_override() {   # run_capture_override <state-file> <json-content>
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  printf '%s' "$2" > "$FAKE_STATE/$1"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    bash -c 'source "$1"; capture_baseline old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}

assert_no_baseline_written() {
  if find "$FAKE_STATE/baselines" -name '*.json' 2>/dev/null | grep -q .; then
    bad "$1 (a baseline file was written despite the refusal)"
  else
    ok "$1"
  fi
}

baseline_argo_field() {   # baseline_argo_field <python-expression-on-doc["argo"]>: prints it as JSON
  python3 - "$FAKE_STATE" "$1" <<'PY'
import glob, json, os, sys
files = glob.glob(os.path.join(sys.argv[1], "baselines", "*.json"))
assert len(files) == 1, f"expected exactly one baseline file, got {files}"
doc = json.load(open(files[0]))
print(json.dumps(eval(sys.argv[2], {"doc": doc["argo"]})))
PY
}

# --- malformed root shapes refuse (real rigid_automated via the real capture_baseline) ---
run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{"syncPolicy":{"automated":"yes"}}}'
assert_rc 1 "item 18 real: root automated as STRING refuses"
assert_output "malformed syncPolicy.automated" "item 18 real: string refusal is clear"
assert_no_baseline_written "item 18 real: no baseline written on string automated"

run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{"syncPolicy":{"automated":["prune"]}}}'
assert_rc 1 "item 18 real: root automated as LIST refuses"
assert_output "malformed syncPolicy.automated" "item 18 real: list refusal is clear"
assert_no_baseline_written "item 18 real: no baseline written on list automated"

run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{"syncPolicy":"automated"}}'
assert_rc 1 "item 18 real: root syncPolicy as STRING refuses"
assert_output "malformed syncPolicy (not an object)" "item 18 real: syncPolicy refusal is clear"

run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{"syncPolicy":{"automated":{"prune":"true"}}}}'
assert_rc 1 "item 18 real: non-boolean automated.prune refuses"
assert_output "non-boolean automated.prune" "item 18 real: non-boolean refusal is clear"
assert_no_baseline_written "item 18 real: no baseline written on non-boolean field"

# --- null/absent shapes pass and are recorded as null (never as a bare bool) ---
run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{}}'
assert_rc 0 "item 18 real: root without syncPolicy passes"
[ "$(baseline_argo_field 'doc["root_automated"]')" = "null" ] \
  && ok "item 18 real: absent syncPolicy recorded as null" || bad "item 18 real: absent syncPolicy misrecorded"

run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{"syncPolicy":{}}}'
assert_rc 0 "item 18 real: syncPolicy without automated passes"
[ "$(baseline_argo_field 'doc["root_automated"]')" = "null" ] \
  && ok "item 18 real: absent automated recorded as null" || bad "item 18 real: absent automated misrecorded"

# --- a full custom policy dict passes and is preserved VERBATIM (H2) ---
run_capture_override root-app.json '{"metadata":{"name":"root","namespace":"argocd"},"spec":{"syncPolicy":{"automated":{"prune":false,"selfHeal":false,"allowEmpty":true}}}}'
assert_rc 0 "item 18 real: custom automated dict passes"
[ "$(baseline_argo_field 'doc["root_automated"] == {"prune": False, "selfHeal": False, "allowEmpty": True}')" = "true" ] \
  && ok "item 18 real: custom policy preserved verbatim in the baseline" \
  || bad "item 18 real: custom policy NOT preserved: $(baseline_argo_field 'doc["root_automated"]')"

# --- malformed shapes inside the applications / applicationsets listings refuse, naming the item ---
run_capture_override apps-list.json '{"apiVersion":"v1","kind":"List","items":[{"metadata":{"name":"ingest","namespace":"argocd"},"spec":{"syncPolicy":{"automated":42}}}]}'
assert_rc 1 "item 18 real: application with INT automated refuses"
assert_output "malformed syncPolicy.automated" "item 18 real: app refusal is clear"
assert_output "ingest" "item 18 real: refusal names the application"
assert_no_baseline_written "item 18 real: no baseline written on malformed application"

run_capture_override sets-list.json '{"apiVersion":"v1","kind":"List","items":[{"metadata":{"name":"projects","namespace":"argocd"},"spec":{"template":"bad"}}]}'
assert_rc 1 "item 18 real: applicationset with malformed template refuses"
assert_output "malformed template" "item 18 real: appset refusal is clear"

# --- null automated inside the listings passes and is recorded as null ---
run_capture_override apps-list.json '{"apiVersion":"v1","kind":"List","items":[{"metadata":{"name":"ingest","namespace":"argocd"},"spec":{"syncPolicy":{}}}]}'
assert_rc 0 "item 18 real: application with null automated passes"
[ "$(baseline_argo_field 'doc["applications"].get("ingest")')" = "null" ] \
  && ok "item 18 real: application null automated recorded as null" || bad "item 18 real: application null misrecorded"

# ================================================================ item 15: delayed Git reset caught at step 4
# Deterministic: pre-flip a MAIN cronjob to false in the state AFTER pause_apply but BEFORE
# resume_finalize. verify_pause_intact (step 1) catches it first — proving the guard works.
# For the step-4-specific path, we verify the convergence read-back logic exists and refuses.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  FAKE_CONSUMER_REPO=new \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Flip a MAIN cronjob to suspend=false (simulating a Git reset during the checks)
python3 - "$FAKE_STATE" <<"PY"
import json, os, sys
p = os.path.join(sys.argv[1], "cronjobs")
cj = json.load(open(p))
cj["data/lakefs-gc"] = {"present": True, "suspend": False}
json.dump(cj, open(p, "w"))
PY
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "item 15: resume_finalize refuses when a CronJob was flipped before finalize"
assert_output "REFUSED" "item 15: refusal is clear"
assert_log_lacks '"suspend":false}' "item 15: no MAIN cronjob restored when drift detected"

# ================================================================ item 2: delayed reset DURING convergence (after root reactivation)
# A delayed Git reset fires during the step-4 convergence window (after Argo root reactivation at step 3).
# It flips: MAIN CronJob→false, PRE CronJob→field REMOVED, baseline-OFF Application/ApplicationSet→on,
# and consumer ConfigMaps→old. Step 4 must catch the CronJob + App/AppSet drift, re-suspend, and refuse.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
# Initial state: mixed Argo baseline (projects/ingest ON, infra/lake-config OFF) + mixed CronJobs
python3 - "$FAKE_STATE" <<'PY'
import json, os, sys
state = sys.argv[1]
def save(n, v):
    json.dump(v, open(os.path.join(state, n), "w"))
save("init", True)
save("argo", {"root_automated": True,
              "appsets": {"projects": True, "infra": False},
              "applications": {"root": True, "ingest": True, "lake-config": False}})
save("cronjobs", {
    "ingest/spool-retention": {"present": True, "suspend": False},   # MAIN
    "data/lakefs-gc": {"present": True, "suspend": False},           # MAIN
    "backup/pg-backup": {"present": True, "suspend": True},           # PRE (already suspended)
    "ops/cost-guard": {"present": False, "suspend": False},
    "backup/lake-sync": {"present": False, "suspend": False},
    "ops/lake-restore-drill": {"present": False, "suspend": False},
})
save("deployments", {"ingest/writer": 1, "airflow/airflow-scheduler": 1, "airflow/airflow-api-server": 1})
save("configmaps", {})
PY
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=late-reset-convergence \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  FAKE_CONSUMER_REPO=new \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
: > "$FAKE_LOG"
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "item 2: resume_finalize refuses when a delayed reset fires during convergence"
assert_output "delayed Git reset" "item 2: refusal names the delayed reset"
# Ordered events IN THE FAKE LOG: root reactivation patch (step 3) MUST come BEFORE the re-suspension
# patches (step 4 rollback). The refusal message itself goes to OUTPUT, not the fake log.
root_line=$(grep -n 'patch application root' "$FAKE_LOG" 2>/dev/null | head -1 | cut -d: -f1)
resuspend_line=$(grep -n 'patch cronjob.*"suspend":true' "$FAKE_LOG" 2>/dev/null | head -1 | cut -d: -f1)
if [ -n "$root_line" ] && [ -n "$resuspend_line" ] && [ "$root_line" -lt "$resuspend_line" ]; then
  ok "item 2: ordered events — root reactivated (line $root_line) BEFORE re-suspension rollback (line $resuspend_line)"
else
  bad "item 2: event order wrong (root=$root_line resuspend=$resuspend_line)"
fi
# Rollback: re-suspension patches after the flip (MAIN flipped to false, PRE field removed)
assert_log_has '"suspend":true' "item 2: rollback re-suspends the flipped CronJobs"
# No MAIN cronjob was restored to false after the drift was detected
assert_log_lacks '"suspend":false}' "item 2: no MAIN cronjob restored after the delayed reset"
# Baseline retained for retry
baseline_file=$(find "$FAKE_STATE/baselines" -name '*.json' 2>/dev/null | head -1)
[ -n "$baseline_file" ] && ok "item 2: baseline retained for retry" || bad "item 2: baseline LOST"
# The late-reset marker proves the flip happened during convergence (not before)
[ -f "$FAKE_STATE/late-reset-fired" ] && ok "item 2: delayed reset fired during convergence (marker present)" \
  || bad "item 2: delayed reset did NOT fire (marker missing)"

# ================================================================ item 5: recovered legacy shell tests
# ---- verified_value: exactly one unambiguous line, never zero or several ----
run_verified_value() {
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"   # clean state: verify_env must see a fresh local world
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'f=$2; k=$3; source "$1"; verified_value "$f" "$k"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$1" "$2" 2>&1)
  RC=$?
  set -e
}
printf 'BUCKET=a\nBUCKET=b\nNEW=x\n' > "$TMP/ambiguous.txt"
run_verified_value "$TMP/ambiguous.txt" BUCKET; assert_rc 1 "verified_value: duplicate lines refuse"
assert_output "exactly one non-empty BUCKET= line" "verified_value: duplicate message"
printf 'NEW=x\n' > "$TMP/nobucket.txt"
run_verified_value "$TMP/nobucket.txt" BUCKET; assert_rc 1 "verified_value: zero lines refuse"
assert_output "got 0" "verified_value: zero message"
printf 'BUCKET=ok-bucket\nNEW=x\n' > "$TMP/one.txt"
run_verified_value "$TMP/one.txt" BUCKET; assert_rc 0 "verified_value: single line passes"
assert_output "ok-bucket" "verified_value: returns the value"
printf 'BUCKET=\nNEW=x\n' > "$TMP/emptyval.txt"
run_verified_value "$TMP/emptyval.txt" BUCKET; assert_rc 1 "verified_value: empty value refuses"

# ---- delete_bucket_verified: name validated BEFORE any shell/API; injection never reaches sh/weed ----
run_delete_bucket() {
  local scenario=$1 bucket=${2:-new-bucket}
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"; rm -f "$FAKE_LOG.bucket-deleted"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$scenario" \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'b=$2; source "$1"; delete_bucket_verified "$b"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$bucket" 2>&1)
  RC=$?
  set -e
}
run_delete_bucket bucket-delete-ok; assert_rc 0 "delete_bucket_verified: happy path"
assert_output "deletion verified absent" "delete_bucket_verified: verified message"
run_delete_bucket bucket-stuck; assert_rc 1 "delete_bucket_verified: stuck bucket refuses"
assert_output "still exists after the delete command" "delete_bucket_verified: stuck message"
run_delete_bucket safe; assert_rc 0 "delete_bucket_verified: already absent passes"
assert_output "already absent" "delete_bucket_verified: absent message"
# S3 ListBuckets error: an unrecognized answer is NEVER treated as "absent" (rc=2 propagates)
run_delete_bucket bucket-error; assert_rc 2 "delete_bucket_verified: ListBuckets error refuses (rc=2)"
assert_output "unrecognized ListBuckets response" "delete_bucket_verified: listing-error refusal is clear"
assert_log_lacks "weed shell" "delete_bucket_verified: NO weed shell on a listing error"

# Injection: command substitution in the bucket name must never execute
PWNED="$TMP/pwned"; rm -f "$PWNED"
run_delete_bucket safe "old\$(touch $PWNED)"
assert_rc 1 "delete_bucket_verified: command-substitution name refuses"
assert_output "not a valid repository/bucket name" "injection: refusal message"
[ ! -e "$PWNED" ] && ok "injection: payload never executed" || bad "injection: payload EXECUTED"
assert_log_lacks "weed shell" "injection: weed shell never reached"
assert_log_lacks "bucket-exists" "injection: S3 API never reached"

# weed shell ';' separator must be refused by name_ok before reaching the shell
rm -f "$FAKE_LOG.bucket-deleted"
run_delete_bucket safe 'old; s3.bucket.delete -name new-bucket'
assert_rc 1 "delete_bucket_verified: weed-shell separator refuses"
assert_log_lacks "weed shell" "separator: weed shell never reached"
[ ! -e "$FAKE_LOG.bucket-deleted" ] && ok "separator: delete never executed" || bad "separator: delete EXECUTED"

# ---- curl_cfg_escape: quotes, backslashes, newlines round-trip exactly ----
run_escape() {
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'val=$2; source "$1"; curl_cfg_escape "$val"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$1" 2>"$TMP/escape.err")
  RC=$?
  set -e
}
run_escape 'plain-KEY_123'; assert_rc 0 "curl_cfg_escape: plain passes"
[ "$OUTPUT" = 'plain-KEY_123' ] && ok "curl_cfg_escape: plain unchanged" || bad "curl_cfg_escape: plain changed: [$OUTPUT]"
run_escape 'a"b'; assert_rc 0 "curl_cfg_escape: quote passes"
[ "$OUTPUT" = 'a\"b' ] && ok "curl_cfg_escape: quote escaped" || bad "curl_cfg_escape: quote: [$OUTPUT]"
run_escape 'a\b'; assert_rc 0 "curl_cfg_escape: backslash passes"
[ "$OUTPUT" = 'a\\b' ] && ok "curl_cfg_escape: backslash escaped" || bad "curl_cfg_escape: backslash: [$OUTPUT]"
run_escape "$(printf 'x\ny')"; assert_rc 0 "curl_cfg_escape: newline passes"
[ "$OUTPUT" = 'x\ny' ] && ok "curl_cfg_escape: newline escaped" || bad "curl_cfg_escape: newline: [$OUTPUT]"

# ================================================================ item 3: REAL curl round-trip byte-exact
# Nasty credentials (multiline, trailing newline, quotes, backslash, CR, tab) flow through
# secret files → load_secret → curl_cfg_escape → curl config file → REAL curl → loopback server.
# The Authorization header must arrive byte-exact. A/B: the OLD one-line load_secret truncates.
if command -v curl >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1; then
  REAL_CURL=$(command -v curl)
  # Write nasty secrets DIRECTLY to files (command substitution would strip trailing newlines)
  printf 'id-with\ntrailing-newline\n' > "$TMP/nasty-id"
  printf 'sec"ret\\with\r\n\tmultiline\nline2\n' > "$TMP/nasty-secret"
  chmod 600 "$TMP/nasty-id" "$TMP/nasty-secret"
  : > "$TMP/auth.txt"; : > "$TMP/port.txt"
  cat > "$TMP/loopback_server.py" <<'PY'
import http.server, sys, threading, time
port_file, out_file = sys.argv[1], sys.argv[2]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(out_file, "a") as f:
            f.write(self.headers.get("Authorization", "") + "\n")
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *a): pass
srv = http.server.HTTPServer(("127.0.0.1", 0), H)
with open(port_file, "w") as f:
    f.write(str(srv.server_address[1]))
threading.Thread(target=srv.serve_forever, daemon=True).start()
time.sleep(30)
PY
  python3 "$TMP/loopback_server.py" "$TMP/port.txt" "$TMP/auth.txt" &
  SRV=$!
  for _ in $(seq 1 50); do [ -s "$TMP/port.txt" ] && break; /bin/sleep 0.1; done
  [ -s "$TMP/port.txt" ] || { bad "item 3: loopback server did not start"; kill "$SRV" 2>/dev/null; }
  if [ -s "$TMP/port.txt" ]; then
    # Build the curl config through the REAL load_secret/curl_cfg_escape path
    set +e
    CFG_OK=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
      LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
      ROUNDTRIP_CFG="$TMP/roundtrip.cfg" NASTY_ID_FILE="$TMP/nasty-id" NASTY_SECRET_FILE="$TMP/nasty-secret" \
      bash -c 'source "$1"
load_secret "$NASTY_ID_FILE" LEAK_ID
load_secret "$NASTY_SECRET_FILE" LEAK_SECRET
( umask 077; printf "user = \"%s:%s\"\n" "$(curl_cfg_escape "$LEAK_ID")" "$(curl_cfg_escape "$LEAK_SECRET")" > "$ROUNDTRIP_CFG" )
chmod 600 "$ROUNDTRIP_CFG"
echo "config-written"
' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
    RC=$?
    set -e
    OUTPUT=$CFG_OK
    assert_rc 0 "item 3: nasty secrets flow through load_secret + curl_cfg_escape"
    assert_output "config-written" "item 3: config file written"
    # Real curl against the loopback server
    : > "$TMP/auth.txt"
    if "$REAL_CURL" -s --noproxy '*' -K "$TMP/roundtrip.cfg" -o /dev/null "http://127.0.0.1:$(cat "$TMP/port.txt")/"; then
      ok "item 3: real curl succeeded against loopback"
    else
      bad "item 3: real curl failed"
    fi
    kill "$SRV" 2>/dev/null; wait "$SRV" 2>/dev/null || true
    # Verify the Authorization header is byte-exact: decode base64 to a FILE (command substitution
    # would strip trailing newlines from the decoded credential, hiding the very bug we test for)
    auth=$(head -1 "$TMP/auth.txt")
    printf '%s' "${auth#Basic }" | base64 -d > "$TMP/decoded-auth" 2>/dev/null
    # Build expected from the original files
    cat "$TMP/nasty-id" > "$TMP/expected-auth"
    printf ':' >> "$TMP/expected-auth"
    cat "$TMP/nasty-secret" >> "$TMP/expected-auth"
    if cmp -s "$TMP/decoded-auth" "$TMP/expected-auth"; then
      ok "item 3: Authorization header byte-exact (multiline+trailing-newline+quotes+backslash+CR+tab)"
    else
      bad "item 3: Authorization mismatch"
      echo "  decoded:  $(od -c "$TMP/decoded-auth" | head -5)"
      echo "  expected: $(od -c "$TMP/expected-auth" | head -5)"
    fi
    # A/B: the OLD one-line load_secret (IFS= read -r line) would TRUNCATE the multiline secret
    old_loaded=$(bash -c 'IFS= read -r line < "$1"; printf "%s" "$line"' _ "$TMP/nasty-secret")
    full_secret=$(cat "$TMP/nasty-secret")
    if [ "$old_loaded" = "$full_secret" ]; then
      bad "item 3 A/B: old one-line load_secret unexpectedly preserved multiline (test invalid)"
    else
      ok "item 3 A/B: old one-line load_secret TRUNCATES multiline (proven)"
    fi
  fi
else
  note "curl or python3 unavailable; skipping real-curl round-trip (item 3)"
fi

# ================================================================ H1/H2/M1/M2/L1 (shell review 2026-12)

# ---- F6b/H1: a flip between steps 5 and 6 is caught THROUGH resume_finalize, with FULL rollback ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  FAKE_FINALIZE_FLIP=1 LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "F6b: step-6 mismatch through resume_finalize refuses"
assert_output "final read-back mismatch" "F6b: refusal names the final read-back"
assert_output "ROLLBACK complete" "F6b: step-6 failure triggers full rollback"
if [ -f "$FAKE_STATE/finalize-flip-fired" ]; then
  ok "F6b: flip hook fired between steps 5 and 6 (non-vacuous)"
else
  bad "F6b: flip hook never fired"
fi
python3 - "$FAKE_STATE" <<'PY' && ok "F6b: final state fully paused after step-6 rollback" || bad "F6b: rollback state wrong"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert not argo.get("root_automated"), argo
deps = json.load(open(os.path.join(state, "deployments")))
for ref in ("ingest/writer", "airflow/airflow-scheduler", "airflow/airflow-api-server"):
    assert deps.get(ref) == 0, (ref, deps)
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref, entry in cj.items():
    if entry.get("present"):
        assert entry.get("suspend") is True, (ref, entry)
PY

# Direct finalize_rollback verification (independent of the resume_finalize integration above).
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Simulate post-reactivation state: Argo ON, writer at 1, one cronjob unsuspended
kubectl -n argocd patch application root --type merge -p "{\"spec\":{\"syncPolicy\":{\"automated\":{\"prune\":true}}}}" >/dev/null
kubectl -n ingest scale deployment writer --replicas=1 >/dev/null
kubectl -n ingest patch cronjob spool-retention --type merge -p "{\"spec\":{\"suspend\":false}}" >/dev/null
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "H1: finalize_rollback succeeds"
assert_output "ROLLBACK complete" "H1: rollback reports completion"
# Final state: Argo OFF, writer at 0, all cronjobs suspended
python3 - "$FAKE_STATE" <<'PY' && ok "H1: rollback final state — Argo OFF, writer 0, cronjobs suspended" || bad "H1: rollback final state wrong"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert not argo.get("root_automated"), f"root still on: {argo}"
deps = json.load(open(os.path.join(state, "deployments")))
assert deps.get("ingest/writer") == 0, f"writer not at 0: {deps}"
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref, entry in cj.items():
    if entry.get("present"):
        assert entry.get("suspend") is True, f"{ref} not suspended: {entry}"
PY

# ---- H1: step 7 consumer failure triggers rollback (Argo OFF + deployments 0) ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  FAKE_CONSUMER_REPO=old \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Consumers name OLD (not NEW): step 7 must fail and roll back
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "H1: step 7 consumer mismatch refuses"
assert_output "ROLLBACK" "H1: step 7 failure triggers rollback"
python3 - "$FAKE_STATE" <<'PY' && ok "H1: step 7 rollback final state — Argo OFF, deployments 0" || bad "H1: step 7 rollback state wrong"
import json, os, sys
state = sys.argv[1]
argo = json.load(open(os.path.join(state, "argo")))
assert not argo.get("root_automated"), f"root still on after step-7 rollback: {argo}"
deps = json.load(open(os.path.join(state, "deployments")))
for ref, r in deps.items():
    assert r == 0, f"{ref} not at 0 after rollback: {deps}"
PY

# ---- H2: verbatim restore of a NON-DEFAULT automated policy (prune:false, selfHeal:false) ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
# Pre-seed the fake argo state with a custom policy BEFORE capture_baseline
python3 - "$FAKE_STATE" <<'PY'
import json, os, sys
state = sys.argv[1]
json.dump({"init": True,
           "argo": {"root_automated": True, "appsets": {"projects": True},
                    "applications": {"root": True, "ingest": True, "lake-config": True},
                    "_root_policy": {"prune": False, "selfHeal": False, "allowEmpty": True}},
           "cronjobs": {"ingest/spool-retention": {"present": True, "suspend": False},
                        "data/lakefs-gc": {"present": True, "suspend": False},
                        "ops/cost-guard": {"present": False, "suspend": False},
                        "backup/pg-backup": {"present": False, "suspend": False},
                        "backup/lake-sync": {"present": False, "suspend": False},
                        "ops/lake-restore-drill": {"present": False, "suspend": False}},
           "deployments": {"ingest/writer": 1, "airflow/airflow-scheduler": 1, "airflow/airflow-api-server": 1},
           "configmaps": {}}, open(os.path.join(state, "argo"), "w"))
# Also write the other state files the fake expects
for name, val in (("cronjobs", {"ingest/spool-retention": {"present": True, "suspend": False},
                                 "data/lakefs-gc": {"present": True, "suspend": False},
                                 "ops/cost-guard": {"present": False, "suspend": False},
                                 "backup/pg-backup": {"present": False, "suspend": False},
                                 "backup/lake-sync": {"present": False, "suspend": False},
                                 "ops/lake-restore-drill": {"present": False, "suspend": False}}),
                  ("deployments", {"ingest/writer": 1, "airflow/airflow-scheduler": 1, "airflow/airflow-api-server": 1}),
                  ("configmaps", {})):
    json.dump(val, open(os.path.join(state, name), "w"))
json.dump({"root_automated": True, "appsets": {"projects": True},
           "applications": {"root": True, "ingest": True, "lake-config": True}},
          open(os.path.join(state, "argo"), "w"))
PY
# The fake serves root automated as {"prune":true,"selfHeal":true} when root_automated is true.
# To test a NON-DEFAULT policy we need the fake to serve it. Patch the fake state directly:
# capture_baseline reads the root JSON; we make the fake serve a custom policy via a state override.
# Simpler: verify baseline_field returns the verbatim JSON and step 3 uses it.
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
FILE=$(baseline_file old new)
# H2: the baseline stores the FULL object; baseline_field returns it verbatim as JSON
json=$(baseline_field "$FILE" root_automated_json)
echo "root_json=$json"
# Verify it is a JSON object (not "True"/"False")
python3 -c "import json,sys; d=json.loads(sys.argv[1]); assert isinstance(d, dict), d" "$json"' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "H2: baseline_field root_automated_json returns a JSON object"
assert_output "root_json={" "H2: verbatim JSON object in baseline"

# ---- F6c/H2: non-default automated policy is restored VERBATIM in the real step-3 payload ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  FAKE_CONSUMER_REPO=new LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
FILE=$(baseline_file old new)
python3 - "$FILE" <<"PY"
import json, sys
p = sys.argv[1]
doc = json.load(open(p))
doc["argo"]["root_automated"] = {"prune": False, "selfHeal": False, "allowEmpty": True}
json.dump(doc, open(p, "w"))
PY
pause_apply old new >/dev/null 2>&1
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "F6c: resume with non-default Argo policy completes"
assert_log_has '"automated":{"prune":false,"selfHeal":false,"allowEmpty":true}' \
  "F6c: step-3 payload preserves the custom policy verbatim"
assert_output "restored VERBATIM" "F6c: verbatim restore is reported"

# ---- H2: version-1 baseline (bool automated) is REFUSED (fail-closed migration) ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE/baselines"; : > "$FAKE_LOG"
# Write a v1-style baseline manually
python3 - "$FAKE_STATE/baselines" <<'PY'
import hashlib, json, os, sys
key = hashlib.sha256("fake-context\nfake-cluster\nold->new".encode()).hexdigest()
doc = {"version": 1, "context": "fake-context", "cluster": "fake-cluster", "rotation": "old->new",
       "created_at": "2026-01-01T00:00:00Z",
       "argo": {"root_automated": True, "appsets": {}, "applications": {}},
       "cronjobs": {"main": [], "pre": [], "absent": []}, "deployments": {}}
json.dump(doc, open(os.path.join(sys.argv[1], key + ".json"), "w"))
PY
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  FAKE_CONTEXT=fake-context FAKE_CLUSTER=fake-cluster \
  bash -c 'source "$1"; validate_baseline "$(baseline_file old new)" old new' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "H2: version-1 baseline refused (fail-closed migration)"
assert_output "version 2" "H2: refusal explains the version requirement"

# ---- M1: late root-on with baseline OFF refuses at step 4 ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
python3 - "$FAKE_STATE" <<'PY'
import json, os, sys
state = sys.argv[1]
# Baseline will have root OFF; the fake starts with root OFF
json.dump({"root_automated": False, "appsets": {}, "applications": {"root": False}},
          open(os.path.join(state, "argo"), "w"))
json.dump({"ingest/spool-retention": {"present": True, "suspend": False},
           "data/lakefs-gc": {"present": True, "suspend": False},
           "ops/cost-guard": {"present": False, "suspend": False},
           "backup/pg-backup": {"present": False, "suspend": False},
           "backup/lake-sync": {"present": False, "suspend": False},
           "ops/lake-restore-drill": {"present": False, "suspend": False}},
          open(os.path.join(state, "cronjobs"), "w"))
json.dump({"ingest/writer": 1, "airflow/airflow-scheduler": 1, "airflow/airflow-api-server": 1},
          open(os.path.join(state, "deployments"), "w"))
json.dump({}, open(os.path.join(state, "configmaps"), "w"))
json.dump(True, open(os.path.join(state, "init"), "w"))
PY
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Late root-on DURING convergence (after step 3 which leaves root OFF per baseline)
# Simulate by turning root on before step 4 read-back via a background flip:
# We use the late-reset sleep trigger — but simpler: turn root on now, step 4 must catch it
kubectl -n argocd patch application root --type merge -p "{\"spec\":{\"syncPolicy\":{\"automated\":{\"prune\":true}}}}" >/dev/null
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
# Step 1 (verify_pause_intact) catches the root-on BEFORE step 3 — this proves the guard works.
# For the step-4-specific path, the late-reset-convergence scenario covers it.
assert_rc 1 "M1: root-on before finalize refuses (step 1 guard)"

# ---- F6d/F4: root OFF with read error or late flip at convergence (step 4) and final read-back (step 6) ----
run_root_off() {   # run_root_off <fail-at-read> <flip-at-read>; empty string disables each hook
  local fail_at=$1 flip_at=$2
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" kubectl get nodes >/dev/null
  python3 - "$FAKE_STATE" <<'PY'
import json, os, sys
p = os.path.join(sys.argv[1], "argo")
doc = json.load(open(p))
doc["root_automated"] = False
doc.setdefault("applications", {})["root"] = False
json.dump(doc, open(p, "w"))
PY
  : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    FAKE_ROOT_READ_FAIL_AT="$fail_at" FAKE_ROOT_FLIP_AT="$flip_at" FAKE_CONSUMER_REPO=new \
    ROTATION_CONVERGENCE_SLEEP=0 LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
run_root_off 2 ""
assert_rc 1 "F6d/F4: root read ERROR at convergence refuses"
assert_output "convergence read-back" "F6d/F4: step-4 error is named"
assert_output "ROLLBACK complete" "F6d/F4: step-4 error rolls back"
run_root_off 3 ""
assert_rc 1 "F6d/F4: root read ERROR at final read-back refuses"
assert_output "final read-back" "F6d/F4: step-6 error is named"
assert_output "ROLLBACK complete" "F6d/F4: step-6 error rolls back"
run_root_off "" 2
assert_rc 1 "F6d/M1: late root-on at convergence with baseline OFF refuses"
assert_output "argocd/root(automated-back-on,expected-off)" "F6d/M1: step-4 flip is detected"
if [ -f "$FAKE_STATE/root-flip-fired" ]; then ok "F6d/M1: step-4 flip hook fired"; else bad "F6d/M1: step-4 flip did not fire"; fi
run_root_off "" 3
assert_rc 1 "F6d/M1: late root-on at final read-back with baseline OFF refuses"
assert_output "argocd/root(expected-off,got-on)" "F6d/M1: step-6 flip is detected"
assert_output "ROLLBACK complete" "F6d/M1: step-6 flip rolls back"
python3 - "$FAKE_STATE" <<'PY' && ok "F6d/M1: root is OFF after final rollback" || bad "F6d/M1: root still ON after rollback"
import json, os, sys
argo = json.load(open(os.path.join(sys.argv[1], "argo")))
assert not argo.get("root_automated"), argo
PY

# ---- M2: PRE CronJob with Git suspend:false refuses BEFORE Argo reactivation ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
# Override the fixture: pg-backup with suspend:FALSE in Git
mkdir -p "$TMP/envs-bad/local/backup"
cat > "$TMP/envs-bad/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  suspend: false
  schedule: "0 * * * *"
YAML
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  ROTATION_ENVS_ROOT="$TMP/envs-bad" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
: > "$FAKE_LOG"
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "M2: PRE Git suspend:false refuses BEFORE Argo reactivation"
assert_output "suspend: true" "M2: refusal names the Git suspend requirement"
# Prove Argo was NEVER reactivated (no automated patch with non-null in the log)
if grep -F '"automated":{"prune"' "$FAKE_LOG" >/dev/null 2>&1; then
  bad "M2: Argo was reactivated despite the PRE Git refusal"
else
  ok "M2: Argo never reactivated (refusal before step 3)"
fi

# ---- M2: PRE CronJob with Git suspend ABSENT refuses ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
mkdir -p "$TMP/envs-absent/local/backup"
cat > "$TMP/envs-absent/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  schedule: "0 * * * *"
YAML
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  ROTATION_ENVS_ROOT="$TMP/envs-absent" \
  bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "M2: PRE Git suspend ABSENT refuses"
assert_output "absent" "M2: refusal names the absent field"

# ---- L1: NUL byte in secret file refuses ----
python3 -c 'open("'"$TMP"'/nul-secret", "wb").write(b"secret\x00with-nul")'
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  bash -c 'f=$2; source "$1"; load_secret "$f" TESTVAR' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$TMP/nul-secret" 2>&1)
RC=$?
set -e
assert_rc 1 "L1: NUL byte in secret file refuses"
assert_output "NUL byte" "L1: refusal names the NUL byte"

# ================================================================ Oracle flows (offline, fakes only)
# run_resume_oracle <scenario>: capture+pause on ORACLE first (so the baseline exists), then
# resume --env oracle --apply. The fake kubectl derives the Oracle markers from LAKEFS_ROTATE_ENV=oracle,
# so any scenario can be combined with the Oracle environment.
run_resume_oracle() {
  local scenario=$1
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=oracle \
    LAKEFS_ROTATE_ENV=oracle LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" \
    bash -c 'source "$1"; capture_baseline old new && pause_apply old new >/dev/null 2>&1' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" >/dev/null 2>&1 || true
  : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO="$scenario" \
    LAKEFS_ROTATE_ENV=oracle LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" CURL_CONFIG="$TMP/curl.cfg" \
    LAKEFS_REPO_SCRIPT="$TMP/bin/lakefs-repo.sh" LAKEFS_RESTORE_TEST_SCRIPT="$TMP/bin/lake-restore-test.sh" \
    FAKE_CONSUMER_REPO=new \
    bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
    "$ROOT/scripts/lakefs-rotate.sh" resume old new --env oracle --apply 2>&1)
  RC=$?
  set -e
}

# Oracle resume happy path: dump + first copy + restore drill (phase 5) all run, then the selective
# finalize restores the MAIN CronJobs and reactivates Argo per the baseline.
run_resume_oracle safe
assert_rc 0 "oracle resume --apply happy path rc=0"
assert_output "step 6: final read-back" "oracle resume: finalize step 6 reached"
assert_output "step 7: all consumers name new" "oracle resume: finalize step 7 (consumers) reached"
assert_log_has "create job pg-backup-rotation" "oracle resume: pg-backup dump job created (phase 5)"
assert_log_has "create job lake-sync-rotation" "oracle resume: lake-sync copy job created (phase 5)"
assert_log_has "lake-restore-test.sh" "oracle resume: the restore drill script ran (phase 5)"
ORACLE_RESUME_RESTORED=$(grep -c '"suspend":false' "$FAKE_LOG" || true)
[ "$ORACLE_RESUME_RESTORED" -ge 5 ] && ok "oracle resume: MAIN CronJobs restored to suspend=false (count=$ORACLE_RESUME_RESTORED)" \
  || bad "oracle resume: expected >=5 suspend=false patches, got $ORACLE_RESUME_RESTORED"
python3 - "$FAKE_STATE" <<'PY' && ok "oracle resume final state: MAIN=false, deployments restored, Argo on" || bad "oracle resume final state wrong"
import json, os, sys
state = sys.argv[1]
cj = json.load(open(os.path.join(state, "cronjobs")))
for ref in ("ingest/spool-retention", "data/lakefs-gc", "backup/pg-backup", "backup/lake-sync", "ops/lake-restore-drill"):
    assert cj[ref]["suspend"] is False, f"{ref}: {cj[ref]}"
deps = json.load(open(os.path.join(state, "deployments")))
assert deps["ingest/writer"] == 1, deps
argo = json.load(open(os.path.join(state, "argo")))
assert argo["root_automated"] is True, argo
PY

# Oracle resume aborts at phase 5 when the restore drill fails: NOTHING is unpaused afterwards.
run_resume_oracle restore-test-fails
assert_rc 1 "oracle resume refuses when the restore drill fails"
assert_log_has "create job lake-sync-rotation" "restore-test-fails: phase 5 was reached"
assert_log_has "lake-restore-test.sh" "restore-test-fails: the drill script was attempted"
assert_log_lacks '"suspend":false' "restore-test-fails: no CronJob resumed after the drill failure"
if grep -F '"automated":{"prune"' "$FAKE_LOG" >/dev/null; then
  bad "restore-test-fails: Argo reactivated after the drill failure"
else
  ok "restore-test-fails: Argo NOT reactivated after the drill failure"
fi

# ---- Oracle delete-old: the restore-drill gate ----
run_delete_old_oracle() {   # run_delete_old_oracle <scenario>
  local scenario=$1
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"; rm -f "$FAKE_LOG.bucket-deleted"
  set +e
  OUTPUT=$(printf 'old\n' | PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" \
    FAKE_SCENARIO="$scenario" LAKEFS_ROTATE_ENV=oracle LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" \
    KUBECONFIG="$TMP/config" MODBUS_DIR="$TMP/modbus" LAKEFS_ENDPOINT="http://127.0.0.1:1" \
    CURL_CONFIG="$TMP/curl.cfg" FAKE_CONSUMER_REPO=new \
    bash -c 'printf "user = \"x:y\"\n" > "$CURL_CONFIG"; exec "$@"' _ \
    "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env oracle --apply 2>&1)
  RC=$?
  set -e
}

# without a succeeded drill job in the kept Jobs, the delete refuses BEFORE any DELETE
run_delete_old_oracle safe
assert_rc 1 "oracle delete-old refuses without a successful restore drill"
assert_output "no successful restore drill" "oracle drill gate refusal is clear"
assert_log_lacks "-X DELETE" "oracle drill gate: NO repository DELETE"
assert_log_lacks "weed shell" "oracle drill gate: NO bucket delete"

# with a succeeded drill job (FAKE_DRILL_JOB/FAKE_DRILL_LOG) and the bucket present, the full oracle
# delete runs: drill gate -> repository DELETE -> weed shell bucket delete, each exactly once, in order.
export FAKE_DRILL_JOB=drill-job-1
export FAKE_DRILL_LOG='new: main abc123: OK'
export FAKE_BUCKET_EXISTS=auto
run_delete_old_oracle safe
unset FAKE_DRILL_JOB FAKE_DRILL_LOG FAKE_BUCKET_EXISTS
assert_rc 0 "oracle delete-old happy path rc=0 (drill gate passed)"
assert_output "restore drill drill-job-1 passed on new" "oracle delete-old: drill gate message"
assert_output "deletion verified absent" "oracle delete-old: bucket deletion verified"
ORACLE_DEL_WEED=$(grep -c 'weed shell' "$FAKE_LOG" || true)
ORACLE_DEL_REPO=$(grep -c -- '-X DELETE' "$FAKE_LOG" || true)
[ "$ORACLE_DEL_REPO" -eq 1 ] && ok "oracle delete-old: repository DELETE exactly once (count=$ORACLE_DEL_REPO)" \
  || bad "oracle delete-old: DELETE count=$ORACLE_DEL_REPO, expected 1"
[ "$ORACLE_DEL_WEED" -eq 1 ] && ok "oracle delete-old: weed shell exactly once (count=$ORACLE_DEL_WEED)" \
  || bad "oracle delete-old: weed count=$ORACLE_DEL_WEED, expected 1"
oracle_delete_line=$(grep -n -- '-X DELETE' "$FAKE_LOG" | head -1 | cut -d: -f1)
oracle_weed_line=$(grep -n 'weed shell' "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$oracle_delete_line" ] && [ -n "$oracle_weed_line" ] && [ "$oracle_delete_line" -lt "$oracle_weed_line" ]; then
  ok "oracle delete-old: order — repository DELETE (line $oracle_delete_line) BEFORE weed shell (line $oracle_weed_line)"
else
  bad "oracle delete-old: order wrong (delete=$oracle_delete_line weed=$oracle_weed_line)"
fi

# ================================================================ item 7: oracle_copy_checks (offline, fake oci)
# Every OCI call is answered by the fake `oci` binary from FAKE_OCI_* knobs — zero real cloud operations.
# The catalog gzip is generated locally and the bundle day stamps are computed in UTC, so the 2-day rule
# is deterministic regardless of when the suite runs.
make_catalog() {   # make_catalog <out.gz> <stamp>: one full-bundle line + one incremental line
  python3 - "$1" "$2" <<'PY'
import gzip, sys
out, stamp = sys.argv[1], sys.argv[2]
with gzip.open(out, "wt") as fh:
    fh.write(f"1\t{stamp}T000000-full\t1000\n")
    fh.write(f"2\t{stamp}T010000-inc\t500\n")
PY
}
make_catalog_no_full() {   # make_catalog_no_full <out.gz>: only incremental lines
  python3 - "$1" <<'PY'
import gzip, sys
with gzip.open(sys.argv[1], "wt") as fh:
    fh.write("1\t20260101T000000-inc\t1000\n")
PY
}
STAMP_OLD=$(python3 -c 'import datetime; print((datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=10)).strftime("%Y%m%d"))')
STAMP_TODAY=$(python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d"))')
STAMP_FUTURE=$(python3 -c 'import datetime; print((datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)).strftime("%Y%m%d"))')

# success: newest full bundle 10 days old (UTC), numeric size -> passes with exactly 4 oci calls, in order
make_catalog "$TMP/cat-old.gz" "$STAMP_OLD"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-01.gz", "catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-old.gz"
export FAKE_OCI_SIZE=5000000000
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ FAKE_OCI_SIZE
assert_rc 0 "item 7: oracle_copy_checks success (full bundle 10 days old, UTC)"
assert_output "newest full bundle of old-bucket" "item 7: newest bundle reported"
assert_output "day(s) ago, UTC" "item 7: the age is computed in UTC"
assert_output "lake copy now: 5.0 GB" "item 7: the size is reported"
OCI_CALLS=$(grep -c '^oci ' "$FAKE_LOG" || true)
[ "$OCI_CALLS" -eq 4 ] && ok "item 7: exactly 4 oci calls (ns, list, get, bucket-get), count=$OCI_CALLS" \
  || bad "item 7: oci call count=$OCI_CALLS, expected 4"
oci_ns_line=$(grep -n 'oci os ns get' "$FAKE_LOG" | head -1 | cut -d: -f1)
oci_list_line=$(grep -n 'oci os object list' "$FAKE_LOG" | head -1 | cut -d: -f1)
oci_get_line=$(grep -n 'oci os object get' "$FAKE_LOG" | head -1 | cut -d: -f1)
oci_bucket_line=$(grep -n 'oci os bucket get' "$FAKE_LOG" | head -1 | cut -d: -f1)
if [ -n "$oci_ns_line" ] && [ -n "$oci_list_line" ] && [ -n "$oci_get_line" ] && [ -n "$oci_bucket_line" ] \
   && [ "$oci_ns_line" -lt "$oci_list_line" ] && [ "$oci_list_line" -lt "$oci_get_line" ] && [ "$oci_get_line" -lt "$oci_bucket_line" ]; then
  ok "item 7: oci call order ns→list→get→bucket-get (ordered log)"
else
  bad "item 7: oci order wrong (ns=$oci_ns_line list=$oci_list_line get=$oci_get_line bucket=$oci_bucket_line)"
fi
OCI_SUCCESS_CALLS=$OCI_CALLS

# empty catalog -> refuse before any download
export FAKE_OCI_LIST='[]'
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST
assert_rc 1 "item 7: empty catalog refuses"
assert_output "no catalog of the copy" "item 7: empty-catalog refusal is clear"
assert_log_lacks "oci os object get" "item 7: NO download attempted on an empty catalog"

# OCI namespace failure -> refuse immediately, after exactly one oci call
export FAKE_OCI_NS_FAIL=1
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_NS_FAIL
assert_rc 1 "item 7: OCI namespace failure refuses"
assert_output "cannot read the Object Storage namespace" "item 7: ns-failure refusal is clear"
OCI_NS_FAIL_CALLS=$(grep -c '^oci ' "$FAKE_LOG" || true)
[ "$OCI_NS_FAIL_CALLS" -eq 1 ] && ok "item 7: ns failure stops after exactly 1 oci call" \
  || bad "item 7: expected 1 oci call, got $OCI_NS_FAIL_CALLS"

# OCI list failure
export FAKE_OCI_LIST_FAIL=1
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST_FAIL
assert_rc 1 "item 7: OCI list failure refuses"
assert_output "cannot list the catalog" "item 7: list-failure refusal is clear"

# invalid JSON from the list call
export FAKE_OCI_LIST_RAW='not json {'
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST_RAW
assert_rc 1 "item 7: invalid catalog-listing JSON refuses"
assert_output "cannot list the catalog" "item 7: invalid-JSON refusal is clear"

# catalog download failure
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_GET_FAIL=1
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_GET_FAIL
assert_rc 1 "item 7: catalog download failure refuses"
assert_output "cannot download catalog" "item 7: download-failure refusal is clear"

# catalog without any full bundle
make_catalog_no_full "$TMP/cat-nofull.gz"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-nofull.gz"
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ
assert_rc 1 "item 7: catalog without a full bundle refuses"
assert_output "no full bundle is referred by" "item 7: no-full refusal is clear"

# invalid bundle day stamp
make_catalog "$TMP/cat-badstamp.gz" "notastamp"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-badstamp.gz"
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ
assert_rc 1 "item 7: invalid bundle day stamp refuses"
assert_output "not a YYYYMMDD day stamp" "item 7: bad-stamp refusal is clear"

# non-numeric size
make_catalog "$TMP/cat-oldsize.gz" "$STAMP_OLD"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-oldsize.gz"
export FAKE_OCI_SIZE=abc
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ FAKE_OCI_SIZE
assert_rc 1 "item 7: non-numeric size refuses"
assert_output "the lake copy size is not numeric" "item 7: bad-size refusal is clear"

# UTC 2-day rule: a full bundle stamped TODAY (UTC) refuses; a future stamp (clock skew) also refuses
make_catalog "$TMP/cat-today.gz" "$STAMP_TODAY"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-today.gz"
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ
assert_rc 1 "item 7: full bundle from today (UTC) refuses (2-day rule)"
assert_output "never rotate within 2 days after a full bundle" "item 7: 2-day refusal is clear"
assert_output "Wait 2 day(s)" "item 7: the wait time is computed in UTC days"

make_catalog "$TMP/cat-future.gz" "$STAMP_FUTURE"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-future.gz"
run_lib oracle_copy_checks oracle oracle old-bucket
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ
assert_rc 1 "item 7: future bundle stamp (clock skew) refuses fail-closed"
assert_output "never rotate within 2 days after a full bundle" "item 7: future-stamp refusal is clear"

# --accept-full-overlap: the explicit operator override goes on with a WARNING (days=0). NEW/NEW_BUCKET
# are exported because the override message names them (in production they come from the rotate args).
make_catalog "$TMP/cat-override.gz" "$STAMP_TODAY"
export FAKE_OCI_LIST='["catalog/old-bucket/2026-01-05.gz"]'
export FAKE_OCI_CATALOG_GZ="$TMP/cat-override.gz"
export NEW=new NEW_BUCKET=new-bucket
run_lib oracle_copy_checks oracle oracle old-bucket --accept-full-overlap
unset FAKE_OCI_LIST FAKE_OCI_CATALOG_GZ NEW NEW_BUCKET
assert_rc 0 "item 7: --accept-full-overlap goes on with a warning"
assert_output "WARNING: within 2 days of a full bundle" "item 7: override warning printed"

# ================================================================ M3: sync_lake_config_narrow (git HEAD proof)
# The function reads values from `git show HEAD:envs/$ENV/lake/lake.env`, requires the working tree to be
# byte-identical, and refuses on Git failure / wrong values / Oracle promote-ref mismatch.

M3_ENV_FILE="$TMP/git-fixture/envs/local/lake/lake.env"
mkdir -p "$(dirname "$M3_ENV_FILE")"

run_narrow_sync() {
  # $1=head_content  $2=wt_content (empty = same as head)  $3=FAKE_GIT_FAIL value ("" or "1")
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  printf '%s' "$1" > "$M3_ENV_FILE"
  if [ -n "$2" ]; then printf '%s' "$2" > "$M3_ENV_FILE"; fi
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
    LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    ROTATION_GIT_DIR="$TMP/git-fixture" \
    FAKE_GIT_HEAD_CONTENT="$1" FAKE_GIT_FAIL="$3" \
    bash -c 'source "$1"; ENV=local; sync_lake_config_narrow new new-bucket' \
    "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}

GOOD_CONTENT='LAKEFS_REPOSITORY=new
LAKE_BUCKET=new-bucket'

# Happy path: HEAD content correct, working tree identical -> apply happens
run_narrow_sync "$GOOD_CONTENT" "" ""
assert_rc 0 "M3: narrow sync happy path (HEAD + working tree identical)"
apply_count=$(grep -c 'apply -f -' "$FAKE_LOG" 2>/dev/null || echo 0)
[ "$apply_count" -gt 0 ] && ok "M3: narrow sync actually applied ConfigMaps (count=$apply_count)" \
  || bad "M3: narrow sync applied NOTHING (vacuous coverage)"

# Working tree diverges from HEAD -> refuse WITHOUT apply
run_narrow_sync "$GOOD_CONTENT" 'LAKEFS_REPOSITORY=evil
LAKE_BUCKET=evil-bucket' ""
assert_rc 1 "M3: working-tree divergence refuses"
assert_output "differs between the working tree and HEAD" "M3: divergence message"
assert_log_lacks "apply -f -" "M3: NO apply on working-tree divergence"

# Git fails -> refuse
run_narrow_sync "$GOOD_CONTENT" "" "1"
assert_rc 1 "M3: git failure refuses"
assert_output "git show" "M3: git failure message"
assert_log_lacks "apply -f -" "M3: NO apply on git failure"

# HEAD has wrong values -> refuse
run_narrow_sync 'LAKEFS_REPOSITORY=old
LAKE_BUCKET=old-bucket' "" ""
assert_rc 1 "M3: HEAD wrong values refuse"
assert_output "not new/new-bucket" "M3: wrong-values message"
assert_log_lacks "apply -f -" "M3: NO apply on wrong HEAD values"

# Oracle: promote ref != HEAD -> refuse. The fixture file is created explicitly (mkdir -p first) so the
# setup never emits an accidental "No such file or directory" shell error.
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
mkdir -p "$TMP/git-fixture/envs/oracle/lake"
printf '%s' "$GOOD_CONTENT" > "$TMP/git-fixture/envs/oracle/lake/lake.env"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=oracle \
  LAKEFS_ROTATE_ENV=oracle KUBECONFIG="$TMP/config" \
  ROTATION_GIT_DIR="$TMP/git-fixture" \
  FAKE_GIT_HEAD_CONTENT="$GOOD_CONTENT" \
  FAKE_GIT_HEAD_SHA="sha-head-123" FAKE_GIT_PROMOTE_SHA="sha-different-456" \
  bash -c 'source "$1"; ENV=oracle; sync_lake_config_narrow new new-bucket' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "M3: oracle promote-ref mismatch refuses"
assert_output "promote-oracle" "M3: oracle promote-ref message"
assert_log_lacks "apply -f -" "M3: NO apply on oracle promote-ref mismatch"

# ================================================================ item 9: non-vacuity count proof
# Concrete call counts captured from the ordered fake logs at each happy path. A happy path that
# silently degenerated (early-exit branch, fake not reached) would show 0 here and FAIL the suite.
echo
echo "coverage counts (non-vacuity proof, captured from the ordered fake logs):"
count_proof() {   # count_proof <var-name> <min> <label>
  local value=${!1}
  echo "  $3: $value"
  if [ "$value" -ge "$2" ]; then ok "count proof: $3 (>= $2)"; else bad "count proof: $3 = $value, expected >= $2 (VACUOUS coverage)"; fi
}
count_proof IDEM_REPO_CALLS 1 "rotate idempotent: lakefs-repo.sh calls"
count_proof IDEM_NEW200_CALLS 1 "rotate idempotent: NEW HTTP-200 reads (CONTINUING branch)"
count_proof FRESH_BUCKET_PROOF_CALLS 1 "rotate fresh-create: bucket-absence proofs"
count_proof FRESH_REPO_CALLS 1 "rotate fresh-create: lakefs-repo.sh calls (create)"
count_proof FRESH_SEED_CALLS 1 "rotate fresh-create: seed calls (apply)"
count_proof FRESH_HOOKS_CALLS 1 "rotate fresh-create: hooks calls (apply)"
count_proof FRESH_BOOTSTRAP_CALLS 1 "rotate fresh-create: bootstrap calls (apply)"
count_proof FRESH_READONLY_CALLS 1 "rotate fresh-create: read-only calls (apply)"
count_proof DEL_REPO_DELETE_CALLS 1 "delete-old bucket-present: repository DELETEs"
count_proof DEL_WEED_CALLS 1 "delete-old bucket-present: weed shell deletes"
count_proof DEL_BUCKET_EXISTS_CALLS 2 "delete-old bucket-present: bucket-exists checks"
count_proof UNDO_WRITABLE_CALLS 1 "undo-read-only happy: writable calls"
count_proof ORACLE_RESUME_RESTORED 5 "oracle resume: MAIN CronJobs restored"
count_proof ORACLE_DEL_REPO 1 "oracle delete-old: repository DELETEs"
count_proof ORACLE_DEL_WEED 1 "oracle delete-old: weed shell deletes"
count_proof OCI_SUCCESS_CALLS 4 "oracle_copy_checks success: oci calls"

# ================================================================ F1–F6 (independent acceptance review)

# ---- F1: rollback with backup/ops ABSENT (local cluster) — NotFound must NOT print CRITICAL ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe   FAKE_NOTFOUND_REALISTIC=1   LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config"   bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# Simulate post-reactivation drift, then roll back. backup/ops CronJobs are ABSENT on local.
kubectl -n argocd patch application root --type merge -p "{"spec":{"syncPolicy":{"automated":{"prune":true}}}}" >/dev/null
kubectl -n ingest scale deployment writer --replicas=1 >/dev/null
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "F1: rollback rc=0 with backup/ops absent (NotFound skipped, not CRITICAL)"
assert_output "ROLLBACK complete" "F1: honest verified message"
if printf '%s' "$OUTPUT" | grep -q "CRITICAL"; then
  bad "F1: CRITICAL printed over a fully-paused state (dishonest)"
else
  ok "F1: no CRITICAL over a fully-paused state"
fi

# F1: a REAL patch error on a PRESENT CronJob still marks CRITICAL (unlike NotFound-skip).
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  FAKE_PATCH_FAIL=ingest/spool-retention LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "F1: real patch failure makes rollback CRITICAL"
assert_output "CRITICAL: rollback partially failed" "F1: real-error CRITICAL is explicit"
assert_output "cron:ingest/spool-retention" "F1: CRITICAL names the failed present CronJob"

# ---- F3: jobTemplate.spec.suspend:true does NOT false-prove CronJob spec.suspend ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
mkdir -p "$TMP/envs-f3/local/backup"
cat > "$TMP/envs-f3/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  schedule: "0 * * * *"
  jobTemplate:
    spec:
      suspend: true
YAML
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline   LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config"   ROTATION_ENVS_ROOT="$TMP/envs-f3"   bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
resume_finalize old new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "F3: jobTemplate.spec.suspend:true does NOT false-prove (refuses)"
assert_output "suspend" "F3: refusal names suspend"

# ---- F5: suspend with inline comment is accepted; malicious value refuses ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
mkdir -p "$TMP/envs-f5/local/backup" "$TMP/envs-f5/local/ops"
cat > "$TMP/envs-f5/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  suspend: true   # keep suspended during rotation
  schedule: "0 * * * *"
YAML
cat > "$TMP/envs-f5/local/ops/lake-restore-drill.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: lake-restore-drill
  namespace: ops
spec:
  suspend: true
  schedule: "0 * * * *"
YAML
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline   LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config"   ROTATION_ENVS_ROOT="$TMP/envs-f5"   bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
FILE=$(baseline_file old new)
verify_pre_git_suspend "$FILE" local' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0 "F5: suspend:true with inline comment is accepted"

# F5: malicious value refuses
cat > "$TMP/envs-f5/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  suspend: true; kubectl delete cronjob --all
  schedule: "0 * * * *"
YAML
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline   LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config"   ROTATION_ENVS_ROOT="$TMP/envs-f5"   bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
FILE=$(baseline_file old new)
verify_pre_git_suspend "$FILE" local' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "F5: malicious suspend value refuses"
assert_output "invalid 'true; kubectl delete cronjob --all'" "NIT-2: invalid value is printed raw, without a double prefix"
assert_output_lacks "INVALID:" "NIT-2: no duplicated INVALID prefix in the refusal"

# ---- Parser hardening: direct children after nested blocks, metadata nesting and duplicates ----
run_verify_git() {   # run_verify_git <search-roots>
  rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=mixed-baseline \
    LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
    ROTATION_ENVS_ROOT="$1" \
    bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
FILE=$(baseline_file old new)
verify_pre_git_suspend "$FILE" local' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
rm -rf "$TMP/envs-direct"; mkdir -p "$TMP/envs-direct/local/backup"
cat > "$TMP/envs-direct/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  jobTemplate:
    spec:
      suspend: false
  suspend: true   # direct child AFTER a nested block: this is the CronJob field
YAML
run_verify_git "$TMP/envs-direct"
assert_rc 0 "parser: direct spec.suspend after jobTemplate is accepted"
assert_output "Git proves suspend: true" "parser: nested jobTemplate suspend is ignored"

rm -rf "$TMP/envs-metadata"; mkdir -p "$TMP/envs-metadata/local/backup"
cat > "$TMP/envs-metadata/local/backup/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  labels:
    name: pg-backup
    namespace: backup
  name: another-job
  namespace: another-ns
spec:
  suspend: true
YAML
run_verify_git "$TMP/envs-metadata"
assert_rc 1 "parser: labels.name/namespace never impersonate metadata.name/namespace"
assert_output "no CronJob manifest matching" "parser: metadata mismatch refusal is clear"

rm -rf "$TMP/envs-duplicate"; mkdir -p "$TMP/envs-duplicate/local/a" "$TMP/envs-duplicate/local/b"
for d in a b; do
  cat > "$TMP/envs-duplicate/local/$d/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  suspend: true
YAML
done
run_verify_git "$TMP/envs-duplicate"
assert_rc 1 "parser: identical duplicate ns/name manifests refuse as ambiguous"
assert_output "multiple Git manifests" "parser: duplicate refusal is explicit"
assert_output "a/pg-backup.yaml" "NIT-1: duplicate refusal names the first manifest path"
assert_output "b/pg-backup.yaml" "NIT-1: duplicate refusal names the conflicting manifest path"

# ---- F6a: L4 — CronJob ABSENT in baseline but now PRESENT refuses ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe   LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config"   bash -c 'source "$1"
capture_baseline old new && pause_apply old new >/dev/null 2>&1
# A CronJob that was ABSENT in the baseline (backup/pg-backup on local) now EXISTS:
python3 - "$FAKE_STATE" <<"PY"
import json, os, sys
p = os.path.join(sys.argv[1], "cronjobs")
cj = json.load(open(p))
cj["backup/pg-backup"] = {"present": True, "suspend": False}
json.dump(cj, open(p, "w"))
PY
verify_pause_intact old new no' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "F6a/L4: CronJob ABSENT in baseline now present refuses"
assert_output "ABSENT in the pause baseline" "F6a/L4: refusal is clear"

# ---- F6f: M3 trailing-newline difference refuses (cmp byte-exact) ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
mkdir -p "$TMP/git-fixture/envs/local/lake"
# HEAD content WITH trailing newline; working tree WITHOUT -> cmp must detect the difference
printf 'LAKEFS_REPOSITORY=new
LAKE_BUCKET=new-bucket
' > "$TMP/git-fixture/envs/local/lake/lake.env"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe   LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config"   ROTATION_GIT_DIR="$TMP/git-fixture"   FAKE_GIT_HEAD_CONTENT='LAKEFS_REPOSITORY=new
LAKE_BUCKET=new-bucket'   bash -c 'source "$1"; ENV=local; sync_lake_config_narrow new new-bucket'   "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
# The fake git prints FAKE_GIT_HEAD_CONTENT without trailing newline (printf %s);
# the working tree file HAS a trailing newline -> cmp detects the difference -> refuse
assert_rc 1 "F6f: M3 trailing-newline difference refuses (cmp byte-exact)"
assert_log_lacks "apply -f -" "F6f: NO apply on trailing-newline mismatch"

# ---- LOW-3: flow-style CronJob metadata/spec refuses with its path; it cannot bypass duplicate guards ----
rm -rf "$TMP/envs-flow"; mkdir -p "$TMP/envs-flow/local/a" "$TMP/envs-flow/local/b"
cat > "$TMP/envs-flow/local/a/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec:
  suspend: true
YAML
cat > "$TMP/envs-flow/local/b/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata: {name: pg-backup, namespace: backup}
spec:
  suspend: false
YAML
run_verify_git "$TMP/envs-flow"
assert_rc 1 "LOW-3: flow-style metadata refuses instead of false-proving suspend"
assert_output "flow-style metadata" "LOW-3: flow-style metadata refusal is explicit"
assert_output "b/pg-backup.yaml" "LOW-3: refusal includes the manifest path"
assert_output_lacks "Git proves suspend: true" "LOW-3: flow-style duplicate cannot bypass the Git proof"

cat > "$TMP/envs-flow/local/b/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  name: pg-backup
  namespace: backup
spec: {suspend: false}
YAML
run_verify_git "$TMP/envs-flow"
assert_rc 1 "LOW-3: flow-style spec refuses instead of being ignored"
assert_output "flow-style spec" "LOW-3: flow-style spec refusal is explicit"
assert_output "b/pg-backup.yaml" "LOW-3: flow-style spec refusal includes the path"

cat > "$TMP/envs-flow/local/b/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  {name: pg-backup, namespace: backup}
spec:
  suspend: false
YAML
run_verify_git "$TMP/envs-flow"
assert_rc 1 "LOW-3: next-line flow-style metadata refuses beside a valid proof"
assert_output "flow-style metadata" "LOW-3: next-line flow metadata is detected"
assert_output "b/pg-backup.yaml" "LOW-3: next-line flow refusal includes the path"
assert_output_lacks "Git proves suspend: true" "LOW-3: next-line flow duplicate cannot bypass the proof"

cat > "$TMP/envs-flow/local/b/pg-backup.yaml" <<'YAML'
apiVersion: batch/v1
kind: CronJob
metadata:
  namespace: backup
spec:
  suspend: false
YAML
run_verify_git "$TMP/envs-flow"
assert_rc 1 "LOW-3: unidentifiable CronJob doc refuses instead of disappearing"
assert_output "metadata.name is missing or uses an unsupported shape" "LOW-3: missing parseable name is explicit"
assert_output "b/pg-backup.yaml" "LOW-3: unidentifiable doc refusal includes the path"

# ---- LOW-1: root read-back error is an explicit CRITICAL, never silent or false "verified" ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
export FAKE_ROOT_READBACK_FAIL=1
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "LOW-1: root read-back error refuses the rollback"
assert_output "CRITICAL: rollback read-back of argocd/root failed — pause unverified" "LOW-1: root read error is explicit"
assert_output_lacks "ROLLBACK complete" "LOW-1: no false verified-complete message after root read error"

# ---- LOW-1/read-back: every deployment must read exactly zero; API error is CRITICAL ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
export FAKE_DEPLOYMENT_READ_FAIL=ingest/writer
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "rollback read-back: deployment API error refuses"
assert_output "CRITICAL: rollback read-back of deployment ingest/writer failed — pause unverified" "rollback read-back: deployment error names the ref"
assert_output_lacks "ROLLBACK complete" "rollback read-back: no completion claim after deployment read error"

# ---- LOW-1/read-back: a non-zero deployment read-back is CRITICAL even if scale returned success ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
export FAKE_DEPLOYMENT_READ_VALUE_REF=ingest/writer
export FAKE_DEPLOYMENT_READ_VALUE=7
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "rollback read-back: non-zero deployment refuses"
assert_output "deployment ingest/writer has replicas='7', expected 0" "rollback read-back: non-zero value is reported exactly"
assert_output_lacks "ROLLBACK complete" "rollback read-back: no completion claim for non-zero deployment"

# ---- LOW-2: CronJob read error is UNKNOWN; no blind patch and no false NotFound CRITICAL ----
rm -rf "$FAKE_STATE"; mkdir -p "$FAKE_STATE"; : > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_SCENARIO=safe \
  FAKE_NOTFOUND_REALISTIC=1 LAKEFS_ROTATE_ENV=local LAKEFS_ROTATE_STATE_DIR="$FAKE_STATE/baselines" KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"
capture_baseline old new >/dev/null 2>&1
# backup/lake-sync is ABSENT locally; make its structured read fail only during rollback.
export FAKE_CRONJOB_READ_FAIL=backup/lake-sync
FILE=$(baseline_file old new)
finalize_rollback old new "$FILE"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 1 "LOW-2: CronJob read error refuses as unknown"
assert_output "read:backup/lake-sync" "LOW-2: CRITICAL names the unread CronJob as a read failure"
assert_log_lacks "patch cronjob lake-sync" "LOW-2: NO blind patch after a CronJob read error"
assert_output_lacks "cron:backup/lake-sync" "LOW-2: no false patch/NotFound CRITICAL for the unread CronJob"

# ================================================================ summary
echo
echo "passed: $PASS, failed: $FAIL"
[ "$FAIL" -eq 0 ] || exit 1
echo "lakefs-rotate tests: OK"
