#!/usr/bin/env bash
# Offline behavioral tests for scripts/bootstrap-empty-cluster-paused.sh (v3, after review round v2:
# MEDIUM-1 fresh vacuity outside kube-system vs inventory mode on retry; MEDIUM-2 ReplicaSet orphan /
# no-Deployment-owner ownership; MEDIUM-3 restore-secret coverage derived from the restore scripts;
# LOW-5 all-secretRefs cross-check; LOW-6 portable awk; extra tests automated:{} and Complete-Job-with-
# Running-pod). STATEFUL fake kubectl + fake helm (JSON state, FAKE_ERRORS with :N/:once counters,
# FAKE_INJECT_POD/JOB, ordered event log). No cluster, no cloud, no network: `kubectl kustomize` is
# delegated to the REAL kubectl (local render), so the checked-in kustomizations are exercised for real.
# The fake emits realistic `-o json` listings (ownerReferences, conditions, daemonsets), so the script's
# STRUCTURED evaluator (JSON + ownerReferences, rigid schema, fresh/inventory modes) is tested end to end.
# Proves from the event log AND final state (not grep-only): pre-mutation guard refusals with ZERO
# APPLY/HELM/SCALE/PATCH; no writer Deployment/Job/CronJob ever applied; no automated sync ever applied
# (including automated:{}); registration before provisioning; restore-secret coverage (every wait_secret of
# the restore path is waited and present, or no banner); normal Argo/ESO/Postgres/kube-system pods do NOT
# false-positive; neutral failure messages (no unverified pause claims); PAUSED banner only after all checks.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SCRIPT="$ROOT/scripts/bootstrap-empty-cluster-paused.sh"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/override"

bash -n "$SCRIPT" || { echo "bash -n failed on $SCRIPT" >&2; exit 1; }

REAL_KUBECTL=$(command -v kubectl)
# The writer inventory, derived exactly like the script under test does (single source of truth).
WRITERS=$(sed -n 's/^WRITERS="\(.*\)"$/\1/p' "$ROOT/scripts/restore-mode.sh")
[ -n "$WRITERS" ] || { echo "cannot derive WRITERS from restore-mode.sh" >&2; exit 1; }
# The restore wait_secret inventory, derived exactly like the script under test does.
RESTORE_SCRIPTS="$ROOT/scripts/restore-databases.sh $ROOT/scripts/bootstrap-postgres-ingest.sh $ROOT/scripts/bootstrap-postgres-serving.sh $ROOT/scripts/bootstrap-postgres-despesas.sh"
grep -hE '^[[:space:]]*wait_secret [a-z0-9-]+ [a-z0-9-]+' $RESTORE_SCRIPTS | awk '{print $2 "/" $3}' | sort -u > "$TMP/expected-waits.txt"
[ -s "$TMP/expected-waits.txt" ] || { echo "cannot derive expected restore waits" >&2; exit 1; }
# v4: mlflow/mlflow is CONDITIONAL per cluster (mirrors restore-databases.sh) — the fresh-oracle variant excludes it.
grep -vx 'mlflow/mlflow' "$TMP/expected-waits.txt" > "$TMP/expected-waits-oracle.txt" || true

# ---------------------------------------------------------------- static review assertions
# (5 from round v2) the directly-applied manifests must contain no Jobs/CronJobs/initContainers/hooks.
[ "$(grep -c '^kind:' "$ROOT/platform/k8s/00-namespaces.yaml")" = "$(grep -c '^kind: Namespace$' "$ROOT/platform/k8s/00-namespaces.yaml")" ] \
  || { echo "00-namespaces.yaml contains non-Namespace kinds" >&2; exit 1; }
if grep -nE '^kind: (Job|CronJob)$|initContainers:|argocd\.argoproj\.io/hook|lifecycle:' \
     "$ROOT/platform/k8s/00-namespaces.yaml" "$ROOT/platform/k8s/postgres/postgres.yaml" "$ROOT/platform/k8s/postgres/priorityclass.yaml"; then
  echo "forbidden Job/initContainers/hook found in a directly-applied manifest" >&2; exit 1
fi
grep -q 'docker-entrypoint-initdb.d' "$ROOT/platform/k8s/postgres/postgres.yaml" \
  || { echo "postgres.yaml no longer mounts the initdb ConfigMap — update the design doc finding" >&2; exit 1; }
# (3 from round v2) the ERR backstop must be NEUTRAL.
TRAP_LINE=$(grep -n "^trap 'echo \"ABORTED" "$SCRIPT" | head -1)
[ -n "$TRAP_LINE" ] || { echo "ERR backstop trap not found" >&2; exit 1; }
printf '%s\n' "$TRAP_LINE" | grep -q 'no ready state was declared' || { echo "backstop is not neutral" >&2; exit 1; }
if printf '%s\n' "$TRAP_LINE" | grep -q 'PAUSED'; then echo "backstop claims PAUSED — false-claim risk" >&2; exit 1; fi
echo "ok S0: static review assertions (manifests clean; initdb ConfigMap documented; neutral backstop)"

# ---------------------------------------------------------------- fake kubectl (stateful, python3, JSON listings)
cat > "$TMP/bin/kubectl" <<'PY'
#!/usr/bin/env python3
"""Stateful fake kubectl v3. JSON state + FAKE_ERRORS (:N/:once counters, per-secret :N) + pod/job injection
+ ordered event log. Emits realistic `-o json` listings (ownerReferences, conditions, daemonsets).
`kustomize` is delegated to the real kubectl (local render). Unknown commands fail closed."""
import json
import os
import re
import subprocess
import sys

args = sys.argv[1:]
log_path = os.environ.get("FAKE_LOG")
state_path = os.environ["FAKE_STATE"]
with open(state_path) as fh:
    state = json.load(fh)


def log(line):
    if log_path:
        with open(log_path, "a") as fh:
            fh.write(line + "\n")


def save():
    tmp = state_path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(state, fh, indent=1, sort_keys=True)
    os.replace(tmp, state_path)


def fail(msg, key=None):
    log("FAIL " + (key or msg))
    print("simulated API error: %s" % msg, file=sys.stderr)
    save()
    raise SystemExit(1)


errors = set(e for e in os.environ.get("FAKE_ERRORS", "").split(",") if e)


def injected(base):
    if base in errors:
        return True, 0
    for e in errors:
        if e.startswith(base + ":"):
            suf = e[len(base) + 1:]
            if suf == "once":
                return False, 1
            if suf.isdigit():
                return False, int(suf)
    return False, 0


def count_call(base):
    always, nth = injected(base)
    counters = state.setdefault("cmdCounters", {})
    counters[base] = counters.get(base, 0) + 1
    n = counters[base]
    save()
    if always or (nth and n == nth):
        fail("injected error (%s call %d)" % (base, n), base)
    return n


def opt(flag, default=""):
    if flag in args:
        i = args.index(flag)
        if i + 1 < len(args):
            return args[i + 1]
    return default


def jsonpath_arg():
    return next((a for a in args if a.startswith("jsonpath=")), "")


def as_json():
    return "-o" in args and args[args.index("-o") + 1] == "json"


def split_key(key):
    ns, _, name = key.partition("/")
    return ns, name


if args and args[0] == "kustomize":
    log("KUSTOMIZE " + " ".join(args[1:]))
    proc = subprocess.run([os.environ["FAKE_REAL_KUBECTL"]] + args, capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    raise SystemExit(proc.returncode)

if args[:2] == ["config", "current-context"]:
    if "current-context" in errors:
        fail("current-context", "current-context")
    ctx = state.get("currentContext", "fake-context")
    log("CONTEXT " + ctx)
    print(ctx)
    raise SystemExit(0)

if args[:2] == ["get", "nodes"]:
    count_call("get-nodes")
    log("NODE " + state.get("nodeName", "fake-node"))
    print(state.get("nodeName", "fake-node"))
    raise SystemExit(0)

i = next((k for k, a in enumerate(args) if a in ("get", "apply")), None)
if i is None:
    fail("unexpected-args: " + " ".join(args), "unexpected")
verb = args[i]
ns = opt("-n")
resource = args[i + 1] if i + 1 < len(args) else ""
name = ""
if i + 2 < len(args) and not args[i + 2].startswith("-"):
    name = args[i + 2]
jp = jsonpath_arg()
ignore_not_found = "--ignore-not-found" in args
want_json = as_json()

# ------------------------------------------------------------------ apply
if verb == "apply":
    path = opt("-f")
    if not path:
        fail("apply without -f", "unexpected")
    with open(path) as fh:
        text = fh.read()
    log("APPLY-FILE " + path)
    inject_on = os.environ.get("FAKE_INJECT_ON", "")
    inject_pod = os.environ.get("FAKE_INJECT_POD", "")
    inject_job = os.environ.get("FAKE_INJECT_JOB", "")
    docs = re.split(r"^---\s*$", text, flags=re.M)
    for doc in docs:
        if not doc.strip():
            continue
        m = re.search(r"^kind:\s*(\S+)\s*$", doc, re.M)
        kind = m.group(1) if m else "?"
        m = re.search(r"^  name:\s*(\S+)\s*$", doc, re.M)
        name = m.group(1) if m else "?"
        m = re.search(r"^  namespace:\s*(\S+)\s*$", doc, re.M)
        dns = m.group(1) if m else ""
        automated = bool(re.search(r"^\s+automated:", doc, re.M))
        key = "%s/%s" % (kind, name)
        if "apply" in errors or ("apply:" + key) in errors:
            log("APPLY-FAIL %s %s/%s" % (kind, dns, name))
            fail("injected apply error on " + key, "apply:" + key)
        if kind == "Application":
            state.setdefault("applications", {})[name] = {"automated": automated}
        elif kind == "ApplicationSet":
            state.setdefault("applicationsets", {})[name] = {"automated": automated}
        elif kind == "AppProject":
            state.setdefault("appprojects", {})[name] = True
        elif kind == "Namespace":
            state.setdefault("namespaces", {})[name] = True
        elif kind == "ClusterSecretStore":
            state.setdefault("clustersecretstores", {})[name] = True
        elif kind == "ExternalSecret":
            state.setdefault("externalsecrets", {})["%s/%s" % (dns, name)] = True
        elif kind == "StatefulSet":
            state.setdefault("statefulsets", {})["%s/%s" % (dns, name)] = {"replicas": 1, "statusReplicas": 1}
            if name == "postgres":
                pods = state.setdefault("pods", [])
                if not any(p.get("name") == "postgres-0" for p in pods):
                    pods.append({"namespace": dns, "name": "postgres-0", "phase": "Running",
                                 "owners": [{"kind": "StatefulSet", "name": "postgres"}],
                                 "labels": {"app": "postgres"}})
        elif kind == "Deployment":
            state.setdefault("deployments", {})["%s/%s" % (dns, name)] = {"replicas": 1, "statusReplicas": 1}
        elif kind == "Job":
            state.setdefault("jobs", []).append({"namespace": dns, "name": name, "active": 1})
        elif kind == "CronJob":
            state.setdefault("cronjobs", {})["%s/%s" % (dns, name)] = {"suspend": False}
        else:
            state.setdefault("applied", []).append("%s %s/%s" % (kind, dns, name))
        log("APPLY %s %s/%s automated=%s" % (kind, dns, name, "yes" if automated else "no"))
        if not state.get("injected") and (inject_pod or inject_job):
            if not inject_on or key == inject_on:
                if inject_pod:
                    state.setdefault("pods", []).append(json.loads(inject_pod))
                    log("INJECT pod " + inject_pod)
                if inject_job:
                    state.setdefault("jobs", []).append(json.loads(inject_job))
                    log("INJECT job " + inject_job)
                state["injected"] = True
    save()
    raise SystemExit(0)

# ------------------------------------------------------------------ get
if resource in ("namespace", "ns"):
    count_call("get-namespace")
    present = name in state.get("namespaces", {})
    log("GET namespace %s %s" % (name, "present" if present else "absent"))
    if present:
        print(name)
        raise SystemExit(0)
    if ignore_not_found:
        raise SystemExit(0)
    fail("namespace %s not found" % name, "get-namespace")

if resource == "applications":
    count_call("get-applications")
    if "argocd" not in state.get("namespaces", {}):
        log("GET applications argocd error=no-namespace")
        fail("namespace argocd not found", "get-applications")
    if not state.get("argocdInstalled"):
        log("GET applications argocd error=no-crd")
        fail("the server could not find the requested resource (CRD not established)", "get-applications")
    apps = state.get("applications", {})
    if want_json:
        items = []
        for n, a in apps.items():
            av = a.get("automated")
            if av is True:
                sp = {"automated": {"prune": True, "selfHeal": True}}
            elif av == "empty":
                sp = {"automated": {}}          # automated:{} — present and not null => enabled
            else:
                sp = {}
            items.append({"metadata": {"name": n, "namespace": "argocd"}, "spec": {"syncPolicy": sp}})
        log("GET applications json n=%d" % len(items))
        print(json.dumps({"items": items}))
    elif jp:
        log("GET applications names n=%d" % len(apps))
        for n in apps:
            print(n)
    else:
        log("GET applications plain n=%d" % len(apps))
    raise SystemExit(0)

if resource == "application":
    count_call("get-application")
    ans = ns or "argocd"
    if ans not in state.get("namespaces", {}):
        log("GET application %s absent(no-namespace)" % name)
        if ignore_not_found:
            raise SystemExit(0)
        fail("namespace %s not found" % ans, "get-application")
    apps = state.get("applications", {})
    if name not in apps:
        log("GET application %s missing" % name)
        if ignore_not_found:
            raise SystemExit(0)
        fail("application %s not found" % name, "get-application")
    log("GET application %s present" % name)
    print(name)
    raise SystemExit(0)

if resource == "deployment":
    # singular read, mirrors restore-databases.sh's mlflow detection command
    count_call("get-deployment")
    dkey = "%s/%s" % (ns, name)
    if ns not in state.get("namespaces", {}):
        log("GET deployment %s absent(no-namespace)" % dkey)
        if ignore_not_found:
            raise SystemExit(0)
        fail("namespace %s not found" % ns, "get-deployment")
    if dkey in state.get("deployments", {}):
        log("GET deployment %s present" % dkey)
        print(name)
        raise SystemExit(0)
    log("GET deployment %s absent" % dkey)
    if ignore_not_found:
        raise SystemExit(0)
    fail("deployment %s not found" % dkey, "get-deployment")

if resource == "applicationsets":
    count_call("get-applicationsets")
    if "argocd" not in state.get("namespaces", {}):
        fail("namespace argocd not found", "get-applicationsets")
    if not state.get("argocdInstalled"):
        fail("CRD not established", "get-applicationsets")
    sets = state.get("applicationsets", {})
    if want_json:
        items = []
        for n, s in sets.items():
            av = s.get("automated")
            sp = {"automated": {"prune": True, "selfHeal": True}} if av is True else (
                {"automated": {}} if av == "empty" else {})
            items.append({"metadata": {"name": n, "namespace": "argocd"},
                          "spec": {"template": {"spec": {"syncPolicy": sp}}}})
        log("GET applicationsets json n=%d" % len(items))
        print(json.dumps({"items": items}))
    else:
        log("GET applicationsets n=%d" % len(sets))
    raise SystemExit(0)

if resource in ("deployments", "statefulsets", "daemonsets"):
    count_call("get-" + resource)
    if not want_json:
        fail("unexpected non-json listing of " + resource, "unexpected")
    store = state.get(resource, {})
    items = []
    for key, d in store.items():
        kns, kname = split_key(key)
        item = {"metadata": {"name": kname, "namespace": kns}, "spec": {}, "status": {}}
        if d.get("replicas") is not None:
            item["spec"]["replicas"] = d["replicas"]
        if d.get("statusReplicas") is not None:
            item["status"]["replicas"] = d["statusReplicas"]
        items.append(item)
    log("GET %s json n=%d" % (resource, len(items)))
    print(json.dumps({"items": items}))
    raise SystemExit(0)

if resource == "replicasets":
    count_call("get-replicasets")
    if not want_json:
        fail("unexpected non-json listing of replicasets", "unexpected")
    items = []
    for key, rs in state.get("replicasets", {}).items():
        kns, kname = split_key(key)
        item = {"metadata": {"name": kname, "namespace": kns}}
        if rs.get("deployment"):
            item["metadata"]["ownerReferences"] = [{"kind": "Deployment", "name": rs["deployment"]}]
        items.append(item)
    log("GET replicasets json n=%d" % len(items))
    print(json.dumps({"items": items}))
    raise SystemExit(0)

if resource == "cronjobs":
    count_call("get-cronjobs")
    if not want_json:
        fail("unexpected non-json listing of cronjobs", "unexpected")
    items = []
    for key, cj in state.get("cronjobs", {}).items():
        kns, kname = split_key(key)
        spec = {}
        if cj.get("suspend") is not None:
            spec["suspend"] = cj["suspend"]
        items.append({"metadata": {"name": kname, "namespace": kns}, "spec": spec})
    log("GET cronjobs json n=%d" % len(items))
    print(json.dumps({"items": items}))
    raise SystemExit(0)

if resource == "jobs":
    count_call("get-jobs")
    if not want_json:
        fail("unexpected non-json listing of jobs", "unexpected")
    items = []
    for j in state.get("jobs", []):
        spec = {}
        if j.get("suspend") is not None:
            spec["suspend"] = j["suspend"]
        status = {}
        if j.get("active") is not None:
            status["active"] = j["active"]
        conds = []
        if j.get("complete") == "True":
            conds.append({"type": "Complete", "status": "True"})
        if j.get("failedCondition") == "True":
            conds.append({"type": "Failed", "status": "True"})
        if conds:
            status["conditions"] = conds
        items.append({"metadata": {"name": j["name"], "namespace": j["namespace"]},
                      "spec": spec, "status": status})
    log("GET jobs json n=%d" % len(items))
    print(json.dumps({"items": items}))
    raise SystemExit(0)

if resource == "pods":
    count_call("get-pods")
    if not want_json:
        fail("unexpected non-json listing of pods", "unexpected")
    items = []
    for p in state.get("pods", []):
        meta = {"name": p["name"], "namespace": p["namespace"]}
        if p.get("labels"):
            meta["labels"] = p["labels"]
        if p.get("owners"):
            meta["ownerReferences"] = [{"kind": o["kind"], "name": o["name"]} for o in p["owners"]]
        item = {"metadata": meta, "status": {}}
        if p.get("phase") is not None:
            item["status"]["phase"] = p["phase"]
        items.append(item)
    log("GET pods json n=%d" % len(items))
    print(json.dumps({"items": items}))
    raise SystemExit(0)

if resource == "secret":
    key = "%s/%s" % (ns, name)
    # per-key injection: exact always-fail, or :N / :once nth-call fail (LOW/MEDIUM test hooks)
    if ("get-secret:" + key) in errors:
        log("GET secret %s error" % key)
        fail("injected get-secret error " + key, "get-secret")
    nth = 0
    for e in errors:
        prefix = "get-secret:" + key + ":"
        if e.startswith(prefix):
            suf = e[len(prefix):]
            nth = 1 if suf == "once" else (int(suf) if suf.isdigit() else 0)
    counters = state.setdefault("cmdCounters", {})
    ckey = "get-secret:" + key
    counters[ckey] = counters.get(ckey, 0) + 1
    if nth and counters[ckey] == nth:
        save()
        log("GET secret %s error (call %d)" % (key, nth))
        fail("injected get-secret error %s call %d" % (key, nth), "get-secret")
    state["secretGets"] = state.get("secretGets", 0) + 1
    delay = int(os.environ.get("FAKE_SECRET_DELAY", "0") or 0)
    if delay and state["secretGets"] >= delay:
        state.setdefault("secrets", {})[key] = True   # the secret arrives just in time
    save()
    present = key in state.get("secrets", {})
    log("GET secret %s %s" % (key, "present" if present else "missing"))
    raise SystemExit(0 if present else 1)

if resource == "pod" and name == "postgres-0":
    count_call("get-pod")
    pods = state.get("pods", [])
    if not any(p.get("name") == "postgres-0" and p.get("namespace") == ns for p in pods):
        log("GET pod %s/%s missing" % (ns, name))
        fail("pod postgres-0 not found", "get-pod")
    state["postgresGets"] = state.get("postgresGets", 0) + 1
    save()
    delay = int(os.environ.get("FAKE_POD_READY_DELAY", "1") or 0)
    ready = state["postgresGets"] > delay
    log("GET pod %s/%s ready=%s" % (ns, name, ready))
    print("True" if ready else "False")
    raise SystemExit(0)

fail("unexpected-resource: " + resource, "unexpected")
PY

# ---------------------------------------------------------------- fake helm (stateful, realistic workloads)
cat > "$TMP/bin/helm" <<'PY'
#!/usr/bin/env python3
"""Stateful fake helm v3: ordered event log + release/namespace state + realistic workload pods
(Deployment -> ReplicaSet -> pod with ownerReferences) so the structured evaluator is proven not to
false-positive on normal Argo CD / ESO pods. FAKE_ERRORS injection included."""
import json
import os
import sys

args = sys.argv[1:]
log_path = os.environ.get("FAKE_LOG")
state_path = os.environ["FAKE_STATE"]
with open(state_path) as fh:
    state = json.load(fh)


def log(line):
    if log_path:
        with open(log_path, "a") as fh:
            fh.write(line + "\n")


def save():
    tmp = state_path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(state, fh, indent=1, sort_keys=True)
    os.replace(tmp, state_path)


def add_workload(namespace, app):
    deps = state.setdefault("deployments", {})
    rss = state.setdefault("replicasets", {})
    pods = state.setdefault("pods", [])
    dep_key = "%s/%s" % (namespace, app)
    rs_name = "%s-7c9f8" % app
    rs_key = "%s/%s" % (namespace, rs_name)
    pod_name = "%s-x2v" % rs_name
    if dep_key not in deps:
        deps[dep_key] = {"replicas": 1, "statusReplicas": 1}
    if rs_key not in rss:
        rss[rs_key] = {"deployment": app}
    if not any(p.get("name") == pod_name for p in pods):
        pods.append({"namespace": namespace, "name": pod_name, "phase": "Running",
                     "owners": [{"kind": "ReplicaSet", "name": rs_name}],
                     "labels": {"app": app}})


log("HELM " + " ".join(args))
errors = set(e for e in os.environ.get("FAKE_ERRORS", "").split(",") if e)

if args and args[0] == "repo":
    raise SystemExit(1 if "helm" in errors else 0)

if args[:2] == ["upgrade", "--install"]:
    release = args[2]
    if "helm" in errors or ("helm:" + release) in errors:
        log("HELM-FAIL " + release)
        print("simulated helm error on release %s" % release, file=sys.stderr)
        save()
        raise SystemExit(1)
    ns = ""
    if "--namespace" in args:
        ns = args[args.index("--namespace") + 1]
    state.setdefault("helmReleases", {})[release] = True
    if "--create-namespace" in args and ns:
        state.setdefault("namespaces", {})[ns] = True
    if release == "argocd":
        state["argocdInstalled"] = True
        add_workload("argocd", "argocd-server")
        add_workload("argocd", "argocd-application-controller")
    if release == "external-secrets":
        state["esoInstalled"] = True
        add_workload("external-secrets", "external-secrets")
    save()
    raise SystemExit(0)

log("HELM-UNEXPECTED " + " ".join(args))
save()
raise SystemExit(1)
PY
chmod +x "$TMP/bin/kubectl" "$TMP/bin/helm"

export FAKE_LOG="$TMP/events.log"
export FAKE_STATE="$TMP/state.json"
export FAKE_REAL_KUBECTL="$REAL_KUBECTL"
: > "$FAKE_LOG"

# ---------------------------------------------------------------- helpers
fresh_state() { # empty cluster; optional extra JSON merged in
  local extra='{}'
  [ $# -ge 1 ] && extra="$1"
  python3 - "$FAKE_STATE" "$extra" <<'PY'
import json, sys
state = {
    "currentContext": "fake-context",
    "nodeName": "fake-node",
    "namespaces": {}, "applications": {}, "applicationsets": {}, "appprojects": {},
    "deployments": {}, "statefulsets": {}, "daemonsets": {}, "replicasets": {}, "cronjobs": {},
    "jobs": [], "pods": [], "secrets": {},
    "clustersecretstores": {}, "externalsecrets": {}, "applied": [],
    "argocdInstalled": False, "esoInstalled": False, "helmReleases": {},
    "secretGets": 0, "postgresGets": 0, "cmdCounters": {}, "injected": False,
}
state.update(json.loads(sys.argv[2]))
with open(sys.argv[1], "w") as fh:
    json.dump(state, fh, indent=1, sort_keys=True)
PY
  : > "$FAKE_LOG"
}

# The full required restore-secret set (data/* + every wait_secret of the restore path + secret zero).
REQUIRED_LOCAL="data/postgres-auth data/seaweedfs-auth data/seaweedfs-s3-config data/lakefs-auth
airflow/airflow-metadata airflow/serving-db openmetadata/openmetadata-db mlflow/mlflow
ingest/ingest-db monitoring/grafana-live monitoring/grafana-serving despesas/despesas
external-secrets/oci-eso-reader"
REQUIRED_ORACLE="data/postgres-auth data/seaweedfs-auth data/seaweedfs-s3-config data/lakefs-auth
airflow/airflow-metadata airflow/serving-db openmetadata/openmetadata-db
ingest/ingest-db monitoring/grafana-live monitoring/grafana-serving despesas/despesas"

seed_secrets() { # <space-separated ns/name list>
  python3 - "$FAKE_STATE" $1 <<'PY'
import json, os, sys
state = json.load(open(sys.argv[1]))
for k in sys.argv[2:]:
    state.setdefault("secrets", {})[k] = True
tmp = sys.argv[1] + ".tmp"
json.dump(state, open(tmp, "w"), indent=1, sort_keys=True)
os.replace(tmp, sys.argv[1])
PY
}

run_boot() { # <args...>; env passthrough: FAKE_*, BOOTSTRAP_ESO_LOCAL_KEY_SCRIPT, BOOTSTRAP_SECRET_STORE(, _DIR)
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" \
    FAKE_REAL_KUBECTL="$FAKE_REAL_KUBECTL" FAKE_ERRORS="${FAKE_ERRORS:-}" \
    FAKE_SECRET_DELAY="${FAKE_SECRET_DELAY:-}" FAKE_POD_READY_DELAY="${FAKE_POD_READY_DELAY:-}" \
    FAKE_INJECT_POD="${FAKE_INJECT_POD:-}" FAKE_INJECT_JOB="${FAKE_INJECT_JOB:-}" FAKE_INJECT_ON="${FAKE_INJECT_ON:-}" \
    BOOTSTRAP_ESO_LOCAL_KEY_SCRIPT="${BOOTSTRAP_ESO_LOCAL_KEY_SCRIPT:-}" \
    BOOTSTRAP_SECRET_STORE="${BOOTSTRAP_SECRET_STORE:-}" \
    BOOTSTRAP_SECRET_STORE_DIR="${BOOTSTRAP_SECRET_STORE_DIR:-}" \
    KUBECONFIG="$TMP/config" BOOTSTRAP_WAIT_ATTEMPTS=3 BOOTSTRAP_WAIT_SLEEP=0 \
    "$SCRIPT" "$@" 2>&1)
  RC=$?
  set -e
}

state_get() { # <dotted.path>: prints the value as JSON
  python3 - "$FAKE_STATE" "$1" <<'PY'
import json, sys
cur = json.load(open(sys.argv[1]))
for part in sys.argv[2].split("."):
    cur = cur[part]
print(json.dumps(cur))
PY
}

assert_rc() {
  [ "$RC" -eq "$1" ] || { echo "expected rc=$1, got $RC: $OUTPUT" >&2; exit 1; }
}
assert_output() {
  grep -F "$1" <<< "$OUTPUT" >/dev/null || { echo "missing '$1' in: $OUTPUT" >&2; exit 1; }
}
assert_no_output() {
  if grep -F "$1" <<< "$OUTPUT" >/dev/null; then echo "unexpected '$1' in: $OUTPUT" >&2; exit 1; fi
}
assert_no_pause_claim() {
  assert_no_output "STATE: PAUSED"
  assert_no_output "remains PAUSED"
  assert_no_output "stays PAUSED"
}
assert_log() {
  grep -F "$1" "$FAKE_LOG" >/dev/null || { echo "missing '$1' in event log" >&2; exit 1; }
}
assert_no_log() {
  if grep -F "$1" "$FAKE_LOG" >/dev/null; then echo "unexpected '$1' in event log" >&2; exit 1; fi
}
assert_no_log_re() {
  if grep -E "$1" "$FAKE_LOG" >/dev/null; then echo "unexpected /$1/ in event log:" >&2; grep -E "$1" "$FAKE_LOG" >&2; exit 1; fi
}
assert_zero_mutations() {
  assert_no_log "APPLY "
  assert_no_log "APPLY-FILE"
  assert_no_log "APPLY-FAIL"
  assert_no_log "HELM"
  assert_no_log_re "^(SCALE|PATCH) "
}
log_line() { grep -nF "$1" "$FAKE_LOG" | head -1 | cut -d: -f1; }
count_log() { grep -cF "$1" "$FAKE_LOG" || true; }
assert_order() {
  local a b
  a=$(log_line "$1"); b=$(log_line "$2")
  [ -n "$a" ] && [ -n "$b" ] || { echo "order assert: missing pattern ('$1' line $a, '$2' line $b)" >&2; exit 1; }
  [ "$a" -lt "$b" ] || { echo "order violated: '$1' (line $a) not before '$2' (line $b)" >&2; exit 1; }
}
assert_state_empty() {
  local v
  v=$(state_get "$1")
  [ "$v" = "{}" ] || [ "$v" = "[]" ] || { echo "state $1 not empty: $v" >&2; exit 1; }
}
app_count() {
  state_get applications | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))'
}

# ================================================================== S1: CLI validation
set +e
OUTPUT=$("$SCRIPT" 2>&1); RC=$?
set -e
assert_rc 2; assert_output "usage:"
set +e
OUTPUT=$(KUBECONFIG="$TMP/config" "$SCRIPT" --environment bogus --context fake-context 2>&1); RC=$?
set -e
assert_rc 2; assert_output "must be local or oracle"
set +e
OUTPUT=$(KUBECONFIG="$TMP/config" "$SCRIPT" --environment local 2>&1); RC=$?
set -e
assert_rc 2; assert_output "usage:"
set +e
OUTPUT=$(env -u KUBECONFIG "$SCRIPT" --environment local --context fake-context 2>&1); RC=$?
set -e
assert_rc 1; assert_output "KUBECONFIG is not set"
echo "ok S1: CLI validation (usage, bad environment, missing --context, unset KUBECONFIG)"

# ================================================================== S2: context mismatch refuses, zero mutations
fresh_state '{"currentContext": "other-context"}'
run_boot --environment local --context fake-context --apply
assert_rc 1; assert_output "refusing (fail-closed)"
assert_zero_mutations
assert_no_pause_claim
echo "ok S2: context mismatch refuses fail-closed with zero mutations and no pause claim"

# ================================================================== S3: dry-run local — plan incl. restore-secret coverage, ZERO mutations
fresh_state
run_boot --environment local --context fake-context
assert_rc 0
assert_output "DRY-RUN: no mutation performed"
assert_output "helm upgrade --install external-secrets"
assert_output "2.15.0"
assert_output "pre-mutation structured guard"
assert_output "external-secrets/oci-eso-reader (derived from scripts/eso-local-key.sh"
assert_output "12 docs covering all 12 required secrets"
assert_output "MLFLOW_REQUIRED=yes"
assert_output "Application mlflow in paused render"
assert_output "mlflow/mlflow"
assert_output "ingest/ingest-db"
assert_log "KUSTOMIZE"
assert_log "GET pods json"
assert_zero_mutations
assert_state_empty applications
assert_state_empty namespaces
echo "ok S3: dry-run local prints the plan (guard, derived secret zero, restore-secret coverage) and mutates nothing"

# ================================================================== S4: dry-run oracle fresh — mlflow NOT required (conditional), plan passes, zero mutations
fresh_state
run_boot --environment oracle --context fake-context
assert_rc 0
assert_output "DRY-RUN: no mutation performed"
assert_output "MLFLOW_REQUIRED=no"
assert_output "instance principal (validated in the ClusterSecretStore)"
assert_output "11 docs covering all 11 required secrets"
assert_no_output "mlflow/mlflow"
assert_zero_mutations
echo "ok S4: oracle fresh dry-run passes without mlflow (conditional per cluster), zero mutations"

# ================================================================== S4b: oracle dry-run with a paused Application mlflow already present — mlflow becomes required and unmapped => refuse
fresh_state '{"namespaces": {"argocd": true}, "argocdInstalled": true,
             "applications": {"mlflow": {"automated": false}}}'
run_boot --environment oracle --context fake-context
assert_rc 1
assert_output "MLFLOW_REQUIRED=yes"
assert_output "Application mlflow present in argocd"
assert_output "mlflow/mlflow"
assert_output "NO ExternalSecret manifest"
assert_zero_mutations
assert_no_pause_claim
echo "ok S4b: oracle dry-run with a paused Application mlflow present refuses (mlflow required, no manifest)"

# ================================================================== S5: happy path local --apply (full restore-secret coverage)
fresh_state
seed_secrets "$REQUIRED_LOCAL"
run_boot --environment local --context fake-context --apply
assert_rc 0
assert_output "STATE: PAUSED"
assert_output "no active writer Job or writer pod"
assert_output "all 12 restore-required secrets present"
assert_output "MLFLOW_REQUIRED=yes"
assert_output "Application mlflow in paused render"
assert_output "restore-mode.sh on"
[ "$(app_count)" = "17" ] || { echo "expected 17 applications, got $(app_count)" >&2; exit 1; }
[ "$(state_get applications.root.automated)" = "false" ] || { echo "root is not paused" >&2; exit 1; }
[ "$(state_get applicationsets.projects.automated)" = "false" ] || { echo "projects appset is not paused" >&2; exit 1; }
[ "$(state_get appprojects.bootstrap)" = "true" ] || { echo "bootstrap project missing" >&2; exit 1; }
[ "$(state_get appprojects.platform)" = "true" ] || { echo "platform project missing" >&2; exit 1; }
[ "$(state_get statefulsets.data/postgres.replicas)" = "1" ] || { echo "postgres not provisioned" >&2; exit 1; }
[ "$(state_get clustersecretstores.oci-vault)" = "true" ] || { echo "ClusterSecretStore missing" >&2; exit 1; }
[ "$(state_get namespaces.data)" = "true" ] || { echo "namespace data missing" >&2; exit 1; }
[ "$(state_get esoInstalled)" = "true" ] || { echo "ESO not installed" >&2; exit 1; }
assert_state_empty jobs
assert_state_empty cronjobs
state_get deployments | WRITERS="$WRITERS" python3 -c '
import json, os, sys
writers = set(os.environ["WRITERS"].split())
d = json.load(sys.stdin)
bad = sorted(k for k in d if k in writers)
if bad:
    print("writer deployments present: %s" % bad)
    sys.exit(1)' || { echo "writer deployment present in final state" >&2; exit 1; }
# normal Argo/ESO/Postgres pods exist and did NOT false-positive the structured evaluator
[ "$(state_get pods | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))')" -ge 4 ] \
  || { echo "expected the normal argocd/ESO/postgres pods in state" >&2; exit 1; }
state_get pods | grep -q 'postgres-0' || { echo "postgres-0 pod missing" >&2; exit 1; }
state_get pods | grep -q 'argocd-server' || { echo "argocd pod missing" >&2; exit 1; }
assert_log "GET pods json"
assert_log "GET applications json"
assert_log "GET jobs json"
assert_log "GET replicasets json"
assert_log "GET daemonsets json"
assert_log "GET secret external-secrets/oci-eso-reader present"
# MEDIUM-3 coverage: every wait_secret of the restore path is waited and present
while IFS= read -r pair; do
  assert_log "GET secret $pair present"
  assert_log "APPLY ExternalSecret $pair automated=no"
done < "$TMP/expected-waits.txt"
for pair in data/postgres-auth data/seaweedfs-auth data/seaweedfs-s3-config data/lakefs-auth; do
  assert_log "GET secret $pair present"
  assert_log "APPLY ExternalSecret $pair automated=no"
done
[ "$(count_log 'APPLY ExternalSecret ')" = "12" ] || { echo "expected 12 APPLY ExternalSecret events" >&2; exit 1; }
# ordered event log: registration (all paused) BEFORE any provisioning; nothing automated ever
assert_log "APPLY Application argocd/root automated=no"
[ "$(count_log 'APPLY Application ')" = "17" ] || { echo "expected 17 APPLY Application events" >&2; exit 1; }
[ "$(grep -c '^APPLY Application .* automated=no$' "$FAKE_LOG")" = "17" ] \
  || { echo "not all APPLY Application events are paused" >&2; exit 1; }
assert_no_log_re "automated=yes"
assert_no_log_re "^APPLY (Deployment|Job|CronJob|DaemonSet) "
assert_no_log_re "^(SCALE|PATCH) "
assert_order "HELM upgrade --install argocd" "APPLY Application argocd/root automated=no"
assert_order "APPLY Application argocd/root automated=no" "HELM upgrade --install external-secrets"
assert_order "HELM upgrade --install external-secrets" "APPLY ExternalSecret airflow/airflow-metadata automated=no"
assert_order "APPLY ExternalSecret airflow/airflow-metadata automated=no" "APPLY StatefulSet data/postgres automated=no"
assert_order "GET secret data/postgres-auth present" "APPLY StatefulSet data/postgres automated=no"
echo "ok S5: happy path local — 17 apps paused, ALL 12 restore secrets mapped+waited+present, order proven, no Deployment/Job/CronJob applied"

# ================================================================== S6a: oracle --apply fresh — mlflow NOT required, full pass with 11 secrets
fresh_state
seed_secrets "$REQUIRED_ORACLE"
run_boot --environment oracle --context fake-context --apply
assert_rc 0
assert_output "STATE: PAUSED"
assert_output "all 11 restore-required secrets present"
assert_output "MLFLOW_REQUIRED=no"
assert_output "mlflow condition: not required in this environment"
assert_output "instance principal (validated)"
[ "$(app_count)" = "19" ] || { echo "expected 19 applications (oracle), got $(app_count)" >&2; exit 1; }
[ "$(state_get applications.root.automated)" = "false" ] || { echo "root is not paused" >&2; exit 1; }
assert_log "APPLY ClusterSecretStore /oci-vault automated=no"
assert_no_log "GET secret mlflow/mlflow"
assert_no_log "APPLY ExternalSecret mlflow/mlflow"
assert_no_log "GET secret external-secrets/oci-eso-reader"
assert_no_log_re "automated=yes"
assert_no_log_re "^APPLY (Deployment|Job|CronJob|DaemonSet) "
assert_state_empty jobs
# coverage: every oracle-required secret (mlflow excluded) is waited and present
while IFS= read -r pair; do
  assert_log "GET secret $pair present"
  assert_log "APPLY ExternalSecret $pair automated=no"
done < "$TMP/expected-waits-oracle.txt"
[ "$(count_log 'APPLY ExternalSecret ')" = "11" ] || { echo "expected 11 APPLY ExternalSecret events (oracle), got $(count_log 'APPLY ExternalSecret ')" >&2; exit 1; }
assert_order "APPLY Application argocd/root automated=no" "APPLY StatefulSet data/postgres automated=no"
echo "ok S6a: oracle apply fresh — 19 apps paused, 11 restore secrets covered, mlflow correctly NOT required"

# ================================================================== S6b: oracle retry with a paused Application mlflow present — required + unmapped => refuse PRE-MUTATION
fresh_state '{"namespaces": {"argocd": true}, "argocdInstalled": true,
             "applications": {"mlflow": {"automated": false}}}'
seed_secrets "$REQUIRED_ORACLE"
run_boot --environment oracle --context fake-context --apply
assert_rc 1
assert_output "MLFLOW_REQUIRED=yes"
assert_output "Application mlflow present in argocd"
assert_output "mlflow/mlflow"
assert_output "NO ExternalSecret manifest"
assert_zero_mutations
assert_no_pause_claim
echo "ok S6b: oracle retry with Application mlflow present makes mlflow/mlflow mandatory and refuses pre-mutation"

# ================================================================== S6c: oracle retry with Deployment mlflow present (0 replicas — presence-based like the restore) — refuse PRE-MUTATION
fresh_state '{"namespaces": {"argocd": true, "mlflow": true}, "argocdInstalled": true,
             "deployments": {"mlflow/mlflow": {"replicas": 0, "statusReplicas": 0}}}'
seed_secrets "$REQUIRED_ORACLE"
run_boot --environment oracle --context fake-context --apply
assert_rc 1
assert_output "MLFLOW_REQUIRED=yes"
assert_output "Deployment mlflow present in namespace mlflow"
assert_output "NO ExternalSecret manifest"
assert_zero_mutations
assert_no_pause_claim
echo "ok S6c: oracle retry with Deployment mlflow present (even at 0 replicas) makes mlflow/mlflow mandatory and refuses"

# ================================================================== S7: API error mid-apply aborts, neutral messages
fresh_state
seed_secrets "$REQUIRED_LOCAL"
FAKE_ERRORS="apply:Application/airflow" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "bootstrap aborted (fail-closed)"
assert_no_pause_claim
assert_log "APPLY-FAIL Application argocd/airflow"
[ "$(state_get applications | grep -c '"automated": true' || true)" = "0" ] \
  || { echo "an application with automated=true exists after the abort" >&2; exit 1; }
assert_no_log_re "automated=yes"
assert_no_log "APPLY StatefulSet"
assert_no_log "HELM upgrade --install external-secrets"
echo "ok S7: API error mid-apply aborts with neutral messages, automation left untouched, no provisioning"

# ================================================================== S8a: API error at the guard (pre-existing argocd)
fresh_state '{"namespaces": {"argocd": true}, "argocdInstalled": true}'
FAKE_ERRORS="get-applications" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "REFUSED"
assert_output "NOTHING was mutated"
assert_zero_mutations
assert_no_pause_claim
echo "ok S8a: API error at the pre-mutation guard refuses with zero mutations"

# ================================================================== S8b: API error at the final verification
fresh_state
seed_secrets "$REQUIRED_LOCAL"
FAKE_ERRORS="get-application:2" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "NOT PAUSED"
assert_no_pause_claim
assert_no_log_re "automated=yes"
[ "$(state_get applications.root.automated)" = "false" ] || { echo "root not paused after abort" >&2; exit 1; }
echo "ok S8b: API error at the final verification aborts (no ready banner, no pause claim)"

# ================================================================== S9: missing secret zero -> bounded wait -> clear error
fresh_state
run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "oci-eso-reader"
assert_output "eso-local-key.sh"
assert_no_pause_claim
assert_no_log "APPLY StatefulSet"
[ "$(count_log 'GET secret external-secrets/oci-eso-reader missing')" = "3" ] \
  || { echo "expected exactly 3 bounded attempts for oci-eso-reader" >&2; exit 1; }
echo "ok S9: missing secret zero aborts after the bounded wait with a clear error (local, derived name)"

# ================================================================== S10: required restore secret missing -> bounded wait aborts before Postgres
fresh_state
seed_secrets "external-secrets/oci-eso-reader"
run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "airflow/airflow-metadata"
assert_output "did not appear"
assert_no_pause_claim
assert_no_log "APPLY StatefulSet"
[ "$(count_log 'GET secret airflow/airflow-metadata missing')" = "3" ] \
  || { echo "expected exactly 3 bounded attempts for airflow/airflow-metadata" >&2; exit 1; }
[ "$(state_get applications.root.automated)" = "false" ] || { echo "root not paused after abort" >&2; exit 1; }
echo "ok S10: a missing required restore secret (airflow/airflow-metadata) aborts the bounded wait; Postgres never applied"

# ================================================================== S10b: a later required secret missing (monitoring/grafana-live)
fresh_state
seed_secrets "$(printf '%s\n' $REQUIRED_LOCAL | grep -v '^monitoring/grafana-live$' | tr '\n' ' ')"
run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "monitoring/grafana-live"
assert_output "did not appear"
assert_no_pause_claim
assert_no_log "APPLY StatefulSet"
[ "$(count_log 'GET secret monitoring/grafana-live missing')" = "3" ] \
  || { echo "expected exactly 3 bounded attempts for monitoring/grafana-live" >&2; exit 1; }
echo "ok S10b: a later required secret (monitoring/grafana-live) missing aborts before Postgres"

# ================================================================== S11: late secret -> bounded wait succeeds
fresh_state
FAKE_SECRET_DELAY=2 run_boot --environment local --context fake-context --apply
assert_rc 0
assert_output "STATE: PAUSED"
assert_log "GET secret data/postgres-auth present"
echo "ok S11: secrets that arrive within the bounded wait succeed"

# ================================================================== S12: idempotent retry (inventory-mode guard passes on own paused state)
fresh_state
seed_secrets "$REQUIRED_LOCAL"
run_boot --environment local --context fake-context --apply
assert_rc 0
: > "$FAKE_LOG"
run_boot --environment local --context fake-context --apply
assert_rc 0
assert_output "STATE: PAUSED"
assert_output "MLFLOW_REQUIRED=yes"
assert_log "GET secret mlflow/mlflow present"
[ "$(app_count)" = "17" ] || { echo "retry changed the application count" >&2; exit 1; }
assert_no_log_re "automated=yes"
assert_no_log_re "^APPLY (Deployment|Job|CronJob|DaemonSet) "
[ "$(state_get applications.root.automated)" = "false" ] || { echo "root not paused after retry" >&2; exit 1; }
echo "ok S12: idempotent retry — inventory-mode guard passes on own paused state, nothing reactivated"

# ================================================================== S13: refuse a non-empty cluster (automated sync on) — no false pause claim
fresh_state '{"namespaces": {"argocd": true}, "argocdInstalled": true,
             "applications": {"root": {"automated": true}}}'
run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "REFUSED"
assert_output "automated sync"
assert_zero_mutations
assert_no_pause_claim
echo "ok S13: a cluster with automated sync still on is refused pre-mutation, with NO false pause claim"

# ================================================================== S14: refuse when a writer already runs (inventory mode)
fresh_state '{"namespaces": {"argocd": true}, "argocdInstalled": true,
             "deployments": {"ingest/writer": {"replicas": 1, "statusReplicas": 1}}}'
run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "REFUSED"
assert_output "ingest/writer"
assert_zero_mutations
echo "ok S14: a running writer deployment refuses the bootstrap pre-mutation (inventory mode)"

# ================================================================== S15: Postgres ready timeout aborts
fresh_state
seed_secrets "$REQUIRED_LOCAL"
FAKE_POD_READY_DELAY=99 run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "not Ready"
assert_no_pause_claim
assert_no_log_re "automated=yes"
[ "$(state_get applications.root.automated)" = "false" ] || { echo "root not paused after abort" >&2; exit 1; }
echo "ok S15: Postgres ready timeout aborts fail-closed with neutral messages"

# ================================================================== S16: helm failure aborts before secret provisioning
fresh_state
seed_secrets "$REQUIRED_LOCAL"
FAKE_ERRORS="helm:external-secrets" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "helm install of external-secrets failed"
assert_no_pause_claim
assert_no_log "APPLY ClusterSecretStore"
assert_no_log "APPLY ExternalSecret"
assert_no_log "APPLY StatefulSet"
assert_no_log_re "automated=yes"
echo "ok S16: ESO helm failure aborts fail-closed before any secret/Postgres provisioning"

# ================================================================== guard cases (fresh vacuity + inventory rules)
guard_case() { # <name> <extra-state-json> [FAKE_ERRORS] <expected-output-fragment>
  local name="$1" extra="$2" errs="${3:-}" want="$4"
  fresh_state "$extra"
  if [ -n "$errs" ]; then
    FAKE_ERRORS="$errs" run_boot --environment local --context fake-context --apply
  else
    run_boot --environment local --context fake-context --apply
  fi
  assert_rc 1
  assert_output "REFUSED"
  assert_output "$want"
  assert_zero_mutations
  assert_no_pause_claim
  echo "ok $name: pre-mutation guard refuses ($want) with zero APPLY/HELM/SCALE/PATCH"
}

# G1–G6 run in INVENTORY mode (argocd namespace pre-existing) so the specific inventory rules are
# exercised; the FRESH vacuity rules are exercised by G10–G12 below.
ARGO_PRESEED='"namespaces": {"argocd": true}, "argocdInstalled": true,'
guard_case G1 "{$ARGO_PRESEED \"jobs\": [{\"namespace\": \"backup\", \"name\": \"pg-backup-28312\", \"active\": 1}]}" "" "pg-backup-28312"
guard_case G2 "{$ARGO_PRESEED \"jobs\": [{\"namespace\": \"backup\", \"name\": \"pg-backup-x\"}]}" "" "not verifiably inert"
guard_case G3 "{$ARGO_PRESEED \"cronjobs\": {\"backup/pg-backup\": {\"suspend\": false}}}" "" "not suspended"
guard_case G4 "{$ARGO_PRESEED \"pods\": [{\"namespace\": \"airflow\", \"name\": \"task-1\", \"phase\": \"Running\", \"owners\": [], \"labels\": {\"kubernetes_executor\": \"True\"}}]}" "" "airflow"
guard_case G5 "{$ARGO_PRESEED \"deployments\": {\"ingest/writer\": {\"replicas\": 1, \"statusReplicas\": 1}}, \"replicasets\": {\"ingest/writer-abc\": {\"deployment\": \"writer\"}}, \"pods\": [{\"namespace\": \"ingest\", \"name\": \"writer-abc-1\", \"phase\": \"Running\", \"owners\": [{\"kind\": \"ReplicaSet\", \"name\": \"writer-abc\"}], \"labels\": {}}]}" "" "ingest/writer"
guard_case G6 "{$ARGO_PRESEED \"pods\": [{\"namespace\": \"backup\", \"name\": \"ghost-pod\", \"phase\": \"Running\", \"owners\": [{\"kind\": \"Job\", \"name\": \"ghost\"}], \"labels\": {}}]}" "" "orphan Job pod"
guard_case G7 '{}' "get-pods" "cannot list pods"
# G8: automated:{} (present and not null) is refused — inventory mode (argocd present)
guard_case G8 '{"namespaces": {"argocd": true}, "argocdInstalled": true,
               "applications": {"root": {"automated": "empty"}}}' "" "automated sync enabled"
# G9: Job Complete=True but its pod is still Running — refused (H15/H17), inventory mode
guard_case G9 '{"namespaces": {"argocd": true}, "argocdInstalled": true,
               "jobs": [{"namespace": "backup", "name": "j9", "complete": "True"}],
               "pods": [{"namespace": "backup", "name": "j9-pod", "phase": "Running",
                         "owners": [{"kind": "Job", "name": "j9"}], "labels": {}}]}' "" "non-terminal"
# G10 (MEDIUM-1): FRESH vacuity — Deployment etl/nightly + pod Running outside kube-system
guard_case G10 '{"deployments": {"etl/nightly": {"replicas": 1, "statusReplicas": 1}},
                "replicasets": {"etl/nightly-abc": {"deployment": "nightly"}},
                "pods": [{"namespace": "etl", "name": "nightly-abc-1", "phase": "Running",
                          "owners": [{"kind": "ReplicaSet", "name": "nightly-abc"}], "labels": {}}]}' "" "etl/nightly"
# G11 (MEDIUM-1): FRESH vacuity — CronJob outside the CRONWRITER list, suspend=false
guard_case G11 '{"cronjobs": {"etl/nightly": {"suspend": false}}}' "" "etl/nightly"
# G12 (MEDIUM-1): FRESH vacuity — pod with a custom owner kind (Rollout) Running outside kube-system
guard_case G12 '{"pods": [{"namespace": "etl", "name": "roll-1", "phase": "Running",
                          "owners": [{"kind": "Rollout", "name": "roll"}], "labels": {}}]}' "" "roll-1"
# G14 (MEDIUM-2): inventory mode — pod owned by ReplicaSet ingest/writer-abc ABSENT from the listing
guard_case G14 '{"namespaces": {"argocd": true}, "argocdInstalled": true,
                "pods": [{"namespace": "ingest", "name": "w-1", "phase": "Running",
                          "owners": [{"kind": "ReplicaSet", "name": "writer-abc"}], "labels": {}}]}' "" "NOT in the ReplicaSet listing"
# G15 (MEDIUM-2): inventory mode — ReplicaSet present but WITHOUT a Deployment ownerReference
guard_case G15 '{"namespaces": {"argocd": true}, "argocdInstalled": true,
                "replicasets": {"ingest/writer-abc": {}},
                "pods": [{"namespace": "ingest", "name": "w-2", "phase": "Running",
                          "owners": [{"kind": "ReplicaSet", "name": "writer-abc"}], "labels": {}}]}' "" "no Deployment ownerReference"

# ================================================================== G13: kube-system allowlist — system workloads do NOT false-positive the fresh guard
fresh_state '{"deployments": {"kube-system/coredns": {"replicas": 2, "statusReplicas": 2}},
             "replicasets": {"kube-system/coredns-abc": {"deployment": "coredns"}},
             "pods": [{"namespace": "kube-system", "name": "coredns-abc-1", "phase": "Running",
                       "owners": [{"kind": "ReplicaSet", "name": "coredns-abc"}], "labels": {}}],
             "jobs": [{"namespace": "kube-system", "name": "helm-install-traefik", "complete": "True"}]}'
seed_secrets "$REQUIRED_LOCAL"
run_boot --environment local --context fake-context --apply
assert_rc 0
assert_output "STATE: PAUSED"
assert_log "GET pods json"
echo "ok G13: kube-system workloads/jobs are allowlisted — the fresh guard passes and the bootstrap completes"

# ================================================================== verify cases (injection after the guard, caught before the banner)
verify_case() { # <name> <inject-pod-json> <inject-job-json> <expected-fragment>
  local name="$1" pod="$2" job="$3" want="$4"
  fresh_state
  seed_secrets "$REQUIRED_LOCAL"
  FAKE_INJECT_ON="StatefulSet/postgres" FAKE_INJECT_POD="$pod" FAKE_INJECT_JOB="$job" \
    run_boot --environment local --context fake-context --apply
  assert_rc 1
  assert_output "NOT PAUSED"
  assert_output "$want"
  assert_no_pause_claim
  assert_log "INJECT pod"
  assert_no_log_re "automated=yes"
  echo "ok $name: final verification refuses ($want) — injected after the guard, caught before the banner"
}

verify_case V1 '{"namespace": "backup", "name": "j1-pod", "phase": "Running", "owners": [{"kind": "Job", "name": "j1"}], "labels": {}}' \
  '{"namespace": "backup", "name": "j1", "active": 1}' "j1-pod"
verify_case V2 '{"namespace": "backup", "name": "j2-pod", "phase": "Running", "owners": [], "labels": {"job-name": "j2"}}' \
  '' "ownership unknown"
verify_case V3 '{"namespace": "backup", "name": "j3-pod", "phase": "Running", "owners": [{"kind": "Job", "name": "a"}, {"kind": "ReplicaSet", "name": "b"}], "labels": {}}' \
  '' "conflicting ownership"
verify_case V4 '{"namespace": "backup", "name": "j4-pod", "owners": [{"kind": "Job", "name": "j4"}], "labels": {}}' \
  '{"namespace": "backup", "name": "j4", "complete": "True"}' "j4-pod"
verify_case V5 '{"namespace": "backup", "name": "j5-pod", "phase": "Running", "owners": [{"kind": "Job", "name": "ghost5"}], "labels": {}}' \
  '' "orphan Job pod"
# V6: Complete Job whose pod is still Running (H15/H17) — injected after the guard
verify_case V6 '{"namespace": "backup", "name": "j6-pod", "phase": "Running", "owners": [{"kind": "Job", "name": "j6"}], "labels": {}}' \
  '{"namespace": "backup", "name": "j6", "complete": "True"}' "non-terminal"
# V7 (MEDIUM-2): pod owned by a ReplicaSet absent from the listing — injected after the guard
verify_case V7 '{"namespace": "ingest", "name": "v7-pod", "phase": "Running", "owners": [{"kind": "ReplicaSet", "name": "ghost-rs"}], "labels": {}}' \
  '' "NOT in the ReplicaSet listing"

# ================================================================== S22: final coverage check catches a secret lost after the wait
fresh_state
seed_secrets "$REQUIRED_LOCAL"
FAKE_ERRORS="get-secret:monitoring/grafana-live:2" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "coverage check failed"
assert_output "monitoring/grafana-live"
assert_no_pause_claim
echo "ok S22: the final coverage check refuses when a required secret is unreadable after the wait (no banner)"

# ================================================================== S17: self-check — no automated=yes in the happy-path log
fresh_state
seed_secrets "$REQUIRED_LOCAL"
run_boot --environment local --context fake-context --apply
assert_rc 0
if grep -q "automated=yes" "$FAKE_LOG"; then
  echo "TEST SELF-CHECK FAILED: an automated=yes event exists" >&2; exit 1
fi
echo "ok S17: self-check — no automated=yes event exists in the happy-path log"

# ================================================================== S18: secret zero drift (rename in eso-local-key.sh only)
fresh_state
seed_secrets "$REQUIRED_LOCAL"
cp "$ROOT/scripts/eso-local-key.sh" "$TMP/override/eso-local-key.sh"
sed -i.bak 's/oci-eso-reader/oci-eso-reader-v2/g' "$TMP/override/eso-local-key.sh" && rm "$TMP/override/eso-local-key.sh.bak"
BOOTSTRAP_ESO_LOCAL_KEY_SCRIPT="$TMP/override/eso-local-key.sh" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "secret zero drift"
assert_zero_mutations
echo "ok S18: a rename in eso-local-key.sh without the ClusterSecretStore is detected as drift and refuses"

# ================================================================== S23 (LOW-5): rename of ONLY the fingerprint secretRef is detected
fresh_state
seed_secrets "$REQUIRED_LOCAL"
cp "$ROOT/envs/local/secret-store/cluster-secret-store.yaml" "$TMP/override/store-fp.yaml"
python3 - "$TMP/override/store-fp.yaml" <<'PY'
import re, sys
p = sys.argv[1]
text = open(p).read()
# rename only the name: inside the fingerprint: block (the second secretRef)
new, n = re.subn(r"(fingerprint:\s*\n\s*name: )oci-eso-reader", r"\1oci-eso-reader-v2", text)
assert n == 1, "fingerprint block not found"
open(p, "w").write(new)
PY
BOOTSTRAP_SECRET_STORE="$TMP/override/store-fp.yaml" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "secret zero drift"
assert_zero_mutations
echo "ok S23: LOW-5 — a rename of ONLY the fingerprint secretRef is detected (all secretRefs are cross-checked)"

# ================================================================== S19: oracle store must declare InstancePrincipal
fresh_state
seed_secrets "$REQUIRED_ORACLE"
cp "$ROOT/envs/oracle/secret-store/cluster-secret-store.yaml" "$TMP/override/store-oracle.yaml"
sed -i.bak 's/InstancePrincipal/UserPrincipal/' "$TMP/override/store-oracle.yaml" && rm "$TMP/override/store-oracle.yaml.bak"
BOOTSTRAP_SECRET_STORE="$TMP/override/store-oracle.yaml" run_boot --environment oracle --context fake-context --apply
assert_rc 1
assert_output "InstancePrincipal"
assert_zero_mutations
echo "ok S19: an oracle store without InstancePrincipal refuses (a secret zero would be needed)"

# ================================================================== S20: derivation assertion — current names are the derived ones
fresh_state
seed_secrets "$REQUIRED_LOCAL"
run_boot --environment local --context fake-context --apply
assert_rc 0
assert_log "GET secret external-secrets/oci-eso-reader present"
grep -q 'kubectl -n external-secrets create secret generic oci-eso-reader' "$ROOT/scripts/eso-local-key.sh" \
  || { echo "eso-local-key.sh no longer creates external-secrets/oci-eso-reader — update expectations" >&2; exit 1; }
echo "ok S20: derivation assertion — the derived secret zero is external-secrets/oci-eso-reader"

# ================================================================== S24 (LOW-6): portable awk derivation — ESO image tag in the plan matches the manifest
fresh_state
EXPECTED_TAG=$(grep -oE '[^ "{]*@sha256:[a-f0-9]{64}' "$ROOT/platform/argocd/apps/external-secrets.yaml" | head -1)
[ -n "$EXPECTED_TAG" ] || { echo "cannot derive expected ESO tag from the manifest" >&2; exit 1; }
run_boot --environment local --context fake-context
assert_rc 0
assert_output "image: $EXPECTED_TAG"
echo "ok S24: LOW-6 — the portable-awk valuesObject extraction derives the exact pinned image tag ($EXPECTED_TAG)"

# ================================================================== S25a: API error reading the mlflow Application refuses (fail-closed), zero mutations
fresh_state '{"namespaces": {"argocd": true}, "argocdInstalled": true}'
FAKE_ERRORS="get-application" run_boot --environment local --context fake-context --apply
assert_rc 1
assert_output "mlflow condition could not be evaluated"
assert_zero_mutations
assert_no_pause_claim
echo "ok S25a: API error on the mlflow Application read refuses before any mutation"

# ================================================================== S25b: API error reading the mlflow Deployment refuses (fail-closed), zero mutations
fresh_state '{"namespaces": {"mlflow": true}}'
FAKE_ERRORS="get-deployment" run_boot --environment oracle --context fake-context --apply
assert_rc 1
assert_output "mlflow condition could not be evaluated"
assert_zero_mutations
assert_no_pause_claim
echo "ok S25b: API error on the mlflow Deployment read refuses before any mutation"

echo
echo "ALL PAUSED-BOOTSTRAP TESTS PASSED (v4)"
