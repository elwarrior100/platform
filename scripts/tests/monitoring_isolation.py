#!/usr/bin/env python3
"""Render kube-prometheus-stack and prove the S5 namespace/admission invariants (no cluster needed)."""
from pathlib import Path
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import yaml

ROOT = Path(__file__).resolve().parents[2]
VALUES = ROOT / "platform/monitoring/values.yaml"
CHART_VERSION = "93.3.0"
CHART_REPO = "https://prometheus-community.github.io/helm-charts"

# The 11 non-network recording rules that replace the chart's two mixed default groups (values.yaml extraManifests).
CUSTOM_RECORDS = (
    "instance:node_cpu:rate:sum", "instance:node_cpu:ratio", "cluster:node_cpu:sum_rate5m", "cluster:node_cpu:ratio",
    "instance:node_num_cpu:sum", "instance:node_cpu_utilisation:rate5m", "instance:node_load1_per_cpu:ratio",
    "instance:node_memory_utilisation:ratio", "instance:node_vmstat_pgmajfault:rate5m",
    "instance_device:node_disk_io_time_seconds:rate5m", "instance_device:node_disk_io_time_weighted_seconds:rate5m",
)

# Metric families the DISABLED node-exporter collectors would expose. Evidence: node_exporter v1.12.1 source
# (collector/*.go, BuildFQName calls) — v1.12.1 is the appVersion bundled by this chart's prometheus-node-exporter
# subchart 5.1.0; re-verify against the pinned image digest on every node-exporter bump:
#   netdev   collector/netdev_linux.go    subsystem "network"      -> node_network_*
#   netclass collector/netclass_linux.go subsystem "network" too  -> node_network_up/info/... (there is NO
#                                                                     node_netclass_ family; do not invent one)
#   ethtool  collector/ethtool_linux.go   subsystem "ethtool"      -> node_ethtool_* (plus
#                                                                     node_network_supported_port_info)
#   netstat  collector/netstat_linux.go   subsystem "netstat"      -> node_netstat_*
#   arp      collector/arp_linux.go       subsystem "arp"         -> node_arp_entries
#   conntrack collector/conntrack_linux.go empty subsystem, name   -> node_nf_conntrack_*
#   tcpstat  collector/tcpstat_linux.go   subsystem "tcp"          -> node_tcp_connection_states
#                                                                    (NOT node_tcpstat_: that family does not exist)
DISABLED_FAMILIES = ("node_network_", "node_netstat_", "node_arp_", "node_nf_conntrack_", "node_ethtool_")
DISABLED_EXACT = ("node_tcp_connection_states",)

# A record reference is a token with at least one colon; string literals and [...] (durations, subqueries like
# [15m:1m]) are stripped first so they cannot produce false references. Colons are allowed anywhere after the
# first character because this chart has record names with a TRAILING colon (node_namespace_pod:kube_pod_info:).
RECORD_TOKEN = re.compile(r"[a-zA-Z_][a-zA-Z0-9_:]*:[a-zA-Z0-9_:]+")
STRING_LITERAL = re.compile(r'"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'')
BRACKETS = re.compile(r"\[[^\]]*\]")


def documents(path: Path):
    return [d for d in yaml.safe_load_all(path.read_text()) if d]


def named(docs, kind: str, contains: str):
    return [d for d in docs if d.get("kind") == kind and contains in d.get("metadata", {}).get("name", "")]


def pod_spec(doc):
    kind = doc.get("kind")
    if kind == "Pod":
        return doc
    if kind == "CronJob":
        return doc.get("spec", {}).get("jobTemplate", {}).get("spec", {}).get("template")
    if kind in ("Deployment", "StatefulSet", "DaemonSet", "Job"):
        return doc.get("spec", {}).get("template")
    return None


def render(chart: str, out: Path, values: Path = None):
    cmd = ["helm", "template", "monitoring", chart, "--namespace", "monitoring"]
    if values:
        cmd += ["-f", str(values)]
    with out.open("w") as stream:
        subprocess.run(cmd, check=True, stdout=stream)


def all_rules(docs):
    """(document name, group name, rule) for every rule of every PrometheusRule."""
    return [(doc.get("metadata", {}).get("name", "?"), group.get("name", "?"), rule)
            for doc in docs if doc.get("kind") == "PrometheusRule"
            for group in doc.get("spec", {}).get("groups", []) for rule in group.get("rules", [])]


def main():
    with tempfile.TemporaryDirectory() as tmp:
        chart = os.environ.get("HELM_CHART")
        if not chart:
            subprocess.run(["helm", "pull", "kube-prometheus-stack", "--repo", CHART_REPO,
                            "--version", CHART_VERSION, "--destination", tmp],
                           check=True, stdout=subprocess.DEVNULL)
            archive = Path(tmp) / f"kube-prometheus-stack-{CHART_VERSION}.tgz"
            with tarfile.open(archive) as tar:
                tar.extractall(tmp, filter="data")
            chart = str(Path(tmp) / "kube-prometheus-stack")
        rendered = Path(tmp) / "rendered.yaml"
        render(chart, rendered, VALUES)
        default_rendered = Path(tmp) / "rendered-default.yaml"
        render(chart, default_rendered)          # chart defaults: the source the 11 records were copied from
        docs = documents(rendered)
        default_docs = documents(default_rendered)

    rules = all_rules(docs)
    alert_names = {rule.get("alert") for _, _, rule in rules}
    record_names = [rule.get("record") for _, _, rule in rules if rule.get("record")]
    # Positive sentinels prove that rules were rendered; negative-only assertions would also pass with zero rules.
    for alert in ("Watchdog", "NodeFilesystemAlmostOutOfSpace"):
        assert alert in alert_names, f"missing non-network sentinel alert: {alert}"
    # The 11 custom records: each defined EXACTLY ONCE across every rendered PrometheusRule (no duplicate
    # definition anywhere, and none silently dropped).
    for record in CUSTOM_RECORDS:
        assert record_names.count(record) == 1, f"missing or duplicate preserved recording rule: {record}"
    custom = named(docs, "PrometheusRule", "node-recording-without-disabled-network")
    assert len(custom) == 1 and custom[0]["metadata"].get("labels", {}).get("release") == "monitoring", custom
    custom_records = {rule.get("record") for group in custom[0]["spec"]["groups"] for rule in group["rules"]}
    assert custom_records == set(CUSTOM_RECORDS), custom_records

    # The 11 expressions are preserved verbatim from the chart defaults (values.yaml says they were copied from
    # chart 93.3.0): compare against a render WITHOUT our values, so a chart upgrade that changes them fails here.
    default_exprs = {}
    for _, _, rule in all_rules(default_docs):
        if rule.get("record"):
            default_exprs.setdefault(rule["record"], []).append(str(rule.get("expr", "")).strip())
    for _, _, rule in rules:
        record = rule.get("record")
        if record in CUSTOM_RECORDS:
            mine = str(rule.get("expr", "")).strip()
            assert mine in default_exprs.get(record, []), (
                f"custom record {record} no longer matches the chart {CHART_VERSION} default expression; "
                f"re-copy it from the chart on upgrade")

    # Dependency closure: every record referenced by any rule expression must be defined in the render (the two
    # disabled mixed groups are replaced by the 11 above; a reference to a record nobody defines could never fire).
    defined = set(record_names)
    for doc_name, group_name, rule in rules:
        expr = BRACKETS.sub("", STRING_LITERAL.sub('""', str(rule.get("expr", ""))))
        for token in RECORD_TOKEN.findall(expr):
            assert token in defined, (
                f"rule {rule.get('alert') or rule.get('record')} ({doc_name}/{group_name}) references "
                f"undefined record {token}")

    for alert in ("NodeNetworkInterfaceFlapping", "NodeNetworkReceiveErrs", "NodeNetworkTransmitErrs",
                  "NodeHighNumberConntrackEntriesUsed"):
        assert alert not in alert_names, f"alert depends on disabled network collectors: {alert}"
    for _, _, rule in rules:
        expr = str(rule.get("expr", ""))
        for family in DISABLED_FAMILIES:
            assert family not in expr, (rule.get("alert") or rule.get("record"), family, expr)
        for exact in DISABLED_EXACT:
            assert exact not in expr, (rule.get("alert") or rule.get("record"), exact, expr)

    # promtool check rules when available; never installed on Oracle. Local absence -> explicit SKIP.
    # CI sets REQUIRE_PROMTOOL=1 and installs the pinned binary, so absence is a failure there, never a silent skip.
    promtool = shutil.which("promtool")
    if promtool is None and os.environ.get("REQUIRE_PROMTOOL") == "1":
        raise SystemExit("promtool is REQUIRED (REQUIRE_PROMTOOL=1) but was not found in PATH; "
                         "refusing to report monitoring validation as complete")
    if promtool is None:
        print("SKIP: promtool not found in PATH — PrometheusRule syntax NOT validated by promtool "
              "(install prometheus locally to enable; deliberately not installed on the Oracle VM)")
    else:
        with tempfile.TemporaryDirectory() as tmp:
            for doc in docs:
                if doc.get("kind") != "PrometheusRule":
                    continue
                rules_file = Path(tmp) / f"rules-{doc['metadata']['name']}.yaml"
                rules_file.write_text(yaml.safe_dump({"groups": doc["spec"]["groups"]}))
                result = subprocess.run([promtool, "check", "rules", str(rules_file)],
                                        text=True, capture_output=True)
                assert result.returncode == 0, (
                    f"promtool check rules failed for {doc['metadata']['name']}:\n{result.stdout}{result.stderr}")
        print(f"promtool check rules: OK ({promtool})")

    exporters = named(docs, "DaemonSet", "prometheus-node-exporter")
    assert len(exporters) == 1, "expected exactly one node-exporter DaemonSet"
    exporter = exporters[0]
    assert exporter["metadata"]["namespace"] == "kube-system", exporter["metadata"]
    spec = exporter["spec"]["template"]["spec"]
    assert spec.get("hostNetwork") is False, "network collectors are disabled instead of crossing the IMDS boundary"
    args = [arg for container in spec.get("containers", []) for arg in container.get("args", [])]
    for collector in ("arp", "conntrack", "netdev", "netstat", "netclass", "ethtool", "tcpstat"):
        assert f"--no-collector.{collector}" in args, (collector, args)
    host_volumes = {v["name"]: v["hostPath"]["path"] for v in spec.get("volumes", []) if "hostPath" in v}
    assert set(host_volumes.values()) == {"/proc", "/sys", "/"}, host_volumes
    for container in spec.get("containers", []) + spec.get("initContainers", []):
        for mount in container.get("volumeMounts", []):
            if mount["name"] in host_volumes:
                assert mount.get("readOnly") is True, (container["name"], mount)
    for kind in ("Service", "ServiceAccount", "ServiceMonitor"):
        found = named(docs, kind, "prometheus-node-exporter")
        assert len(found) == 1 and found[0]["metadata"]["namespace"] == "kube-system", (kind, found)

    prometheus = named(docs, "Prometheus", "monitoring-kube-prometheus-prometheus")
    assert len(prometheus) == 1
    spec = prometheus[0]["spec"]
    for field in ("serviceMonitorNamespaceSelector", "podMonitorNamespaceSelector"):
        selector = spec[field]
        expressions = selector.get("matchExpressions", [])
        assert len(expressions) == 1, (field, selector)
        expression = expressions[0]
        assert expression["key"] == "kubernetes.io/metadata.name", (field, selector)
        assert expression["operator"] == "In", (field, selector)
        assert set(expression["values"]) == {"monitoring", "kube-system"}, (field, selector)
        assert "matchNames" not in selector, (field, selector)

    # The rest of monitoring must be compatible with baseline PSS; no privileged/host namespace/hostPath exception.
    issues = []
    for doc in docs:
        if doc.get("metadata", {}).get("namespace") != "monitoring":
            continue
        pod = pod_spec(doc)
        if not pod:
            continue
        spec = pod.get("spec", {})
        kind, name = doc.get("kind"), doc.get("metadata", {}).get("name")
        issues += [(kind, name, "hostPath", v["name"]) for v in spec.get("volumes", []) if "hostPath" in v]
        issues += [(kind, name, key, True) for key in ("hostPID", "hostIPC", "hostNetwork") if spec.get(key)]
        for container in spec.get("containers", []) + spec.get("initContainers", []):
            security = container.get("securityContext", {})
            if security.get("privileged"):
                issues.append((kind, name, "privileged", container.get("name")))
            if security.get("capabilities", {}).get("add"):
                issues.append((kind, name, "capabilities.add", container.get("name")))
    assert not issues, issues

    policy_docs = documents(ROOT / "platform/k8s/admission/no-privileged-pods.yaml")
    policy = next(d for d in policy_docs if d.get("kind") == "ValidatingAdmissionPolicy")
    host_rules = [v for v in policy["spec"]["validations"] if "hostPath" in v.get("message", "")]
    assert len(host_rules) == 1
    expression = host_rules[0]["expression"]
    assert "monitoring" not in expression and "serviceAccountName" not in expression, expression
    assert "object.spec.volumes.all(v, !has(v.hostPath))" in expression, expression

    namespaces = documents(ROOT / "platform/k8s/00-namespaces.yaml")
    monitoring = next(d for d in namespaces if d.get("kind") == "Namespace"
                      and d.get("metadata", {}).get("name") == "monitoring")
    labels = monitoring["metadata"]["labels"]
    assert labels["pod-security.kubernetes.io/enforce"] == "baseline", labels
    assert labels["pod-security.kubernetes.io/warn"] == "restricted", labels
    print("monitoring isolation/S5 tests: OK")


if __name__ == "__main__":
    main()
