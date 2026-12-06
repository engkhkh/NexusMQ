#!/usr/bin/env bash
# Starts docker-compose.cluster.yml (3 NexusMQ servers + Prometheus + Alertmanager + Grafana + Jaeger) and checks the monitoring end to end:
# Prometheus scrapes every server, the alert rules pass their unit tests, every Grafana panel's query works, and stopping the
# leader hands over and raises the right alerts, which reach every running server's alert inbox and clear when it is back. Needs docker, curl, jq, python3. Run from the repo root.
set -euo pipefail
F=docker-compose.cluster.yml
P=http://localhost:9090
G=http://localhost:3000
KEY=${NEXUSMQ_API_KEY:-change-me}
PROM_IMAGE=prom/prometheus:latest

fail() { echo "FAIL: $*"; docker compose -f "$F" ps; docker compose -f "$F" logs --tail 40; exit 1; }
ok() { echo "ok:   $*"; }
qv() { curl -fsG "$P/api/v1/query" --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // "none"'; }
# wait_for <description> <seconds> <command...>: retry every 2 s
wait_for() {
  local desc=$1 secs=$2; shift 2
  for _ in $(seq 1 $((secs / 2))); do if "$@" >/dev/null 2>&1; then ok "$desc"; return 0; fi; sleep 2; done
  fail "$desc (waited ${secs} s)"
}
eq() { [ "$(eval "$1")" = "$2" ]; }
firing() { curl -fs "$P/api/v1/alerts" | jq -e --arg a "$1" '.data.alerts[] | select(.labels.alertname == $a and .state == "firing")'; }
not_firing() { ! firing "$1"; }
# inbox <port> <alertname> <status>: that NexusMQ server's alert inbox (fed by Alertmanager) shows the alert with that status
inbox() { curl -fs -m 3 -H "X-Api-Key: $KEY" "localhost:$1/api/alerts" | jq -e --arg a "$2" --arg s "$3" '.[] | select(.name == $a and .status == $s)'; }
leader_port() { for p in 5680 5681 5682; do curl -fs -m 2 "localhost:$p/api/health" 2>/dev/null | grep -q '"role":"Leader"' && { echo $p; return; }; done; }

echo "== every alert links to a section of docs/RUNBOOK.md"
python3 - <<'PY'
import re, sys
rules = open("deploy/prometheus/nexusmq-alerts.yml").read()
# GitHub's anchors: lower case, punctuation dropped, spaces to hyphens
anchors = {re.sub(r"[^a-z0-9 -]", "", h.strip().lower()).replace(" ", "-")
           for h in re.findall(r"^#+ (.+)$", open("docs/RUNBOOK.md").read(), re.M)}
names = re.findall(r"- alert: (\S+)", rules)
urls = re.findall(r'runbook_url: "[^"#]+#([^"]+)"', rules)
bad = [n for n in names if n.lower() not in urls] + [u for u in urls if u not in anchors]
if bad or len(urls) != len(names): print("FAIL: alerts without a runbook section:", bad); sys.exit(1)
print(f"ok:   all {len(names)} alerts link to a runbook section")
PY

echo "== alert rules: unit tests (promtool)"
docker run --rm -v "$PWD/deploy/prometheus:/p:ro" --entrypoint promtool "$PROM_IMAGE" test rules /p/nexusmq-alerts.test.yml
ok "alert rule tests pass"

echo "== start the cluster with Prometheus and Grafana"
docker compose -f "$F" build
docker compose -f "$F" up -d
trap 'docker compose -f "$F" down -v >/dev/null 2>&1 || true' EXIT
docker compose -f "$F" exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
docker compose -f "$F" exec -T alertmanager amtool check-config /etc/alertmanager/alertmanager.yml
ok "Prometheus config and rule file are valid"
wait_for "Prometheus scrapes all 3 servers" 120 eq "qv 'sum(up{job=\"nexusmq\"})'" 3
wait_for "exactly one leader" 60 eq "qv 'sum(nexusmq_raft_is_leader)'" 1
L=$(leader_port); [ -n "$L" ] || fail "no leader answers /api/health"
curl -fs -X PUT -H "X-Api-Key: $KEY" "localhost:$L/api/queues/orders" >/dev/null
curl -fs -H "X-Api-Key: $KEY" -H "Content-Type: application/json" \
  -d '[{"body":"1"},{"body":"2"},{"body":"3"},{"body":"4"},{"body":"5"}]' "localhost:$L/api/send/orders" >/dev/null
wait_for "every server reports the queue (the followers from their own copy)" 60 eq "qv 'count(nexusmq_entity_active_messages{entity=\"orders\"})'" 3
wait_for "the dashboards count it once: 5 waiting, not 15" 30 eq "qv 'sum(nexusmq_entity_active_messages{copy!=\"true\"})'" 5

echo "== Grafana"
wait_for "Grafana is up" 90 curl -fs "$G/api/health"
wait_for "the cluster dashboard is provisioned" 60 curl -fs -u admin:admin "$G/api/dashboards/uid/nexusmq-cluster"
wait_for "Grafana reaches Prometheus (leader count through Grafana = 1)" 30 eq \
  "curl -fsG -u admin:admin '$G/api/datasources/proxy/uid/prometheus/api/v1/query' --data-urlencode 'query=sum(nexusmq_raft_is_leader)' | jq -r '.data.result[0].value[1]'" 1
# Every query of both dashboards must be valid PromQL; the cluster panels must also return data now.
python3 - "$P" <<'PY'
import json, sys, urllib.parse, urllib.request
prom = sys.argv[1]
bad = []
for path, must_have_data in [("deploy/grafana/dashboards/nexusmq-cluster.json", True), ("deploy/grafana/dashboards/nexusmq.json", False)]:
    for panel in json.load(open(path))["panels"]:
        for t in panel.get("targets", []):
            expr = t["expr"].replace("$entity", ".*")
            url = prom + "/api/v1/query?" + urllib.parse.urlencode({"query": expr})
            try:
                r = json.load(urllib.request.urlopen(url))
            except Exception as e:
                bad.append(f"{panel['title']}: {expr}: {e}"); continue
            empty = not r["data"]["result"]
            # Rates and increases need a few minutes of history, and "Leader over time" etc. are fine; only flag empties that should not be.
            if r["status"] != "success": bad.append(f"{panel['title']}: {expr}: {r}")
            elif must_have_data and empty and not any(k in expr for k in ("rate(", "increase(")):
                bad.append(f"{panel['title']}: {expr}: no data")
            print(("  empty " if empty else "  data  ") + f"{panel['title']}: {expr}")
if bad:
    print("FAIL:", *bad, sep="\n  "); sys.exit(1)
PY
ok "every dashboard query works"

echo "== traces reach Jaeger"
J=http://localhost:16686
wait_for "Jaeger is up" 90 curl -fs -o /dev/null "$J/"
TRACE=4bf92f3577b34da6a3ce929d0e0e$(printf '%04x' $RANDOM)
TP="00-$TRACE-00f067aa0ba902b7-01"
curl -fs -X PUT -H "X-Api-Key: $KEY" "localhost:$L/api/queues/traced" >/dev/null || fail "create queue traced"
curl -fs -X POST -H "X-Api-Key: $KEY" -H "traceparent: $TP" -H 'Content-Type: application/json' \
  -d "[{\"body\":\"hello\",\"properties\":{\"traceparent\":\"$TP\"}}]" "localhost:$L/api/send/traced" >/dev/null || fail "traced send"
curl -fs -X POST -H "X-Api-Key: $KEY" "localhost:$L/api/receive/traced?mode=receiveanddelete" >/dev/null || fail "receive"
# Span names of the trace, from Jaeger's API v3 (OTLP JSON) or, failing that, its older UI API.
spans() {
  { curl -fs "$J/api/v3/traces/$TRACE" || curl -fs "$J/api/traces/$TRACE"; } 2>/dev/null \
    | jq -r '[.. | objects | select(has("spanId") or has("spanID")) | (.name // .operationName)] | sort | join(",")' 2>/dev/null
}
has_spans() { local n; n=$(spans); [[ $n == *"publish traced"* && $n == *"deliver traced"* && $n == *"POST /api/send/{**path}"* ]]; }
wait_for "the trace has the send request, publish and deliver spans" 60 has_spans
echo "   spans: $(spans)"
{ curl -fs "$J/api/v3/services" || curl -fs "$J/api/services"; } | jq -e '(.services // .data) | index("nexusmq")' >/dev/null \
  || fail "service nexusmq not in Jaeger"
ok "one trace from the traced request through publish to delivery"

echo "== stop the leader (a clean stop: it hands over first)"
case $L in 5680) SVC=nexusmq-1;; 5681) SVC=nexusmq-2;; 5682) SVC=nexusmq-3;; esac
docker compose -f "$F" stop "$SVC"
wait_for "another server leads" 30 bash -c "p=\$(for p in 5680 5681 5682; do curl -fs -m 2 localhost:\$p/api/health 2>/dev/null | grep -q '\"role\":\"Leader\"' && echo \$p; done); [ -n \"\$p\" ] && [ \"\$p\" != $L ]"
wait_for "Prometheus sees one leader again" 30 eq "qv 'sum(nexusmq_raft_is_leader)'" 1
wait_for "the hand-over is counted" 30 bash -c "[ \"\$(curl -fsG $P/api/v1/query --data-urlencode 'query=sum(nexusmq_raft_transfers_in_total)' | jq -r '.data.result[0].value[1]')\" -ge 1 ]"
wait_for "alert NexusMQServerDown fires" 150 firing NexusMQServerDown
wait_for "alert NexusMQQuorumAtRisk fires (one more failure would stop writes)" 150 firing NexusMQQuorumAtRisk
not_firing NexusMQNoLeader || fail "NexusMQNoLeader should not fire: two of three servers still lead and follow"
ok "NexusMQNoLeader does not fire"
wait_for "Alertmanager has the alert" 60 bash -c "curl -fs http://localhost:9093/api/v2/alerts | jq -e '.[] | select(.labels.alertname == \"NexusMQServerDown\")'"
for p in 5680 5681 5682; do [ "$p" = "$L" ] && continue
  wait_for "server :$p shows NexusMQServerDown firing in its alert inbox" 60 inbox $p NexusMQServerDown firing
done
curl -fs -H "X-Api-Key: $KEY" "localhost:$(for p in 5680 5681 5682; do [ "$p" != "$L" ] && echo $p && break; done)/api/alerts" \
  | jq -e '.[] | select(.name == "NexusMQServerDown") | .runbookUrl | endswith("RUNBOOK.md#nexusmqserverdown")' >/dev/null \
  || fail "the alert in the inbox should carry its runbook link"
ok "the alert in the inbox links to its runbook section"

echo "== start it again"
docker compose -f "$F" start "$SVC"
wait_for "all 3 servers scraped again" 90 eq "qv 'sum(up{job=\"nexusmq\"})'" 3
wait_for "NexusMQServerDown clears" 90 not_firing NexusMQServerDown
wait_for "NexusMQQuorumAtRisk clears" 90 not_firing NexusMQQuorumAtRisk
for p in 5680 5681 5682; do [ "$p" = "$L" ] && continue
  wait_for "server :$p shows NexusMQServerDown resolved" 120 inbox $p NexusMQServerDown resolved
done
echo "ALL MONITORING CHECKS PASSED"
