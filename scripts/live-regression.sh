#!/usr/bin/env bash
# shellcheck disable=SC2046  # cluster_env output is intentionally word-split into VAR=value args
# NexusMQ live regression: starts real servers and checks every feature end to end
# (samples, CLI, access keys, rate limits, audit, message browser, HTTPS, metrics/dashboard,
#  primary/standby failover, Raft cluster leader kill, membership changes, minority refusal, benchmarks).
#
#   ./scripts/live-regression.sh            # everything (~6-8 minutes)
#   ONLY="cluster ha" ./scripts/live-regression.sh
#   OLD_SERVER=/path/to/older/NexusMQ.Server.dll ./scripts/live-regression.sh   # adds the upgrade checks
#
# Needs: .NET 10 SDK, curl, python3, openssl. Optional: node (dashboard JS check), actionlint, docker.
# Exit code = number of failed checks.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="${WORK:-/tmp/nexusmq-regression}"
rm -rf "$WORK"; mkdir -p "$WORK"
PASSES=0; FAILS=0; WARNS=0; SKIPS=0
RESULTS=()
PIDS=()

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { PASSES=$((PASSES+1)); RESULTS+=("PASS  $*"); printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { FAILS=$((FAILS+1));   RESULTS+=("FAIL  $*"); printf '  \033[31mFAIL\033[0m %s\n' "$*"; }
warn() { WARNS=$((WARNS+1));   RESULTS+=("WARN  $*"); printf '  \033[33mWARN\033[0m %s\n' "$*"; }
skip() { SKIPS=$((SKIPS+1));   RESULTS+=("SKIP  $*"); printf '  SKIP %s\n' "$*"; }
check() { local name="$1"; shift; if "$@"; then pass "$name"; else fail "$name"; fi; }
want() { [[ -z "${ONLY:-}" || " $ONLY " == *" $1 "* ]]; }

cleanup() { for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done; }
trap cleanup EXIT

SRV="$ROOT/src/NexusMQ.Server/bin/Release/net10.0/NexusMQ.Server.dll"
CLI_DLL="$ROOT/src/NexusMQ.Cli/bin/Release/net10.0/nexusmq.dll"
CHAOS_DLL="$ROOT/tools/NexusMQ.ChaosClient/bin/Release/net10.0/nexusmq-chaos.dll"
cli() { dotnet "$CLI_DLL" "$@"; }

# start <name> <port> [VAR=value ...]   → server PID in $LAST_PID, waits until healthy
start() {
  local name="$1" port="$2"; shift 2
  local scheme="http"; [[ " $* " == *"HTTPS=1"* ]] && scheme="https"
  local args=(); for a in "$@"; do [[ "$a" == HTTPS=1 ]] || args+=("$a"); done
  local urls="$scheme://localhost:$port"
  setsid env NexusMQ__DataDirectory="$WORK/$name-data" "${args[@]}" dotnet "$SRV" --urls "$urls" >> "$WORK/$name.log" 2>&1 < /dev/null &
  LAST_PID=$!; PIDS+=("$LAST_PID"); echo "$LAST_PID" > "$WORK/$name.pid"
  for _ in $(seq 1 60); do curl -ksf "$urls/api/health" >/dev/null 2>&1 && return 0; sleep 0.5; done
  echo "server $name did not start; log:"; tail -20 "$WORK/$name.log"; return 1
}
stop() { local pid; pid=$(cat "$WORK/$1.pid" 2>/dev/null) && kill -9 "$pid" 2>/dev/null; sleep 0.5; }
leader_port() { curl -s "localhost:$1/api/health" | python3 -c "import json,sys;print((json.load(sys.stdin).get('leader') or '').rsplit(':',1)[-1])"; }
json_get() { python3 -c "import json,sys;d=json.load(sys.stdin);print(eval(sys.argv[1]))" "$1"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

# ------------------------------------------------------------------------------------------ build
say "Build (Release, whole solution)"
if dotnet build "$ROOT/NexusMQ.sln" -c Release > "$WORK/build.log" 2>&1; then pass "solution builds"
elif grep -q "NU1301" "$WORK/build.log"; then
  # No access to nuget.org (offline / locked-down machine): build everything that needs no packages.
  warn "nuget.org unreachable; building all projects except the xUnit test project"
  OK=1
  for p in "$ROOT"/src/*/*.csproj "$ROOT"/samples/*/*.csproj "$ROOT"/tools/*/*.csproj; do
    dotnet build "$p" -c Release >> "$WORK/build.log" 2>&1 || { OK=0; echo "  build failed: $p"; }
  done
  if [[ $OK == 1 ]]; then pass "all non-test projects build"; else fail "projects build (see $WORK/build.log)"; exit 1; fi
else fail "solution builds (see $WORK/build.log)"; exit 1; fi
WARNINGS=$(grep -cE "warning CS" "$WORK/build.log" || true)
[[ "$WARNINGS" == 0 ]] && pass "no compiler warnings" || warn "$WARNINGS compiler warnings"

# ------------------------------------------------------------------------------------------ samples
if want samples; then
  say "Samples: producer + consumer on one server (queues, topics, exchanges, scheduling, dead-lettering)"
  start single 5700
  dotnet "$ROOT/samples/Sample.Producer/bin/Release/net10.0/Sample.Producer.dll" http://localhost:5700 > "$WORK/producer.log" 2>&1
  check "producer ran" grep -q "Dashboard" "$WORK/producer.log"
  timeout -s INT 25 dotnet "$ROOT/samples/Sample.Consumer/bin/Release/net10.0/Sample.Consumer.dll" http://localhost:5700 > "$WORK/consumer.log" 2>&1
  check "consumer processed 11 orders (10 + 1 scheduled)" test "$(grep -c '^\[orders\]' "$WORK/consumer.log")" -eq 11
  check "topic subscription with filter got 10 order events" test "$(grep -c 'events/billing' "$WORK/consumer.log")" -eq 10
  check "topic exchange routed *.error to errors queue" grep -q "\[errors\] payment gateway timeout" "$WORK/consumer.log"
  check "poison message dead-lettered after MaxDeliveryCount" grep -q "\[dead-letter\] poison-1: MaxDeliveryCountExceeded" "$WORK/consumer.log"

  say "Sample.WebApp: embedded broker, DI handlers, SQL filter, ordered sessions"
  setsid env NexusMQ__Url=http://localhost:5701 NexusMQ__DataDirectory="$WORK/webapp-data" \
    dotnet "$ROOT/samples/Sample.WebApp/bin/Release/net10.0/Sample.WebApp.dll" --urls http://localhost:5701 > "$WORK/webapp.log" 2>&1 < /dev/null &
  PIDS+=("$!"); WEBAPP_PID=$!
  for _ in $(seq 1 60); do curl -sf localhost:5701/api/health >/dev/null && break; sleep 0.5; done
  for i in 1 2; do curl -s -X POST localhost:5701/orders -H 'Content-Type: application/json' -d "{\"orderId\":\"R-$i\",\"customer\":\"c$i\",\"total\":$((i*70))}" >/dev/null; done
  sleep 4
  curl -s localhost:5701/orders > "$WORK/webapp-orders.json"
  check "typed handler processed both orders" python3 -c "import json;d=json.load(open('$WORK/webapp-orders.json'));assert all('processed' in d[k] for k in ['R-1','R-2'])"
  check "SQL-filtered subscription flagged only the large order" python3 -c "import json;d=json.load(open('$WORK/webapp-orders.json'));assert any('billing' in e for e in d['R-2']) and not any('billing' in e for e in d['R-1'])"
  check "session steps handled in order with session state" python3 -c "
import json;d=json.load(open('$WORK/webapp-orders.json'))
for k in ['R-1','R-2']:
  s=[e for e in d[k] if e.startswith('shipment')]
  assert s==['shipment: start -> picked','shipment: picked -> packed','shipment: packed -> shipped'],s"
  kill -9 "$WEBAPP_PID" 2>/dev/null
fi

# ------------------------------------------------------------------------------------------ CLI + message browser
if want cli; then
  say "CLI: entities, send/peek/receive, dead letters, resend, delete-message, audit"
  [[ -f "$WORK/single.pid" ]] || start single 5700
  C=(--url http://localhost:5700)
  check "create queue" cli "${C[@]}" create queue clitest --max-delivery 1
  check "send with properties" bash -c "echo '{\"id\":1}' | dotnet '$CLI_DLL' --url http://localhost:5700 send clitest --subject order.created --prop region=eu >/dev/null"
  check "peek --json shows the property" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 peek clitest --json | grep -q '\"region\":\"eu\"'"
  cli "${C[@]}" receive clitest --abandon > /dev/null
  DLSEQ=$(cli "${C[@]}" peek 'clitest/$deadletter' --json | head -1 | json_get "d['sequenceNumber']")
  check "abandoned message moved to dead-letter queue" test -n "$DLSEQ"
  check "resend from dead-letter back to source" cli "${C[@]}" resend 'clitest/$deadletter' "$DLSEQ"
  SEQ=$(cli "${C[@]}" peek clitest --json | head -1 | json_get "d['sequenceNumber']")
  check "delete single message" cli "${C[@]}" delete-message clitest "$SEQ"
  cli "${C[@]}" create queue cligroups --max-delivery 1 >/dev/null
  for i in 1 2 3; do cli "${C[@]}" send cligroups "g$i" >/dev/null; done
  cli "${C[@]}" receive cligroups --max 3 --abandon > /dev/null
  check "deadletters groups them by reason" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 deadletters cligroups | grep -q 'MaxDeliveryCountExceeded'"
  GID=$(cli "${C[@]}" deadletters cligroups --json | python3 -c 'import json,sys; g=json.load(sys.stdin); assert len(g)==1 and g[0]["count"]==3, g; print(g[0]["id"])')
  check "a dead-letter group has an id" test -n "$GID"
  check "a dry run only counts" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 deadletters cligroups resend $GID --dry-run | grep -q 'would resend 3 of 3'"
  check "the dry run left them in place" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 deadletters cligroups --json | python3 -c 'import json,sys; assert json.load(sys.stdin)[0][\"count\"] == 3'"
  check "resend a whole group" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 deadletters cligroups resend $GID | grep -q 'resent 3 of 3'"
  check "the group is back in its queue" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 peek cligroups --json | wc -l | grep -qx 3"
  check "an unknown group fails cleanly" bash -c "! dotnet '$CLI_DLL' --url http://localhost:5700 deadletters cligroups delete 0000000000 2>/dev/null"
  check "metrics count dead letters by reason" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_messages_deadlettered_by_reason_total{entity=\"cligroups\",reason=\"MaxDeliveryCountExceeded\"} 3'"
  check "create a queue with a byte limit that drops the oldest" cli "${C[@]}" create queue clicapped --max-bytes 2KB --overflow drop-oldest
  K1000=$(python3 -c 'print("x"*1000)')
  for i in 1 2 3; do cli "${C[@]}" send clicapped "$K1000" >/dev/null; done
  check "the oldest was dropped to make room" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 stats --json | python3 -c 'import json,sys; s=[x for x in json.load(sys.stdin) if x[\"path\"]==\"clicapped\"][0]; assert (s[\"active\"], s[\"sizeBytes\"], s[\"fillRatio\"], s[\"overflow\"])==(2,2000,0.9766,\"DropOldest\"), s'"
  check "stats shows how full it is" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 stats | grep clicapped | grep -q '98% (drops oldest)'"
  check "metrics count the dropped message" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_messages_overflowed_total{entity=\"clicapped\",action=\"dropped\"} 1'"
  cli "${C[@]}" create queue clistrict --max-size 1 >/dev/null
  cli "${C[@]}" send clistrict one >/dev/null
  check "a full queue refuses with QuotaExceeded" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 send clistrict two 2>&1 | grep -q 'QuotaExceeded'"
  check "a bad overflow value is a usage error" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 create queue clibad --overflow sometimes; test \$? -eq 2"
  check "create a queue that backs off failed messages" cli "${C[@]}" create queue cliretry --retry-delay 2s --retry-backoff exponential --max-retry-delay 1m --retry-jitter
  cli "${C[@]}" send cliretry flaky >/dev/null
  check "abandon with an explicit delay" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 receive cliretry --abandon --retry-after 3s | grep -q '1 message(s) abandoned'"
  check "stats shows the waiting retry" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 stats --json | python3 -c 'import json,sys; s=[x for x in json.load(sys.stdin) if x[\"path\"]==\"cliretry\"][0]; assert (s[\"active\"], s[\"retrying\"])==(0,1), s'"
  check "peek shows when it comes back" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 peek cliretry | grep -Eq 'retry in [1-3]s'"
  check "it is not delivered while it waits" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 receive cliretry --wait 0.5 | grep -q 'no messages'"
  check "it comes back after the delay" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 receive cliretry --wait 6 | grep -q 'deliveries=2'"
  check "metrics count the delayed retry" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_messages_retry_delayed_total{entity=\"cliretry\"} 1'"
  check "a bad retry delay is a usage error" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 create queue clibad --retry-delay soon; test \$? -eq 2"
  check "sessions refuse a retry delay" bash -c "! dotnet '$CLI_DLL' --url http://localhost:5700 create queue clibad --session --retry-delay 1s 2>/dev/null"
  cli "${C[@]}" create queue clipause >/dev/null
  check "pause receives with a reason" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 pause clipause --receive --reason 'db repair' | grep -q 'clipause is paused: receives (db repair)'"
  cli "${C[@]}" send clipause during-pause >/dev/null
  check "stats shows what is paused" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 stats | grep clipause | grep -q 'receives'"
  check "nothing is delivered while paused" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 receive clipause --wait 0.5 | grep -q 'no messages'"
  check "the doctor reports the pause" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 doctor | grep -q 'clipause has been paused for receives'"
  check "a re-declare does not resume it" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 create queue clipause --max-delivery 5 >/dev/null && dotnet '$CLI_DLL' --url http://localhost:5700 stats --json | python3 -c 'import json,sys; s=[x for x in json.load(sys.stdin) if x[\"path\"]==\"clipause\"][0]; assert s[\"status\"]==\"ReceiveDisabled\", s'"
  check "pause sends as well" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 pause clipause --send | grep -q 'paused: sends+receives'"
  check "a paused send is refused (exit 1)" bash -c "out=\$(dotnet '$CLI_DLL' --url http://localhost:5700 send clipause refused 2>&1); test \$? -eq 1 && echo \"\$out\" | grep -q 'paused for sends'"
  check "metrics show the pause" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_entity_receive_paused{entity=\"clipause\",kind=\"queue\"} 1'"
  check "resume delivers what waited" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 resume clipause | grep -q 'clipause is active' && dotnet '$CLI_DLL' --url http://localhost:5700 receive clipause --wait 3 | grep -q 'during-pause'"
  cli "${C[@]}" create queue clisearch --max-delivery 1 >/dev/null
  for c in C-17 C-18 C-17; do cli "${C[@]}" send clisearch "{\"customer\":\"$c\"}" --prop customerId=$c >/dev/null; done
  check "search by an application property" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clisearch \"customerId = 'C-17'\" | grep -q '2 match(es). clisearch: searched all 3'"
  check "search the body" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clisearch \"sys.Body LIKE '%C-18%'\" --json | python3 -c 'import json,sys; rows=[json.loads(l) for l in sys.stdin]; assert [r[\"properties\"][\"customerId\"] for r in rows]==[\"C-18\"], rows'"
  dotnet "$CLI_DLL" --url http://localhost:5700 receive clisearch --deadletter >/dev/null
  check "search includes dead letters with --dlq" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clisearch \"customerId = 'C-17'\" --dlq | grep -q '2 match(es). clisearch: searched all 2; clisearch/\$deadletter: searched all 1'"
  check "a bad filter is explained" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clisearch 'customerId =' 2>&1 | grep -qi 'unexpected end'"
  cli "${C[@]}" create queue clibulk >/dev/null
  cli "${C[@]}" create queue clibulk-review >/dev/null
  for c in A B A A; do cli "${C[@]}" send clibulk "order-$c" --prop customerId=$c >/dev/null; done
  check "a bulk dry run only counts" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clibulk \"customerId = 'A'\" --move --to clibulk-review --dry-run | grep -q 'clibulk: 3 match(es) in 4 message(s); would move 3'"
  check "move every match" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clibulk \"customerId = 'A'\" --move --to clibulk-review | grep -q 'clibulk: move 3 of 3'"
  check "delete needs --yes" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clibulk-review \"customerId = 'A'\" --delete | grep -q 'Add --yes to delete them for good'"
  check "delete every match with --yes" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clibulk-review \"customerId = 'A'\" --delete --yes | grep -q 'delete 3 of 3' && dotnet '$CLI_DLL' --url http://localhost:5700 stats --json | python3 -c 'import json,sys; s={x[\"path\"]:x[\"active\"] for x in json.load(sys.stdin)}; assert (s[\"clibulk\"], s[\"clibulk-review\"])==(1,0), s'"
  cli "${C[@]}" create queue clisched >/dev/null
  for t in 7200 600 3600; do cli "${C[@]}" send clisched "due-in-$t" --delay $t --prop tenant=acme >/dev/null; done
  check "scheduled lists by due time" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched | grep -A1 'DUE (LOCAL)' | grep -q 'due-in-600' && dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched | grep -q '3 scheduled; next in 1[0-9]m, last in 2h'"
  check "reschedule one with --in" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched reschedule 2 --in 3h | grep -q 'Message 2 on clisched is now due'"
  check "reschedule every match with --shift" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search clisched \"tenant = 'acme'\" --reschedule --shift -30m | grep -q 'clisched: reschedule 3 of 3'"
  check "deliver one now" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched reschedule 3 --now | grep -q 'deliverable now' && dotnet '$CLI_DLL' --url http://localhost:5700 receive clisched --wait 2 | grep -q 'due-in-3600'"
  check "cancel one" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched cancel 1 | grep -q 'Cancelled scheduled message 1' && dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched | grep -q '^1 scheduled'"
  check "a bad --at is explained" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 scheduled clisched reschedule 2 --at tomorrowish 2>&1 | grep -q 'is not a time'"
  # Webhooks: a tiny receiver (scripts/webhook-receiver.py) records what NexusMQ POSTs; "reject-me" gets 422.
  HOOKLOG=$(mktemp); python3 "$(dirname "$0")/webhook-receiver.py" 5790 "$HOOKLOG" & PIDS+=($!); sleep 0.5
  cli "${C[@]}" create queue clihook >/dev/null
  check "set a signed webhook" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 webhook clihook set --endpoint 'http://127.0.0.1:5790/in?token=t0p' --new-secret --timeout 5s | grep -q 'Secret (shown once'"
  cli "${C[@]}" send clihook "hello-hook" >/dev/null
  cli "${C[@]}" send clihook "reject-me" >/dev/null
  check "the webhook receives the message, signed" bash -c "for i in \$(seq 50); do grep -q hello-hook '$HOOKLOG' && break; sleep 0.2; done; grep hello-hook '$HOOKLOG' | grep -q '\"sig\": \"t='"
  check "a 4xx answer dead-letters with WebhookRejected" bash -c "for i in \$(seq 50); do dotnet '$CLI_DLL' --url http://localhost:5700 peek 'clihook/\$deadletter' | grep -q WebhookRejected && exit 0; sleep 0.3; done; exit 1"
  check "webhooks lists it without the token" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 webhooks | grep clihook | grep -q 'http://127.0.0.1:5790/in?…' && ! dotnet '$CLI_DLL' --url http://localhost:5700 webhooks --json | grep -q t0p"
  check "the topology hides the secret" bash -c "curl -s localhost:5700/api/topology | grep -q '\"secret\":\"\*\*\*\"'"
  check "metrics count the webhook" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_webhook_deliveries_total{entity=\"clihook\",result=\"ok\"} 1'"
  check "remove the webhook" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 webhook clihook remove | grep -q 'no longer pushes' && dotnet '$CLI_DLL' --url http://localhost:5700 webhooks | grep -q 'No webhooks'"
  cli "${C[@]}" create queue cliarch >/dev/null
  check "turn archiving on" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 archive cliarch set --keep 2d | grep -q 'keeps every completed message for 2d'"
  for c in A B A; do cli "${C[@]}" send cliarch "order-$c" --prop customerId=$c >/dev/null; cli "${C[@]}" receive cliarch >/dev/null; done
  check "the archive holds the completed messages" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 archive cliarch | grep -q 'Archive: 3 message(s)'"
  check "archived messages can be searched" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 search 'cliarch/\$archive' \"customerId = 'A'\" | grep -q '2 match(es)'"
  check "a replay dry run counts" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 replay cliarch --from 1h --filter \"customerId = 'A'\" --dry-run | grep -q '2 archived message(s) match; would replay 2 to cliarch'"
  check "replay sends them again" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 replay cliarch --filter \"customerId = 'A'\" | grep -q 'Replayed 2 of 2 to cliarch' && dotnet '$CLI_DLL' --url http://localhost:5700 peek cliarch | grep -c order-A | grep -q 2"
  check "an archive cannot be received from" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 receive 'cliarch/\$archive' 2>&1 | grep -q 'is an archive'"
  check "metrics count archived messages" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_entity_archived_messages{entity=\"cliarch\",kind=\"queue\"} 3'"
  cli "${C[@]}" create queue cliconsumed >/dev/null
  cli "${C[@]}" send cliconsumed waiting >/dev/null
  check "consumers lists a queue waiting with no consumer" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 consumers | grep -A20 'no consumer' | grep -q 'cliconsumed: 1'"
  timeout 20 dotnet "$CLI_DLL" --url http://localhost:5700 listen cliconsumed > "$WORK/listen.out" 2>&1 &
  LISTEN_PID=$!
  check "a listening CLI shows as a push consumer with its name" bash -c "for i in \$(seq 50); do dotnet '$CLI_DLL' --url http://localhost:5700 consumers cliconsumed --json | python3 -c 'import json,sys; r=json.load(sys.stdin); c=r[\"consumers\"]; assert c and c[0][\"kind\"]==\"push\" and c[0][\"client\"].startswith(\"nexusmq@\")' 2>/dev/null && exit 0; sleep 0.2; done; exit 1"
  check "metrics count the consumer" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_entity_consumers{entity=\"cliconsumed\",kind=\"queue\",via=\"push\"} 1'"
  kill "$LISTEN_PID" 2>/dev/null; wait "$LISTEN_PID" 2>/dev/null
  check "the listener got the waiting message" grep -q waiting "$WORK/listen.out"
  check "create a priority queue" cli "${C[@]}" create queue cliprio --max-priority 9
  cli "${C[@]}" send cliprio low --priority 1 >/dev/null; cli "${C[@]}" send cliprio plain >/dev/null; cli "${C[@]}" send cliprio urgent --priority 9 >/dev/null
  check "peek shows the priority" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 peek cliprio | grep -q 'priority=9'"
  check "receive takes the highest priority first" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 receive cliprio --max 3 --json | python3 -c 'import json,sys; b=[json.loads(l)[\"body\"] for l in sys.stdin]; assert b == [\"urgent\",\"low\",\"plain\"], b'"
  check "deleting it again fails cleanly" bash -c "! dotnet '$CLI_DLL' --url http://localhost:5700 delete-message clitest $SEQ 2>/dev/null"
  check "audit log recorded the actions" bash -c "dotnet '$CLI_DLL' --url http://localhost:5700 audit | grep -q 'messages/resend'"
  check "unknown command exits with 2" bash -c "dotnet '$CLI_DLL' bogus >/dev/null 2>&1; test \$? -eq 2"
  check "metrics endpoint exposes counters" bash -c "curl -s localhost:5700/api/metrics | grep -q 'nexusmq_messages_sent_total{entity=\"clitest\"}'"
  check "dashboard is served" bash -c "curl -s localhost:5700/ | grep -q '<title>NexusMQ Dashboard</title>'"
  if command -v node >/dev/null; then
    curl -s localhost:5700/ | python3 -c "import re,sys;print(chr(10).join(re.findall(r'<script>(.*?)</script>',sys.stdin.read(),re.S)))" > "$WORK/dash.js"
    check "dashboard JavaScript is valid" node --check "$WORK/dash.js"
  else skip "dashboard JavaScript check (node not installed)"; fi

  say "CLI as a .NET tool from the NuGet package"
  dotnet pack "$ROOT/src/NexusMQ.Cli" -c Release -o "$WORK/pkg" -p:Version=0.0.0-regression > "$WORK/pack.log" 2>&1
  dotnet tool install --tool-path "$WORK/tool" NexusMQ.Cli --version 0.0.0-regression --add-source "$WORK/pkg" --ignore-failed-sources > "$WORK/toolinstall.log" 2>&1
  check "tool installs and runs" "$WORK/tool/nexusmq" --url http://localhost:5700 stats
fi

# ------------------------------------------------------------------------------------------ access keys
if want keys; then
  say "Access keys, runtime keys, rotation, rate limits, audit of denials"
  start keys 5702 NexusMQ__ApiKey=master \
    NexusMQ__AccessKeys__0__Name=sender NexusMQ__AccessKeys__0__Key=send-key NexusMQ__AccessKeys__0__Rights=Send NexusMQ__AccessKeys__0__Entities__0=orders \
    NexusMQ__AccessKeys__1__Name=prom NexusMQ__AccessKeys__1__Key=mon-key NexusMQ__AccessKeys__1__Rights=Monitor
  K=localhost:5702
  code -X PUT -H 'X-Api-Key: master' $K/api/queues/orders >/dev/null
  check "no key → 401" test "$(code $K/api/stats)" = 401
  check "send key can send to its queue" test "$(code -X POST -H 'X-Api-Key: send-key' -H 'Content-Type: application/json' -d '[{"body":"x"}]' $K/api/send/orders)" = 200
  check "send key cannot receive → 403" test "$(code -X POST -H 'X-Api-Key: send-key' $K/api/receive/orders)" = 403
  check "send key cannot touch other queues → 403" test "$(code -X POST -H 'X-Api-Key: send-key' -H 'Content-Type: application/json' -d '[{"body":"x"}]' $K/api/send/other)" = 403
  check "monitor key reads metrics via ?apiKey=" test "$(code "$K/api/metrics?apiKey=mon-key")" = 200
  check "monitor key cannot manage → 403" test "$(code -X PUT -H 'X-Api-Key: mon-key' $K/api/queues/x)" = 403
  SECRET=$(cli --url http://$K --key master keys create app --rights Send --entity orders 2>/dev/null)
  check "runtime key works" test "$(code -X POST -H "X-Api-Key: $SECRET" -H 'Content-Type: application/json' -d '[{"body":"x"}]' $K/api/send/orders)" = 200
  NEW=$(cli --url http://$K --key master keys rotate app --grace 60 2>/dev/null)
  check "old secret still works during grace period" test "$(code -X POST -H "X-Api-Key: $SECRET" -H 'Content-Type: application/json' -d '[{"body":"x"}]' $K/api/send/orders)" = 200
  check "new secret works" test "$(code -X POST -H "X-Api-Key: $NEW" -H 'Content-Type: application/json' -d '[{"body":"x"}]' $K/api/send/orders)" = 200
  check "secret is not stored in plain text" bash -c "! grep -q '$NEW' '$WORK/keys-data/access-keys.json'"
  cli --url http://$K --key master keys limits app --rps 2 --burst 2 > /dev/null
  LIMITED=0; for _ in $(seq 1 8); do [[ "$(code -X POST -H "X-Api-Key: $NEW" -H 'Content-Type: application/json' -d '[{"body":"x"}]' $K/api/send/orders)" == 429 ]] && LIMITED=$((LIMITED+1)); done
  check "rate limit answers 429 when exceeded ($LIMITED of 8 limited)" test "$LIMITED" -ge 4
  check "audit log records denied requests" bash -c "dotnet '$CLI_DLL' --url http://$K --key master audit --result denied | grep -q denied"
  AM='{"version":"4","status":"firing","receiver":"r","alerts":[{"status":"firing","labels":{"alertname":"NexusMQDeadLetters","severity":"warning"},"annotations":{"summary":"dead letters waiting"},"startsAt":"2026-12-01T10:00:00Z","endsAt":"0001-01-01T00:00:00Z","fingerprint":"lr1"}]}'
  check "send key cannot post alerts → 403" test "$(code -X POST -H 'Authorization: Bearer send-key' -H 'Content-Type: application/json' -d "$AM" $K/api/alerts/alertmanager)" = 403
  check "Alertmanager webhook with a monitor key (Bearer) → 200" test "$(code -X POST -H 'Authorization: Bearer mon-key' -H 'Content-Type: application/json' -d "$AM" $K/api/alerts/alertmanager)" = 200
  check "CLI lists the firing alert" bash -c "dotnet '$CLI_DLL' --url http://$K --key mon-key alerts --firing | grep -q 'NexusMQDeadLetters'"
  stop keys
fi

# ------------------------------------------------------------------------------------------ HTTPS
# ------------------------------------------------------------------------------------------ backup and restore
if want backup; then
  say "Backup and restore with the CLI (durable servers, restart after restore)"
  start bsrc 5704 NexusMQ__ApiKey=master
  start bdst 5705 NexusMQ__ApiKey=master
  S=(--url http://localhost:5704 --key master); D=(--url http://localhost:5705 --key master)
  cli "${S[@]}" create queue jobs --max-delivery 1 >/dev/null
  cli "${S[@]}" create topic news >/dev/null; cli "${S[@]}" create subscription news all >/dev/null
  cli "${S[@]}" send jobs "job" --count 700 >/dev/null
  cli "${S[@]}" send news "headline" >/dev/null
  cli "${S[@]}" send jobs "tomorrow" --delay 86400 >/dev/null
  cli "${S[@]}" receive jobs --deadletter >/dev/null
  BK="$WORK/backup-test.json.gz"
  check "backup writes a gzipped file" bash -c "dotnet '$CLI_DLL' --url http://localhost:5704 --key master backup --out '$BK' >/dev/null && gzip -t '$BK'"
  check "backup inspect counts what is in it" bash -c "dotnet '$CLI_DLL' backup inspect '$BK' | grep -q '701 message(s), 1 dead letter(s)'"
  check "restore --dry-run changes nothing" bash -c "dotnet '$CLI_DLL' --url http://localhost:5705 --key master restore '$BK' --dry-run >/dev/null && [ \"\$(curl -s -H 'X-Api-Key: master' localhost:5705/api/stats)\" = '[]' ]"
  check "restore into an empty server" cli "${D[@]}" restore "$BK"
  check "restored: active, scheduled and dead letters" bash -c "curl -s -H 'X-Api-Key: master' localhost:5705/api/stats | python3 -c \"
import json,sys
s={x['path']:x for x in json.load(sys.stdin)}
j=s['jobs']; assert (j['active'], j['scheduled'], j['deadLetter']) == (699, 1, 1), j
assert s['news/subscriptions/all']['active'] == 1\""
  check "restoring twice is refused (exit 1)" bash -c "! dotnet '$CLI_DLL' --url http://localhost:5705 --key master restore '$BK' 2>/dev/null"
  stop bdst; start bdst 5705 NexusMQ__ApiKey=master
  check "restored messages survive a restart of the new server" bash -c "curl -s -H 'X-Api-Key: master' localhost:5705/api/stats | grep -q '\"active\":699'"
  check "a non-backup file is refused" bash -c "echo '{}' > '$WORK/not-a-backup.json'; ! dotnet '$CLI_DLL' --url http://localhost:5705 --key master restore '$WORK/not-a-backup.json' 2>/dev/null"
  stop bsrc; stop bdst
fi

if want https; then
  say "HTTPS: Kestrel certificate, HTTP + WebSocket (wss) through the CLI"
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$WORK/key.pem" -out "$WORK/cert.pem" -days 2 -subj "/CN=localhost" \
    -addext "subjectAltName=DNS:localhost" >/dev/null 2>&1
  openssl pkcs12 -export -out "$WORK/tls.pfx" -inkey "$WORK/key.pem" -in "$WORK/cert.pem" -passout pass:pw >/dev/null 2>&1
  start tls 5703 HTTPS=1 Kestrel__Certificates__Default__Path="$WORK/tls.pfx" Kestrel__Certificates__Default__Password=pw
  check "untrusted certificate is refused with a clear message" bash -c "dotnet '$CLI_DLL' --url https://localhost:5703 stats 2>&1 | grep -q 'not trusted'"
  cli --url https://localhost:5703 --insecure create queue tls >/dev/null
  cli --url https://localhost:5703 --insecure send tls "over TLS" >/dev/null
  timeout -s INT 8 dotnet "$CLI_DLL" --url https://localhost:5703 --insecure listen tls > "$WORK/tls-listen.log" 2>/dev/null
  check "push delivery over wss" grep -q "over TLS" "$WORK/tls-listen.log"
  stop tls
fi

# ------------------------------------------------------------------------------------------ primary / standby
if want ha; then
  say "High availability: primary + standby, hard-kill the primary under traffic"
  start ha-a 5710 NexusMQ__ApiKey=master
  start ha-b 5711 NexusMQ__ApiKey=master NexusMQ__Replication__Role=Standby NexusMQ__Replication__PrimaryUrl=http://localhost:5710 \
    NexusMQ__Replication__PrimaryKey=master NexusMQ__Replication__AutoFailover=true NexusMQ__Replication__FailoverAfterSeconds=5
  HA="http://localhost:5710,http://localhost:5711"
  cli --url "$HA" --key master create queue chaos >/dev/null
  cli --url "$HA" --key master create queue keep >/dev/null; cli --url "$HA" --key master send keep "survives failover" >/dev/null
  APP=$(cli --url "$HA" --key master keys create app --rights Send,Listen --entity chaos 2>/dev/null)
  sleep 2
  check "standby refuses clients with 503" test "$(code -H 'X-Api-Key: master' localhost:5711/api/stats)" = 503
  ( sleep 8; kill -9 "$(cat "$WORK/ha-a.pid")" ) &
  dotnet "$CHAOS_DLL" "$HA" "$APP" 25 chaos > "$WORK/ha-chaos.log" 2>&1; RC=$?
  grep SUMMARY "$WORK/ha-chaos.log" | sed 's/^/    /'
  if [[ $RC == 0 ]]; then pass "no confirmed message lost or duplicated across the failover"
  elif [[ $RC == 3 ]]; then warn "no loss, but duplicates after failover (allowed: at-least-once)"
  else fail "confirmed messages lost across the failover"; fi
  check "standby became primary" bash -c "curl -s localhost:5711/api/health | grep -q '\"role\":\"Primary\"'"
  check "data from before the failover survived" bash -c "dotnet '$CLI_DLL' --url http://localhost:5711 --key master peek keep | grep -q 'survives failover'"
  check "runtime key was replicated" test "$(code -X POST -H "X-Api-Key: $APP" -H 'Content-Type: application/json' -d '[{"body":"x"}]' localhost:5711/api/send/chaos)" = 200
  stop ha-b
fi

# ------------------------------------------------------------------------------------------ Raft cluster
cluster_env() { # cluster_env <id>
  echo NexusMQ__ApiKey=master NexusMQ__Cluster__NodeId="$1" NexusMQ__Cluster__Secret=regression-secret \
    NexusMQ__Cluster__Nodes__0__Id=a NexusMQ__Cluster__Nodes__0__Url=http://localhost:5720 \
    NexusMQ__Cluster__Nodes__1__Id=b NexusMQ__Cluster__Nodes__1__Url=http://localhost:5721 \
    NexusMQ__Cluster__Nodes__2__Id=c NexusMQ__Cluster__Nodes__2__Url=http://localhost:5722
}
id_of_port() { case "$1" in 5720) echo a;; 5721) echo b;; 5722) echo c;; 5723) echo d;; esac; }
id_of_mx() { case "$1" in 5733) echo x;; 5734) echo y;; 5735) echo z;; esac; }
port_of_id() { case "$1" in a) echo 5720;; b) echo 5721;; c) echo 5722;; d) echo 5723;; esac; }
wait_leader() { for _ in $(seq 1 40); do for p in "$@"; do L=$(leader_port "$p" 2>/dev/null); [[ -n "$L" ]] && { echo "$L"; return 0; }; done; sleep 0.5; done; return 1; }

if want restart; then
  say "Raft cluster: planned leader restart (clean stop hands over) and nexusmq cluster transfer"
  rs_env() {
    echo NexusMQ__ApiKey=master NexusMQ__Cluster__NodeId="$1" NexusMQ__Cluster__Secret=regression-secret \
      NexusMQ__Cluster__Nodes__0__Id=r1 NexusMQ__Cluster__Nodes__0__Url=http://localhost:5745 \
      NexusMQ__Cluster__Nodes__1__Id=r2 NexusMQ__Cluster__Nodes__1__Url=http://localhost:5746 \
      NexusMQ__Cluster__Nodes__2__Id=r3 NexusMQ__Cluster__Nodes__2__Url=http://localhost:5747
  }
  rs_id() { echo "r$(( $1 - 5744 ))"; }
  # shellcheck disable=SC2046
  { start r1 5745 $(rs_env r1); start r2 5746 $(rs_env r2); start r3 5747 $(rs_env r3); }
  RS="http://localhost:5745,http://localhost:5746,http://localhost:5747"
  LP=$(wait_leader 5745 5746 5747); check "a leader was elected" test -n "$LP"
  cli --url "$RS" --key master create queue chaos >/dev/null
  dotnet "$CHAOS_DLL" "$RS" master 16 chaos > "$WORK/restart-chaos.log" 2>&1 &
  CHAOS_PID=$!
  sleep 6
  LID=$(rs_id "$LP"); T0=$(date +%s%3N)
  pkill -TERM -f "urls http://localhost:$LP"          # a clean stop, like a service stop or docker stop
  while pgrep -f "urls http://localhost:$LP" > /dev/null; do sleep 0.1; done
  STOP_MS=$(( $(date +%s%3N) - T0 ))
  # shellcheck disable=SC2046
  start "$LID" "$LP" $(rs_env "$LID")                 # and back
  wait "$CHAOS_PID"; RC=$?
  SUMMARY=$(grep SUMMARY "$WORK/restart-chaos.log"); echo "    $SUMMARY stopTook=${STOP_MS}ms"
  PAUSE=$(grep -o 'longestPauseMs=[0-9]*' <<< "$SUMMARY" | cut -d= -f2)
  check "the stopping leader handed over first" grep -q "handed the leader role" "$WORK/$LID.log"
  check "it stopped within 5 s (was 30 s before 1.19)" test "$STOP_MS" -lt 5000
  check "writes paused under 1.5 s (an election alone takes 1.5 s or more)" test "${PAUSE:-99999}" -lt 1500
  check "no send failed during the hand-over" grep -q 'sendErrors=0' <<< "$SUMMARY"
  # A completion that arrives while the leader hands over is refused, so that message is delivered again: at-least-once.
  if [[ $RC == 0 ]]; then pass "planned restart: no confirmed message lost or duplicated"
  elif [[ $RC == 3 ]]; then warn "planned restart: no loss, some duplicates (allowed: at-least-once)"
  else fail "planned restart: confirmed messages lost"; fi

  LP=$(wait_leader 5745 5746 5747)
  TARGET=$(for p in 5745 5746 5747; do [[ $p != "$LP" ]] && { rs_id $p; break; }; done)
  OUT=$(cli --url "$RS" --key master cluster transfer "$TARGET" 2>&1)
  echo "    $OUT"
  check "nexusmq cluster transfer hands over to the chosen server" grep -q "^$TARGET is now the leader" <<< "$OUT"
  check "the chosen server leads" test "$(rs_id "$(wait_leader 5745 5746 5747)")" = "$TARGET"
  check "writes go on after the transfer" test "$(cli --url "$RS" --key master send chaos after-transfer >/dev/null 2>&1; echo $?)" = 0
  # Stale reads (1.20): a follower answers stats from its own copy when asked, and only then.
  FP=$(for p in 5745 5746 5747; do [[ $p != "$(wait_leader 5745 5746 5747)" ]] && { echo $p; break; }; done)
  check "a follower refuses plain stats (clients go to the leader)" bash -c "! dotnet $CLI_DLL --url http://localhost:$FP --key master stats >/dev/null 2>&1"
  check "a follower answers --stale stats from its own copy" bash -c "dotnet $CLI_DLL --url http://localhost:$FP --key master --stale stats | grep -q '^chaos '"
  check "it marks the answer as stale" bash -c "curl -s -D - -o /dev/null -H 'X-Api-Key: master' 'localhost:$FP/api/stats?stale=true' | grep -qi '^X-NexusMQ-Stale: true'"
  for n in r1 r2 r3; do pkill -9 -f "urls http://localhost:$(( 5744 + ${n#r} ))"; done
fi

if want cluster; then
  say "Raft cluster: 3 servers, hard-kill the leader under traffic"
  # shellcheck disable=SC2046
  start a 5720 $(cluster_env a); start b 5721 $(cluster_env b); start c 5722 $(cluster_env c)
  CL="http://localhost:5720,http://localhost:5721,http://localhost:5722"
  LP=$(wait_leader 5720 5721 5722); check "a leader was elected" test -n "$LP"
  cli --url "$CL" --key master create queue chaos >/dev/null
  cli --url "$CL" --key master create queue keep >/dev/null; cli --url "$CL" --key master send keep "survives everything" >/dev/null
  APP=$(cli --url "$CL" --key master keys create app --rights Send,Listen --entity chaos 2>/dev/null)
  LID=$(id_of_port "$LP")
  ( sleep 8; kill -9 "$(cat "$WORK/$LID.pid")" ) &
  dotnet "$CHAOS_DLL" "$CL" "$APP" 25 chaos > "$WORK/cluster-chaos.log" 2>&1; RC=$?
  grep SUMMARY "$WORK/cluster-chaos.log" | sed 's/^/    /'
  if [[ $RC == 0 ]]; then pass "leader killed: no confirmed message lost or duplicated"
  elif [[ $RC == 3 ]]; then warn "leader killed: no loss, some duplicates (allowed: at-least-once)"
  else fail "leader killed: confirmed messages lost"; fi
  NEWLP=$(wait_leader 5720 5721 5722); check "a new leader took over" test -n "$NEWLP" -a "$NEWLP" != "$LP"
  check "leader reports how recently each live peer answered" bash -c "curl -s -H 'X-Api-Key: master' localhost:$NEWLP/api/replication/status | python3 -c \"
import json,sys
c=json.load(sys.stdin)['cluster']; ms=c['peerLastContactMs']
alive=[k for k,v in ms.items() if v is not None and v < 2000]
assert len(alive) >= 1, ms\""
  check "dashboard has the Servers panel" bash -c "curl -s localhost:$NEWLP/ | grep -q 'id=\"clusterSection\"'"
  DOC=$(cli --url "$CL" --key master doctor); DRC=$?
  echo "$DOC" | sed 's/^/    /'
  check "doctor: a stopped server is a warning, not an error (exit 0)" test "$DRC" = 0
  check "doctor names the risk to the quorum" bash -c "echo '$DOC' | grep -q 'WARN   quorum .*one more failure stops writes'"
  check "doctor --strict fails on warnings" bash -c "! dotnet '$CLI_DLL' --url '$CL' --key master doctor --strict >/dev/null"

  say "Raft cluster: restarted server catches up"
  # shellcheck disable=SC2046
  start "$LID" "$LP" $(cluster_env "$LID")
  sleep 4
  STATUS=$(cli --url "$CL" --key master replication status)
  echo "$STATUS" | sed 's/^/    /'
  check "all three servers have the same committed log" bash -c "echo '$STATUS' | grep -o 'applied=[0-9]*' | sort -u | wc -l | grep -qx 1"
  check "doctor --strict passes once all three are back" cli --url "$CL" --key master doctor --strict
  check "doctor --json lists every server" bash -c "dotnet '$CLI_DLL' --url '$CL' --key master doctor --json | python3 -c 'import json,sys; assert len(json.load(sys.stdin)[\"servers\"]) == 3'"

  say "Raft cluster: add a server and remove the leader, under traffic"
  LP=$(wait_leader 5720 5721 5722); LID=$(id_of_port "$LP")
  (
    sleep 5
    setsid env NexusMQ__DataDirectory="$WORK/d-data" NexusMQ__ApiKey=master NexusMQ__Cluster__NodeId=d NexusMQ__Cluster__Secret=regression-secret \
      NexusMQ__Cluster__Join=true dotnet "$SRV" --urls http://localhost:5723 >> "$WORK/d.log" 2>&1 < /dev/null &
    echo $! > "$WORK/d.pid"
    sleep 4; dotnet "$CLI_DLL" --url "$CL" --key master cluster add d http://localhost:5723 >> "$WORK/membership.log" 2>&1
    sleep 2; dotnet "$CLI_DLL" --url "http://localhost:$LP" --key master cluster remove "$LID" >> "$WORK/membership.log" 2>&1
    sleep 3; kill -9 "$(cat "$WORK/$LID.pid")"
  ) &
  dotnet "$CHAOS_DLL" "$CL,http://localhost:5723" "$APP" 25 chaos > "$WORK/membership-chaos.log" 2>&1; RC=$?
  PIDS+=("$(cat "$WORK/d.pid" 2>/dev/null)")
  grep SUMMARY "$WORK/membership-chaos.log" | sed 's/^/    /'
  if [[ $RC == 0 ]]; then pass "membership changes: no confirmed message lost or duplicated"
  elif [[ $RC == 3 ]]; then warn "membership changes: no loss, some duplicates (allowed: at-least-once)"
  else fail "membership changes: confirmed messages lost"; fi
  MEMBERS=$(cli --url "$CL,http://localhost:5723" --key master cluster members)
  echo "$MEMBERS" | sed 's/^/    /'
  check "new server d is a member and the old leader is gone" bash -c "echo '$MEMBERS' | grep -q '^d ' && ! echo '$MEMBERS' | grep -q '^$LID '"
  check "first message survived everything" bash -c "dotnet '$CLI_DLL' --url '$CL,http://localhost:5723' --key master peek keep | grep -q 'survives everything'"

  say "Raft cluster: a minority refuses writes"
  ALIVE=(); for id in a b c d; do [[ "$id" == "$LID" ]] && continue; ALIVE+=("$id"); done
  stop "${ALIVE[0]}"; stop "${ALIVE[1]}"
  SURV="${ALIVE[2]}"; SP=$(port_of_id "$SURV")
  sleep 3
  check "the last server refuses a write" bash -c "! dotnet '$CLI_DLL' --url http://localhost:$SP --key master send keep 'must not exist' 2>/dev/null"
  # shellcheck disable=SC2046
  if [[ "${ALIVE[0]}" == d ]]; then
    setsid env NexusMQ__DataDirectory="$WORK/d-data" NexusMQ__ApiKey=master NexusMQ__Cluster__NodeId=d NexusMQ__Cluster__Secret=regression-secret \
      NexusMQ__Cluster__Join=true dotnet "$SRV" --urls http://localhost:5723 >> "$WORK/d.log" 2>&1 < /dev/null & PIDS+=("$!")
  else start "${ALIVE[0]}" "$(port_of_id "${ALIVE[0]}")" $(cluster_env "${ALIVE[0]}"); fi
  sleep 5
  check "with a majority back, writes work again" cli --url "$CL,http://localhost:5723" --key master send keep "after recovery"
  check "the refused message never appeared" bash -c "! dotnet '$CLI_DLL' --url '$CL,http://localhost:5723' --key master peek keep | grep -q 'must not exist'"
fi

# ------------------------------------------------------------------------------------------ upgrade from an older version
if want upgrade; then
  say "Upgrade: data written by an older server, read by this one (single server and mixed-version cluster)"
  if [[ -z "${OLD_SERVER:-}" || ! -f "${OLD_SERVER:-}" ]]; then
    skip "upgrade checks (set OLD_SERVER to an older NexusMQ.Server.dll)"
  else
    head -c 20000 /dev/urandom > "$WORK/big.bin"
    python3 -c "import base64,json,sys;print(json.dumps([{'subject':'big','bodyBase64':base64.b64encode(open(sys.argv[1],'rb').read()).decode()}]))" "$WORK/big.bin" > "$WORK/big.json"
    WANT=$(sha256sum "$WORK/big.bin" | cut -c1-16)
    big_sha() { curl -s "${@:2}" "$1/api/peek/up?max=50" | python3 -c "
import json,sys,base64,hashlib
for m in json.load(sys.stdin):
  if m.get('subject')=='big': print(hashlib.sha256(base64.b64decode(m['bodyBase64'])).hexdigest()[:16])"; }
    # single server: old writes, new reads (and converts the files)
    setsid env NexusMQ__DataDirectory="$WORK/up-single" dotnet "$OLD_SERVER" --urls http://localhost:5730 >> "$WORK/up-old.log" 2>&1 < /dev/null &
    for _ in $(seq 1 60); do curl -sf localhost:5730/api/health >/dev/null && break; sleep 0.5; done
    code -X PUT localhost:5730/api/queues/up >/dev/null
    for i in 1 2 3; do code -X POST -H 'Content-Type: application/json' -d "[{\"body\":\"msg $i\"}]" localhost:5730/api/send/up >/dev/null; done
    code -X POST -H 'Content-Type: application/json' --data-binary @"$WORK/big.json" localhost:5730/api/send/up >/dev/null
    pkill -9 -f "urls http://localhost:5730"; sleep 1
    start up-new 5731 NexusMQ__DataDirectory="$WORK/up-single"
    check "messages written by the older server are all there" bash -c "curl -s localhost:5731/api/stats | grep -q '\"active\":4'"
    check "binary body survived the upgrade byte for byte" test "$(big_sha http://localhost:5731)" = "$WANT"
    check "journal converted to the current format" bash -c "head -c 8 '$WORK/up-single/entities/up.journal' | grep -q NMQBIN1"
    stop up-new

    # mixed-version cluster: x runs this version with a short election timeout (so it is the one that stands for leader),
    # y and z run the older version. Elections must still work both ways (PreVote is negotiated, older peers count as yes).
    mx_env() { # mx_env <id> <electionMs>
      echo NexusMQ__ApiKey=master NexusMQ__Cluster__NodeId="$1" NexusMQ__Cluster__Secret=regression-secret \
        NexusMQ__Cluster__ElectionTimeoutMs="$2" NexusMQ__Cluster__HeartbeatMs=150 \
        NexusMQ__Cluster__Nodes__0__Id=x NexusMQ__Cluster__Nodes__0__Url=http://localhost:5733 \
        NexusMQ__Cluster__Nodes__1__Id=y NexusMQ__Cluster__Nodes__1__Url=http://localhost:5734 \
        NexusMQ__Cluster__Nodes__2__Id=z NexusMQ__Cluster__Nodes__2__Url=http://localhost:5735
    }
    mx_send() { curl -s -o /dev/null -w '%{http_code}' -H 'X-Api-Key: master' -H 'Content-Type: application/json' -d "[{\"body\":\"$2\"}]" "localhost:$1/api/send/mx"; }
    # A new leader answers 503 until its first entry is committed (a client retries): retry for up to 10 s, print the last code.
    mx_send_ok() { local c; for _ in $(seq 1 20); do c=$(mx_send "$@"); [[ $c == 200 ]] && break; sleep 0.5; done; echo "$c"; }
    mx_active() { curl -s -H 'X-Api-Key: master' "localhost:$1/api/stats" | python3 -c "import json,sys;print(next((s['active'] for s in json.load(sys.stdin) if s['path']=='mx'),-1))"; }
    # shellcheck disable=SC2046
    { start x 5733 $(mx_env x 400); SRV="$OLD_SERVER" start y 5734 $(mx_env y 3000); SRV="$OLD_SERVER" start z 5735 $(mx_env z 3000); }
    LP=$(wait_leader 5733 5734 5735)
    check "mixed cluster: this version is elected with the older servers' votes" test "$LP" = 5733
    code -X PUT -H 'X-Api-Key: master' localhost:5733/api/queues/mx >/dev/null
    check "mixed cluster: write confirmed" test "$(mx_send_ok 5733 one)" = 200
    stop x; sleep 1
    LP=$(for _ in $(seq 1 40); do L=$(leader_port 5734); [[ -n "$L" && "$L" != 5733 ]] && { echo "$L"; break; }; sleep 0.5; done)
    check "mixed cluster: the older servers elect one of themselves" test -n "$LP"
    check "mixed cluster: write confirmed by the older servers" test "$(mx_send_ok "$LP" two)" = 200
    # shellcheck disable=SC2046
    start x 5733 $(mx_env x 400); sleep 3
    check "mixed cluster: this version rejoins without forcing an election" test "$(leader_port 5733)" = "$LP"
    stop "$(id_of_mx "$LP")"; sleep 1
    LP=$(for _ in $(seq 1 40); do L=$(leader_port 5733); [[ "$L" == 5733 ]] && { echo "$L"; break; }; sleep 0.5; done)
    if [[ "$LP" != 5733 ]]; then
      # Both are valid Raft outcomes: if the older server's election timer fired first, it won. Then hand the role to this
      # version, which also needs the older server's vote (a transfer skips PreVote and the leader check, not the vote).
      OTHER=$(leader_port 5733)
      if [[ "$OTHER" == 5734 || "$OTHER" == 5735 ]]; then
        echo "    (the older server $OTHER won the election first; handing the leader role to this version)"
        curl -s -o /dev/null -X POST -H 'X-Api-Key: master' "localhost:$OTHER/api/cluster/leader/transfer?to=x"
        LP=$(for _ in $(seq 1 40); do L=$(leader_port 5733); [[ "$L" == 5733 ]] && { echo "$L"; break; }; sleep 0.5; done)
      fi
    fi
    check "mixed cluster: this version takes over with the remaining older server's vote" test "$LP" = 5733
    if [[ "$LP" != 5733 ]]; then # say why: each server's view of the cluster, and the end of its log
      for p in 5733 5734 5735; do
        echo "    --- $p replication status:"; curl -s -m 3 -H 'X-Api-Key: master' "localhost:$p/api/replication/status" \
          | python3 -c "import json,sys;c=json.load(sys.stdin).get('cluster') or {};print('     ',{k:c.get(k) for k in ['nodeId','role','term','leaderId','lastLogIndex','commitIndex','preVoteRounds','electionsStarted','leaderContactMs']})" 2>/dev/null || echo "      (no answer)"
      done
      for n in x y z; do echo "    --- $n.log (last lines):"; grep -vE '^\s*$' "$WORK/$n.log" | tail -n 25 | sed 's/^/      /'; done
    fi
    check "mixed cluster: write confirmed" test "$(mx_send_ok 5733 three)" = 200
    check "mixed cluster: all three confirmed messages are there" test "$(mx_active 5733)" = 3
    for n in x y z; do stop $n; done
  fi
fi

# ------------------------------------------------------------------------------------------ benchmarks
if want bench; then
  say "Benchmarks (informational)"
  BENCH="$ROOT/samples/Sample.Benchmark/bin/Release/net10.0/Sample.Benchmark.dll"
  [[ -f "$WORK/single.pid" ]] && kill -0 "$(cat "$WORK/single.pid")" 2>/dev/null || start single 5700
  echo "    single server:"; dotnet "$BENCH" http://localhost:5700 3000 2>&1 | tail -3 | sed 's/^/      /'
  for p in 5720 5721 5722 5723; do kill -9 "$(cat "$WORK/$(id_of_port $p).pid" 2>/dev/null)" 2>/dev/null; done
  rm -rf "$WORK"/a-data "$WORK"/b-data "$WORK"/c-data "$WORK"/d-data
  # shellcheck disable=SC2046
  start a 5720 $(cluster_env a); start b 5721 $(cluster_env b); start c 5722 $(cluster_env c); wait_leader 5720 5721 5722 >/dev/null
  echo "    3-node cluster:"; dotnet "$BENCH" "http://localhost:5720,http://localhost:5721,http://localhost:5722" 3000 master 2>&1 | tail -3 | sed 's/^/      /'
  pass "benchmarks ran"
fi

# ------------------------------------------------------------------------------------------ tooling
if want tooling; then
  say "Workflows and container"
  if command -v actionlint >/dev/null; then check "GitHub Actions workflows are valid (actionlint)" actionlint "$ROOT"/.github/workflows/*.yml
  else skip "actionlint not installed"; fi
  if docker info >/dev/null 2>&1; then
    check "Docker image builds" docker build -q -t nexusmq:regression "$ROOT"
  else skip "Docker image build (no Docker daemon)"; fi
fi

# ------------------------------------------------------------------------------------------ summary
say "Summary"
printf '%s\n' "${RESULTS[@]}" | sed 's/^/  /'
printf '\n  %d passed, %d failed, %d warnings, %d skipped\n' "$PASSES" "$FAILS" "$WARNS" "$SKIPS"
exit "$FAILS"
