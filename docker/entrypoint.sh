#!/bin/sh
# Entry point of the rama-sail-graph image. The first argument picks the role:
#
#   ipc         SPARQL endpoint on an in-process Rama cluster (one container, data lost on exit)
#   conductor   Rama conductor            } a Rama cluster; see docker-compose.yml
#   supervisor  Rama supervisor           } (and docker-compose.two-workers.yml)
#   deploy      launch the module on the cluster unless it is already running
#   update      redeploy the module with this image's code (keeps the data)
#   sparql      SPARQL endpoint on the cluster
#   <other>     run that command, e.g. `rama moduleStatus rama-sail.core/RdfStorageModule`
#
# Settings come from environment variables; defaults are below.
set -eu

RAMA_HOME=${RAMA_HOME:-/opt/rama}
APP=/opt/rama-sail
MODULE=rama-sail.core/RdfStorageModule

RAMA_ZOOKEEPER_HOST=${RAMA_ZOOKEEPER_HOST:-zookeeper}
RAMA_ZOOKEEPER_PORT=${RAMA_ZOOKEEPER_PORT:-2181}
RAMA_CONDUCTOR_HOST=${RAMA_CONDUCTOR_HOST:-conductor}
RAMA_SUPERVISOR_HOST=${RAMA_SUPERVISOR_HOST:-$(hostname)}
RAMA_LOCAL_DIR=${RAMA_LOCAL_DIR:-/var/lib/rama}
CONDUCTOR_JAVA_OPTS=${CONDUCTOR_JAVA_OPTS:--Xmx512m}
SUPERVISOR_JAVA_OPTS=${SUPERVISOR_JAVA_OPTS:--Xmx256m}
RAMA_WORKER_JAVA_OPTS=${RAMA_WORKER_JAVA_OPTS:--Xmx2g}
RAMA_TASKS=${RAMA_TASKS:-4}
RAMA_THREADS=${RAMA_THREADS:-2}
RAMA_WORKERS=${RAMA_WORKERS:-1}   # worker processes; deploy waits for this many supervisors
SPARQL_PORT=${SPARQL_PORT:-7200}
SPARQL_AUTH_TOKEN=${SPARQL_AUTH_TOKEN:-}
# Writes are on when a token gates them; without one, only when asked for, since
# any web page can POST an update to a reachable server (see README.md).
if [ -n "$SPARQL_AUTH_TOKEN" ]; then SPARQL_ALLOW_UPDATES=${SPARQL_ALLOW_UPDATES:-true}
else SPARQL_ALLOW_UPDATES=${SPARQL_ALLOW_UPDATES:-false}; fi
SPARQL_CORS_ORIGIN=${SPARQL_CORS_ORIGIN:-*}
SPARQL_SYNC_COMMITS=${SPARQL_SYNC_COMMITS:-true}   # UPDATE returns once visible; false for bulk loads
# Inside the container the server must listen on every interface to be reachable
# through a published port; docker-compose.yml publishes it on 127.0.0.1 only.
SPARQL_BIND=${SPARQL_BIND:-0.0.0.0}
SPARQL_MAX_BODY=${SPARQL_MAX_BODY:-}             # bytes; default 10 MB, 0 = no limit
SPARQL_MAX_CONCURRENT=${SPARQL_MAX_CONCURRENT:-} # default 32, 0 = no limit

# The SPARQL server is a Rama client: Rama's release jars, then ours, as
# `rama runJava` orders them.
RAMA_CP="$RAMA_HOME/rama.jar:$RAMA_HOME/lib/*"
# RocksDB loads a native library; Java 25 warns unless this is set.
NATIVE_ACCESS="--enable-native-access=ALL-UNNAMED"
# Where Rama writes logs: daemon and worker logs under the release, worker
# stdout under local.dir.
RAMA_LOG_DIRS="$RAMA_HOME/logs $RAMA_LOCAL_DIR/logs"

write_rama_yaml() {
  cat > "$RAMA_HOME/rama.yaml" <<EOF
zookeeper.servers:
  - "$RAMA_ZOOKEEPER_HOST"
zookeeper.port: $RAMA_ZOOKEEPER_PORT
conductor.host: "$RAMA_CONDUCTOR_HOST"
supervisor.host: "$RAMA_SUPERVISOR_HOST"
local.dir: "$RAMA_LOCAL_DIR"
conductor.child.opts: "$NATIVE_ACCESS $CONDUCTOR_JAVA_OPTS"
supervisor.child.opts: "$NATIVE_ACCESS $SUPERVISOR_JAVA_OPTS"
EOF
}

# Copy Rama's log files to stdout, each line prefixed with its file name, so
# `docker compose logs` shows the daemon and its workers. Files already there
# (from before a restart) are followed from their end; files that appear later
# (a worker's log) from their start.
stream_logs() {
  # shellcheck disable=SC2086
  mkdir -p $RAMA_LOG_DIRS
  seen=" "
  from=0
  while :; do
    # shellcheck disable=SC2086
    for f in $(find $RAMA_LOG_DIRS -maxdepth 1 -type f \( -name '*.log' -o -name '*.out' \) 2>/dev/null); do
      case "$seen" in *" $f "*) continue ;; esac
      seen="$seen$f "
      name=$(basename "$f")
      (tail -F -n "$from" "$f" 2>/dev/null | sed -u "s|^|[$name] |") &
    done
    from=+1
    sleep 2
  done
}

# Run a daemon with Rama's own launcher (`rama conductor` / `rama supervisor`),
# which logs to files, and stream those files. The container stops when the
# daemon does. `docker stop` is passed on, but Rama's daemons ignore SIGTERM
# (checked Nov 28, 2026, Rama 1.10.0), so Docker kills them after its grace
# period (exit 137). Rama is built to recover from that: a microbatch is synced
# to disk before it counts as done.
run_daemon() { # conductor|supervisor
  stream_logs &
  streamer=$!
  sleep 1
  rama "$1" &
  daemon=$!
  trap 'kill -TERM "$daemon" 2>/dev/null' TERM INT
  status=0
  wait "$daemon" || status=$?
  # a signal ends `wait` early: wait until the daemon has really exited
  while kill -0 "$daemon" 2>/dev/null; do wait "$daemon" || status=$?; done
  sleep 1
  kill "$streamer" 2>/dev/null || true
  exit "$status"
}

run_sparql() { # extra server flags
  set -- --port "$SPARQL_PORT" --bind "$SPARQL_BIND" --cors-origin "$SPARQL_CORS_ORIGIN" "$@"
  [ -n "$SPARQL_MAX_BODY" ] && set -- "$@" --max-body "$SPARQL_MAX_BODY"
  [ -n "$SPARQL_MAX_CONCURRENT" ] && set -- "$@" --max-concurrent "$SPARQL_MAX_CONCURRENT"
  [ "$SPARQL_ALLOW_UPDATES" = "true" ] && set -- "$@" --allow-updates
  [ -n "$SPARQL_AUTH_TOKEN" ] && set -- "$@" --auth-token "$SPARQL_AUTH_TOKEN"
  [ "$SPARQL_SYNC_COMMITS" = "true" ] && set -- "$@" --sync-commits
  # shellcheck disable=SC2086
  exec java $NATIVE_ACCESS $SPARQL_JAVA_OPTS -Drama.home="$RAMA_HOME" \
    -Dlog4j.configurationFile="file:$APP/log4j2-server.properties" \
    -cp "$RAMA_CP:$APP/rama-sail-sparql.jar:$RAMA_HOME" \
    rama_sail.server.sparql "$@"
}

status_field() { # field [status JSON]; with no JSON, asks the conductor
  json=${2:-$(rama moduleStatus "$MODULE" 2>/dev/null)}
  echo "$json" | sed -n "s/.*\"$1\":\"\([^\"]*\)\".*/\1/p" | head -n 1
}
module_state() { status_field moduleState; }

wait_for() { # description seconds command...
  what=$1 secs=$2; shift 2
  i=0
  until "$@"; do
    i=$((i + 5))
    if [ "$i" -ge "$secs" ]; then echo "Timed out waiting for $what" >&2; exit 1; fi
    sleep 5
  done
}

conductor_ready() { [ "$(rama conductorReady 2>/dev/null | tail -n 1)" = "true" ]; }
supervisors_up() { [ "$(rama numSupervisors 2>/dev/null | tail -n 1)" -ge "$RAMA_WORKERS" ] 2>/dev/null; }
module_running() { [ "$(module_state)" = "RUNNING" ]; }

deploy() {
  wait_for "the conductor" 300 conductor_ready
  wait_for "$RAMA_WORKERS supervisor(s)" 300 supervisors_up
  state=$(module_state)
  echo "Module state: ${state:-none}"
  case "$state" in
    RUNNING) echo "$MODULE is already running; to load new code use: docker compose run --rm deploy update"; return 0 ;;
    ""|NOT_ALIVE) ;;
    *) echo "Waiting for $MODULE to finish $state"; wait_for "$MODULE to run" 600 module_running; return 0 ;;
  esac
  printf 'worker.child.opts: "%s"\n' "$RAMA_WORKER_JAVA_OPTS" > /tmp/worker-overrides.yaml
  attempt=1
  while :; do
    out=$(rama deploy --action launch --jar "$APP/rama-sail-module.jar" --module "$MODULE" \
            --tasks "$RAMA_TASKS" --threads "$RAMA_THREADS" --workers "$RAMA_WORKERS" --replicationFactor 1 \
            --configOverrides /tmp/worker-overrides.yaml 2>&1) || true
    echo "$out"
    # A launch onto an existing module fails but leaves the old one running, so
    # only "deploy - Done!" counts as success.
    if echo "$out" | grep -q "deploy - Done!"; then break; fi
    # A just-started supervisor may not be registered yet (rama-cluster skill notes).
    if echo "$out" | grep -q "Not enough available" && [ "$attempt" -lt 12 ]; then
      attempt=$((attempt + 1)); sleep 5; continue
    fi
    echo "Deploy failed" >&2; exit 1
  done
  wait_for "$MODULE to run" 600 module_running
  echo "$MODULE is running"
}

# An update starts a new module instance; it is done when reads have moved to it.
update_done() {
  json=$(rama moduleStatus "$MODULE" 2>/dev/null)
  read_target=$(status_field readTargetId "$json")
  [ "$(status_field moduleState "$json")" = "RUNNING" ] \
    && [ -n "$read_target" ] && [ "$read_target" != "$old_target" ] \
    && [ "$read_target" = "$(status_field appendTargetId "$json")" ]
}

update() {
  wait_for "the conductor" 300 conductor_ready
  wait_for "$MODULE to run" 600 module_running
  old_target=$(status_field readTargetId)
  out=$(rama deploy --action update --jar "$APP/rama-sail-module.jar" --module "$MODULE" 2>&1) || true
  echo "$out"
  if ! echo "$out" | grep -q "deploy - Done!"; then
    # The new code drops PStates the running module still has, or removes
    # fields from one (0.2.0 changed the storage layout): Rama refuses the
    # update (IncorrectlySpecifiedDeleteException / InvalidSchemaUpdateException,
    # naming them) and keeps the old module running; the data cannot move over.
    if echo "$out" | grep -qE 'IncorrectlySpecifiedDeleteException|InvalidSchemaUpdateException'; then
      cat >&2 <<'MSG'
Update failed: this version changed the module's storage layout (its PStates),
so the running module cannot be updated in place. Start from empty
storage and load your data again:
  docker compose down -v
  docker compose up -d
MSG
    else
      echo "Update failed" >&2
    fi
    exit 1
  fi
  wait_for "the update to finish" 900 update_done
  echo "$MODULE is running the new code"
}

write_rama_yaml
role=${1:-ipc}
[ $# -gt 0 ] && shift
case "$role" in
  ipc)
    SPARQL_JAVA_OPTS=${SPARQL_JAVA_OPTS:--Xss6m -Xmx3g}
    run_sparql --mode ipc "$@" ;;
  sparql)
    SPARQL_JAVA_OPTS=${SPARQL_JAVA_OPTS:--Xss6m -Xmx1g}
    run_sparql --mode cluster --host "$RAMA_CONDUCTOR_HOST" "$@" ;;
  conductor|supervisor) run_daemon "$role" ;;
  deploy)     deploy ;;
  update)     update ;;
  *)          exec "$role" "$@" ;;
esac
