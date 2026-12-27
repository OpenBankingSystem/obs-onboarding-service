#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --help ]]; then
  cat <<'HELP'
Create and validate onboarding Kafka topics. Existing topics are described and
checked; their configuration and partition count are never changed automatically.

Environment:
  KAFKA_TOPICS_CLI              kafka-topics.sh executable (or use KAFKA_BIN_DIR)
  KAFKA_BIN_DIR                 directory containing the Kafka CLI scripts
  KAFKA_BOOTSTRAP_SERVERS       brokers, default localhost:9092
  KAFKA_CLIENT_CONFIG          optional readable Kafka SASL/TLS properties file
  KAFKA_PARTITIONS              default 6
  KAFKA_REPLICATION_FACTOR      default 3 (must fit available broker count)
  KAFKA_MIN_INSYNC_REPLICAS      default 2, at most the replication factor
  KAFKA_MAX_MESSAGE_BYTES       default 2097152, at least 1049600
  KAFKA_INCLUDE_V2              true adds V2 command and reply topics (default false)

For a single-broker local environment, explicitly set replication and minimum ISR
to 1. Production defaults use three replicas and require two in-sync replicas.
HELP
  exit 0
fi
if [[ $# != 0 ]]; then
  printf 'Unknown argument. Use --help.\n' >&2
  exit 2
fi

topics_cli=${KAFKA_TOPICS_CLI:-${KAFKA_BIN_DIR:+${KAFKA_BIN_DIR}/}kafka-topics.sh}
brokers=${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}
partitions=${KAFKA_PARTITIONS:-6}
replication=${KAFKA_REPLICATION_FACTOR:-3}
minimum_isr=${KAFKA_MIN_INSYNC_REPLICAS:-2}
max_message_bytes=${KAFKA_MAX_MESSAGE_BYTES:-2097152}

positive_integer() {
  if [[ ! $2 =~ ^[1-9][0-9]*$ || ${#2} -gt 9 ]]; then
    printf '%s must be a positive decimal integer.\n' "$1" >&2
    exit 2
  fi
}
positive_integer KAFKA_PARTITIONS "$partitions"
positive_integer KAFKA_REPLICATION_FACTOR "$replication"
positive_integer KAFKA_MIN_INSYNC_REPLICAS "$minimum_isr"
positive_integer KAFKA_MAX_MESSAGE_BYTES "$max_message_bytes"
if (( minimum_isr > replication || replication > 32767 )); then
  printf 'Minimum ISR must not exceed replication; replication must be <= 32767.\n' >&2
  exit 2
fi
if (( max_message_bytes < 1049600 )); then
  printf 'KAFKA_MAX_MESSAGE_BYTES must be >= 1049600 to fit a 1 MiB envelope and Kafka overhead.\n' >&2
  exit 2
fi
if [[ -z $brokers ]]; then
  printf 'KAFKA_BOOTSTRAP_SERVERS must not be empty.\n' >&2
  exit 2
fi
if ! command -v "$topics_cli" >/dev/null 2>&1; then
  printf 'Kafka topics CLI is unavailable: %s\n' "$topics_cli" >&2
  exit 2
fi
connection_args=(--bootstrap-server "$brokers")
if [[ -n ${KAFKA_CLIENT_CONFIG:-} ]]; then
  if [[ ! -r $KAFKA_CLIENT_CONFIG ]]; then
    printf 'KAFKA_CLIENT_CONFIG must be a readable file.\n' >&2
    exit 2
  fi
  connection_args+=(--command-config "$KAFKA_CLIENT_CONFIG")
fi

topics=(
  obs.onboarding.commands.rules.v1
  obs.onboarding.commands.corporate.v1
  obs.onboarding.commands.auth.v1
  obs.onboarding.commands.profile.v1
  obs.onboarding.commands.access.v1
  obs.onboarding.replies.v1
  obs.onboarding.events.v1
)

case ${KAFKA_INCLUDE_V2:-false} in
  true)
    # Lifecycle events use a separate, unchanged public contract.
    for topic in "${topics[@]}"; do
      if [[ $topic != obs.onboarding.events.v1 ]]; then
        topics+=("${topic%.v1}.v2")
      fi
    done
    ;;
  false) ;;
  *) printf 'KAFKA_INCLUDE_V2 must be true or false.\n' >&2; exit 2 ;;
esac

for topic in "${topics[@]}"; do
  "$topics_cli" "${connection_args[@]}" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor "$replication" \
    --config cleanup.policy=delete --config retention.ms=-1 --config retention.bytes=-1 \
    --config "min.insync.replicas=$minimum_isr" \
    --config unclean.leader.election.enable=false --config "max.message.bytes=$max_message_bytes"
  description=$("$topics_cli" "${connection_args[@]}" --describe --topic "$topic")
  printf '%s\n' "$description"

  # Kafka's topic summary exposes explicit topic overrides. Missing overrides
  # fail validation rather than relying on weaker or mutable broker defaults.
  summary=
  while IFS= read -r line; do
    if [[ $line == *"PartitionCount:"* && $line == *"ReplicationFactor:"* ]]; then
      summary=$line
      break
    fi
  done <<< "$description"
  if [[ ! $summary =~ PartitionCount:[[:space:]]*([0-9]+) ]]; then
    printf 'Cannot validate the topic description for %s.\n' "$topic" >&2
    exit 1
  fi
  actual_partitions=${BASH_REMATCH[1]}
  if [[ ! $summary =~ ReplicationFactor:[[:space:]]*([0-9]+) ]]; then
    printf 'Cannot validate replication for %s.\n' "$topic" >&2
    exit 1
  fi
  actual_replication=${BASH_REMATCH[1]}
  if (( actual_partitions < partitions || actual_replication < replication )); then
    printf '%s has fewer partitions or replicas than requested; repair it explicitly and rerun.\n' "$topic" >&2
    exit 1
  fi
  config_regex='(^|[[:space:],])cleanup\.policy=delete([,[:space:]]|$)'
  retention_regex='(^|[[:space:],])retention\.ms=-1([,[:space:]]|$)'
  retention_bytes_regex='(^|[[:space:],])retention\.bytes=-1([,[:space:]]|$)'
  election_regex='(^|[[:space:],])unclean\.leader\.election\.enable=false([,[:space:]]|$)'
  if [[ ! $summary =~ $config_regex || ! $summary =~ $retention_regex \
       || ! $summary =~ $retention_bytes_regex || ! $summary =~ $election_regex ]]; then
    printf '%s lacks explicit delete-only, unlimited retention, or safe leader-election settings; repair it explicitly and rerun.\n' "$topic" >&2
    exit 1
  fi
  isr_regex='(^|[[:space:],])min\.insync\.replicas=([0-9]+)([,[:space:]]|$)'
  if [[ ! $summary =~ $isr_regex ]]; then
    printf '%s lacks an explicit min.insync.replicas override.\n' "$topic" >&2
    exit 1
  fi
  actual_isr=${BASH_REMATCH[2]}
  size_regex='(^|[[:space:],])max\.message\.bytes=([0-9]+)([,[:space:]]|$)'
  if [[ ! $summary =~ $size_regex ]]; then
    printf '%s lacks an explicit max.message.bytes override.\n' "$topic" >&2
    exit 1
  fi
  actual_max_message_bytes=${BASH_REMATCH[2]}
  if (( actual_isr < minimum_isr || actual_isr > actual_replication || actual_max_message_bytes < max_message_bytes )); then
    printf '%s has weaker ISR or message-size settings than requested; repair it explicitly and rerun.\n' "$topic" >&2
    exit 1
  fi
done
