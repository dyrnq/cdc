#!/usr/bin/env bash
#
# The build of maven for the pipeline, with the retries that the rate limit of the central needs.
#
# The runners of the CI download the artifacts from the central, and the central refuses the
# bursts with a 429 (too many requests). The addresses of the runners are shared, and a cold
# cache turns every job into a burst: the key of the cache of the setup-java is the hash of the
# pom, so every change of the pom starts the jobs with an empty local repository, and the
# change of the pom is a daily business in this repository.
#
# The build is tried again when it fails. The artifacts that the first attempt fetched are in
# the local repository already, so the second one asks the central only for the ones that are
# missing, and the -U makes the resolver forget the failures that the central wrote down: without
# it the second attempt would fail at once with "was cached in the local repository".
#
#   ./scripts/mvn-ci.sh clean install
#   ./scripts/mvn-ci.sh clean install -DskipTests
#
# The number of the attempts (MVN_ATTEMPTS) and the pause between them (MVN_DELAY_SECONDS) are
# the environment variables of the run.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ATTEMPTS="${MVN_ATTEMPTS:-3}"
DELAY="${MVN_DELAY_SECONDS:-30}"

cd "$ROOT"

for attempt in $(seq 1 "$ATTEMPTS"); do
  status=0
  ./mvnw -B -U "$@" || status=$?
  if [ "$status" -eq 0 ]; then
    exit 0
  fi
  if [ "$attempt" -ge "$ATTEMPTS" ]; then
    echo "the build of maven failed after $ATTEMPTS attempts (the status $status)" >&2
    exit "$status"
  fi
  echo "the attempt $attempt of $ATTEMPTS of the build of maven failed (the status $status)," \
    "it is tried again in $DELAY seconds" >&2
  sleep "$DELAY"
done
