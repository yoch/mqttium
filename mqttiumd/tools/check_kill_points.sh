#!/usr/bin/env bash
# Refuses a build of the workspace in which a manifest turns on the points of
# the log store where a test makes a write fail or kills the process (feature
# `log-write-points` of mqttiumd-store-volatile). Run from the mqttiumd
# directory:
#
#   tools/check_kill_points.sh
#
# The feature is only ever turned on on the command line of a test or of the
# bench's child build, never by a dependency declaration: a declaration would
# carry it into every build of the package that holds it, the product's
# included. The check reads the feature graph of the normal dependencies of
# every package of the workspace, without any feature asked on the command
# line, and fails if the feature is in it.
#
# Exit 0 when no manifest turns the feature on, 1 otherwise.
set -euo pipefail

tree=$(cargo tree --workspace --locked -e normal,features --prefix none)
if grep -F 'mqttiumd-store-volatile feature "log-write-points"' <<<"$tree" >/dev/null; then
    echo "kill points: a manifest turns on the points of the log store"
    exit 1
fi
echo "kill points: no manifest of the workspace turns them on"
