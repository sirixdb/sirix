# shellcheck shell=bash
# One loopback port that nobody listens on, for a server a release script starts. Sourced by
# smoke.sh and by train-profile.sh; both need the same guarantee, so both use this one.
#
# Prints the port. Returns 1 when 50 candidates were all taken; the caller reports that.

free_port() {
  local port
  for _ in $(seq 50); do
    port=$((20000 + RANDOM % 12000))
    # A refused connection means that nobody listens there.
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null || { echo "$port"; return 0; }
  done
  return 1
}
