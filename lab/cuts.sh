#!/usr/bin/env bash
# cuts.sh <rounds>: at random moments, takes the network from the signed-in lab node and gives it
# the other one, then times how long new connections and control take to come back. Exits 1 if a
# round is not back after 45 s or if anything panicked.
set -u
cd "$(dirname "$0")" || exit
rounds=${1:?usage: cuts.sh <rounds>}
container=$(docker compose ps -q lab-node)
from=tailscale-rs-lab_wan to=tailscale-rs-lab_wan2

node() { docker exec "$container" timeout "$1" lab_node do "${@:2}"; }
hs() { docker compose exec -T headscale headscale "$@"; }

read -r state original ip _ <<<"$(node 10 status)"
[[ $state == authorized ]] || { echo "sign the lab node in first, see README.md" >&2; exit 2; }
nodes=$(hs nodes list -o json-line)
id=$(grep -oE "\"id\":[0-9]+,\"machine_key\"[^{]*\"$ip\"" <<<"$nodes" | grep -oE '[0-9]+' | head -1)

restore() {
  docker network disconnect tailscale-rs-lab_wan2 "$container"
  docker network connect tailscale-rs-lab_wan "$container"
  hs nodes rename -i "$id" "$original"
  node 5 rebind
}
trap 'restore >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM

connects() { [[ $(node 4 dial web-1 22) == ok*SSH-2.0-* ]]; }

# Headscale lists the node as online all through a cut, so that alone says nothing. The name it was
# given during the cut does: only a new control connection can bring it to the node.
in_control() {
  [[ $(node 6 status) == "authorized $name "* ]] &&
    hs nodes list -o json-line | grep -q "\"given_name\":\"$name\",\"online\":true"
}

seconds_until() {
  while ((SECONDS - begun <= 45)); do
    if "$@" && ((SECONDS - begun <= 45)); then echo $((SECONDS - begun)) && return; fi
    sleep 0.5
  done
  echo -
}

failed='' connections='' controls=''
for ((round = 1; round <= rounds; round++)); do
  name=cut-$$-$round
  sleep $((RANDOM % 5)).$((RANDOM % 10))
  docker network disconnect "$from" "$container"
  hs nodes rename -i "$id" "$name" >/dev/null &
  sleep $((RANDOM % 4 + 1))
  wait
  docker network connect "$to" "$container"
  begun=$SECONDS
  node 5 rebind >/dev/null

  exec 3< <(seconds_until connects)
  control=$(seconds_until in_control)
  read -r connection <&3
  echo "round $round, now on ${to#*_}: new connection after $connection s, control after $control s"
  connections="$connections $connection" controls="$controls $control"
  [[ $connection$control == *-* ]] && failed="$failed $round"
  read -r from to <<<"$to $from"
done

# An actor that ends with an error logs `reason=Panicked`: only a real panic says `panicked`.
panicked=$(docker logs "$container" 2>&1 | grep -c panicked)
echo "failed rounds:${failed:- none}"
echo "new connection after (s):$connections"
echo "control after (s):$controls"
echo "panicked: $panicked"
[[ -z $failed && $panicked == 0 ]] || exit 1
