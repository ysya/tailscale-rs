#!/usr/bin/env bash
# cuts.sh <rounds>: at random moments, takes the network from the signed-in lab node and gives it
# the other one, then times how long new connections and control take to come back. Exits 1 if a
# round is not back after 45 s or if anything panicked, and 2 if it could not cut or not measure.
set -u
stop() { echo "$*" >&2; exit 2; }
cd "$(dirname "$0")" || exit 2
rounds=${1-}
[[ $rounds =~ ^[1-9][0-9]*$ ]] || stop "usage: cuts.sh <rounds>"

networks() { docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{println $name}}{{end}}' "$container"; }
node() { docker exec "$container" timeout "$1" lab_node do "${@:2}"; }
hs() { docker compose exec -T headscale headscale "$@"; }

container=$(docker compose ps -q lab-node)
wan=$(networks)
[[ $wan =~ ^[^[:space:]]+_wan$ ]] || stop "the lab node has to be on the network wan alone, but is on:" $wan
wan2=${wan}2
read -r state original ip _ <<<"$(node 10 status)"
[[ $state == authorized ]] || stop "sign the lab node in first, see README.md"
nodes=$(hs nodes list -o json-line)
id=$(grep -oE "\"id\":[0-9]+,\"machine_key\"[^{]*\"$ip\"" <<<"$nodes" | grep -oE '[0-9]+' | head -1)

restore() {
  {
    docker network disconnect "$wan2" "$container"
    docker network connect "$wan" "$container"
    hs nodes rename -i "$id" "$original"
    node 5 rebind
  } >/dev/null 2>&1
  [[ $(networks) == "$wan" ]] || echo "the lab node is not back on $wan alone" >&2
}
trap restore EXIT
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

failed='' connections='' controls='' boths=''
from=$wan to=$wan2
for ((round = 1; round <= rounds; round++)); do
  name=cut-$$-$round
  sleep $((RANDOM % 5)).$((RANDOM % 10))
  docker network disconnect "$from" "$container" || stop "round $round: the node still has $from"
  hs nodes rename -i "$id" "$name" >/dev/null &
  sleep $((RANDOM % 4 + 1))
  wait
  docker network connect "$to" "$container" || stop "round $round: the node did not get $to"
  begun=$SECONDS
  rebind=$(node 5 rebind 2>&1)

  exec 3< <(seconds_until connects)
  control=$(seconds_until in_control)
  read -r connection <&3
  # What control delivers must not break the connections that came back before it.
  both=$(seconds_until connects)
  echo "round $round, now on ${to##*_}: ${rebind:-no answer to rebind}, new connection after $connection s," \
    "control after $control s, both after $both s"
  connections="$connections $connection" controls="$controls $control" boths="$boths $both"
  [[ $rebind == rebound && "$connection $control $both" =~ ^[0-9]+\ [0-9]+\ [0-9]+$ ]] || failed="$failed $round"
  read -r from to <<<"$to $from"
done

echo "failed rounds:${failed:- none}"
echo "new connection after (s):$connections"
echo "control after (s):$controls"
echo "both after (s):$boths"
log=$(docker logs "$container" 2>&1) || stop "the node's log cannot be read"
# An actor that ends with an error logs `reason=Panicked`: only a real panic says `panicked`.
panicked=$(grep -c panicked <<<"$log")
echo "panicked: $panicked"
[[ -z $failed && $panicked == 0 ]] || exit 1
