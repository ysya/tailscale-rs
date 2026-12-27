# Lab

A tailnet in Docker to run this fork against. Nothing in it needs a Tailscale account.

| Service | What it is |
|---|---|
| `headscale` | the control server, also at `http://127.0.0.1:18080` |
| `web-1` | a Tailscale client with sshd on 22, 100 MB to read on 9001 and a byte counter on 9002; routes `10.77.0.0/24` |
| `lan-1` | sshd at `10.77.0.10`, without Tailscale, reached only through `web-1` |
| `lab-node` | [`examples/lab_node.rs`](../examples/lab_node.rs), built from this checkout |

## Start and sign in

```sh
cd lab
hs() { docker compose exec -T headscale headscale "$@"; }
node() { docker compose exec -T lab-node lab_node do "$@"; }

docker compose up -d --build --wait     # builds lab_node: about two minutes the first time
hs users create lab
docker compose exec -T web-1 tailscale up --login-server http://headscale:8080 \
  --advertise-routes 10.77.0.0/24 --auth-key "$(hs preauthkeys create --tags tag:server | tail -1)"

link=$(node status)                     # sign-in http://127.0.0.1:18080/register/<id>
hs auth register --auth-id "${link##*/}" --user lab
node status                             # authorized lab-node 100.64.0.2 expires=never
node dial web-1 22                      # ok 8 SSH-2.0-OpenSSH_10.3
node dial 10.77.0.10 22
node pull web-1 9001
node push web-1 9002 100
```

`lab_node.rs` starts with a list of all commands. After a change to the code,
`docker compose up -d --force-recreate --wait lab-node` builds it again; that device is a new one and has to sign in.

## Cut the network

`./cuts.sh 40` moves the signed-in node between two networks 40 times, each time after a few seconds without any, and
prints how long new connections and control took to come back, and when a connection worked with both back. Headscale
does not notice such a cut: it lists the node as online all through it. So the script gives the node a new name while it
is away, and control counts as back when the node knows that name, which only a new control connection can tell it. It
stops when a cut did not happen. `docker compose logs lab-node` has the node's log.

Last run, December 2026, on Docker for macOS (ARM64): 40 cuts, all recovered. New connections after 0 to 9 s (median 3),
control after 1 to 3 s (median 2), both after 1 to 9 s (median 3), no panics.

## A device that waits for approval

Headscale 0.30 can hold a device back, but `auth register` counts as an approval there, so that has to be undone first:

```sh
docker compose --profile approval up -d --wait
ha() { docker compose exec -T headscale-approval headscale "$@"; }
held() { docker compose exec -T -e LAB_DIR=/run/held lab-node lab_node do "$@"; }

ha users create lab
docker compose exec -d -e LAB_DIR=/run/held -e LAB_CONTROL=http://headscale-approval:8080 lab-node lab_node serve
sleep 5
link=$(held status)
ha auth register "${link##*/}" lab
ha nodes unapprove --force lab-node
held rebind && sleep 5                  # until it has asked again
held status                             # error auth key rejected
ha nodes approve lab-node
held rebind && sleep 5
held status                             # authorized lab-node 100.64.0.1 expires=never
```

## Clean up

```sh
docker compose --profile approval down -v --remove-orphans --rmi local
```
