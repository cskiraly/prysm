# Prysm with SEACAST over gossipsub or Waggle

This branch sends the execution payload, and optionally the post-quantum (PQ) signature aggregates, as SEACAST
chunks. A flag chooses whether SEACAST runs over gossipsub or over Waggle. The branch is on Prysm's pq-devnet-1 line,
and it requires the released seacast-go v0.5.0 and its gossipsub binding v0.1.0.

## The code

- **Prysm:** this branch, `gossipsub-driver` of https://github.com/cskiraly/prysm.
- **SEACAST in Go:** https://github.com/cskiraly/seacast-go, release `v0.5.0`. The gossipsub binding is the module
  `bindings/gossipsub` at `bindings/gossipsub/v0.1.0`, and the Waggle binding is `bindings/waggle` at
  `bindings/waggle/v0.2.0`. go.mod requires these three versions.
- **go-libp2p-pubsub with router hooks**, which the gossipsub binding runs on:
  https://github.com/cskiraly/go-libp2p-pubsub, branch `gossipsub-driver`, commit `de8231c` (upstream v0.19.0 and 13
  commits). This branch carries the same tree in `third_party/go-libp2p-pubsub`, and go.mod replaces upstream
  go-libp2p-pubsub with it, so a build fetches nothing from that repository. Another program that imports the gossipsub
  binding adds the line from the binding's README to its own go.mod.
- **Waggle:** go.mod replaces `sukunrt/go-waggle` with `cskiraly/go-waggle` at `ae42343e1c53`, which adds the
  option to send a topic on the streams a node opens (sukunrt/go-waggle#1), as pq-silver does.

## Building

```
git clone -b gossipsub-driver https://github.com/cskiraly/prysm.git
cd prysm
export CGO_ENABLED=1 CGO_CFLAGS="-O2 -D__BLST_PORTABLE__"
go build -tags minimal -o bin/beacon-chain ./cmd/beacon-chain
go build -tags minimal -o bin/validator ./cmd/validator
```

The binaries go to `bin/`, which git ignores. `-tags minimal` builds for pq-devnet-1's minimal preset. go.mod asks
for Go 1.26.10 or later; the tested binaries were built with Go 1.27.3. For Docker images, the tested ones put the two
binaries into ethpandaops' pq-devnet-1 minimal Prysm images, at `/app/cmd/beacon-chain/beacon-chain` and
`/app/cmd/validator/validator`.

Bazel does not build this branch. `deps.bzl` doesn't list seacast-go, and it would build upstream go-libp2p-pubsub
rather than the fork, so a patch it applies makes such a build fail.

## Flags of the beacon node

| What runs as SEACAST chunks | Flags |
|---|---|
| The payload, over gossipsub | `--enable-segmented-payload-gossip --seacast-uplink-mbps=N` |
| The payload and the PQ aggregates, over gossipsub | the same and `--enable-segmented-aggregate-gossip` |
| The payload, over Waggle | `--enable-segmented-payload-gossip --seacast-uplink-mbps=N --seacast-waggle` |
| The payload and the PQ aggregates, over Waggle | the same and `--enable-segmented-aggregate-gossip` |

- `--seacast-uplink-mbps` gives the node's uplink in Mbps, which sizes its send window, ask window and push budget.
  The payload flag requires it. The tests used 50.
- `--seacast-waggle` moves every enabled type to Waggle. `--enable-segmented-aggregate-gossip`, `--seacast-waggle`
  and `--seacast-whole-copies` each need the payload flag; without it the node doesn't start. The aggregates go as
  chunks from the PQ fork on.
- `--seacast-whole-copies` also sends each payload whole beside its chunks, and relays one rebuilt from chunks whole
  once. With the aggregate flag, it does the same for the aggregates. It is for networks where some nodes don't
  rebuild from chunks. Without it, a node sends chunks only, and falls back to the whole message when the chunks
  can't go out.

In Kurtosis' ethereum-package, a Prysm participant over Waggle with both types looks like this:

```yaml
  - el_type: geth
    cl_type: prysm
    cl_image: <your beacon-chain image>
    cl_extra_params:
      - --enable-segmented-payload-gossip
      - --enable-segmented-aggregate-gossip
      - --seacast-waggle
      - --seacast-uplink-mbps=50
    vc_image: <your validator image>
```

## Other clients

Two nodes exchange chunks only if both run the same transport.
[pq-silver](https://github.com/gattaca-com/pq-silver) runs SEACAST on both:
- over gossipsub on its branch `seacast-gossip` (tested at `f06eaec`; the branch has moved on since);
- over Waggle on its branch `seacast-waggle` (tested at `dedbaaa`). By default this branch sends the aggregates only
  as chunks over Waggle and doesn't subscribe to the whole payload and aggregate topics. So run Prysm over Waggle with
  the aggregate flag when it peers with this branch.

## What was tested

Two devnets on 2026-12-01, on Prysm `0be74ed084` with seacast-go `cca8f88`. The release commits after them change only
go.mod, go.sum, the README, CITATION.cff and comments. Each devnet had one Prysm node and one pq-silver node, each with
geth, on Kurtosis' ethereum-package with the minimal preset and Gloas and the PQ fork at genesis. Each ran 100 slots.
- **Over gossipsub, payload and aggregates:** every payload, and every aggregate from slot 11 to slot 98, reached
  the other client, in both directions. Neither client saw an invalid chunk or gave a penalty. Both finalized epoch 10.
- **Over Waggle, payload and aggregates:** every payload, and every aggregate from slot 16 to slot 98, reached the
  other client, in both directions. Neither client saw an invalid chunk or gave a penalty. Both finalized epoch 10.

Not tested on this build: the payload alone, more than one Prysm node, larger networks, and a mix of transports.

## Limits

- One switch moves both types: the payload over Waggle with the aggregates over gossipsub is not possible.
- Prysm forwards every aggregate's chunks as it does the payload's, on both transports. pq-silver holds back an
  aggregate whose votes another one already covers; Prysm doesn't, because it doesn't decode the aggregates' claims
  yet.
- It is experimental: the segment commitment is not yet carried in the execution payload bid.
- It builds with `go` only, not Bazel.
- Prysm itself is a branch, pinned to the released seacast-go versions; it has no release tag of its own.
