#!/usr/bin/env bash
# Runs the CPU and memory matrix of the crossbeam-vs-hydrant bench (`run --resources`) in interleaved rounds and appends one JSON line per run to $OUT.
# Usage: benches/xbeam/run-res.sh <bench binary> <out file> [rounds]
# Pin the script itself to the CPUs the runs use, e.g. taskset -c 8-15,24-31: 8 for the producer, 24 (its core's other thread) for the sampler, 9-15,25-31 for readers.
set -u
BIN=$1
OUT=$2
ROUNDS=${3:-3}
SIZES="${SIZES:-1100 131072}"
RATES="${RATES:-8300 0}"
SPIN="cb-channel cb-arrayqueue hydrant-port hydrant-follower tokio-broadcast disruptor bus iceoryx2 iceoryx2-overflow uds shaq-thread shaq-process"
BLOCK="cb-channel hydrant-port hydrant-follower tokio-broadcast disruptor bus iceoryx2 iceoryx2-overflow uds shaq-thread shaq-process"

capacity() { [ "$1" -ge 131072 ] && echo 1024 || echo 4096; }
secs() { [ "$1" = 0 ] && echo 1 || echo 1.5; }

one() {
  timeout 300 "$BIN" run --resources "$@" >>"$OUT" 2>>"$OUT.err" || echo "failed: $*" >>"$OUT.err"
}

for round in $(seq 1 "$ROUNDS"); do
  for size in $SIZES; do
    for rate in $RATES; do
      common="--size $size --rate $rate --capacity $(capacity "$size") --secs $(secs "$rate") --warm 0.3 --round $round"
      for readers in 1 8; do
        for contender in $SPIN; do
          one --contender $contender --mode spin --readers $readers $common
        done
      done
      for readers in 1 8 32; do
        for contender in $BLOCK; do
          # shaq runs at 1 and 8 readers only, as in run.sh
          case "$contender:$readers" in shaq-*:32) continue ;; esac
          one --contender $contender --mode block --readers $readers $common
        done
      done
    done
  done
  # a lagging reader: reader 1 of 2 stops for 2 s, 0.5 s into a 3 s window, so its queue fills
  for size in $SIZES; do
    for contender in $SPIN; do
      mode=block
      [ "$contender" = cb-arrayqueue ] && mode=spin
      one --contender $contender --mode $mode --readers 2 --size $size --rate 8300 --capacity $(capacity "$size") --warm 0.3 --secs 3 --stall-reader 1 --stall-at-ms 500 --stall-ms 2000 --round $round
    done
  done
  echo "round $round done $(date +%T)" >>"$OUT.err"
done
