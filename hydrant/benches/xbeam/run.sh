#!/usr/bin/env bash
# Runs the whole matrix of the crossbeam-vs-hydrant bench in interleaved rounds and appends one JSON line per run to $OUT.
# Usage: benches/xbeam/run.sh <bench binary> <out file> [rounds]
# Pin the script itself to the CPUs the runs use (the defaults are 8 for the producer and 9-15,25-31 for readers), e.g. taskset -c 8-15,24-31.
set -u
BIN=$1
OUT=$2
ROUNDS=${3:-5}
SIZES="300 1100 4096 131072"
RATES="8300 100000 0"

capacity() { [ "$1" -ge 131072 ] && echo 1024 || echo 4096; }
secs() { [ "$1" = 0 ] && echo 1 || echo 1.5; }

one() {
  timeout 300 "$BIN" run "$@" >>"$OUT" 2>>"$OUT.err" || echo "failed: $*" >>"$OUT.err"
}

for round in $(seq 1 "$ROUNDS"); do
  for size in $SIZES; do
    for rate in $RATES; do
      common="--size $size --rate $rate --capacity $(capacity "$size") --secs $(secs "$rate") --warm 0.3 --round $round"
      for readers in 1 2 8; do
        for contender in cb-channel cb-arrayqueue hydrant-port hydrant-follower; do
          one --contender $contender --mode spin --readers $readers $common
        done
      done
      for readers in 1 2 8 32; do
        for contender in cb-channel hydrant-port hydrant-follower; do
          one --contender $contender --mode block --readers $readers $common
        done
      done
      # the other in-process broadcasts (INPROC=0 leaves them out); disruptor's block is a 50 µs sleep between polls
      if [ "${INPROC:-1}" = 1 ]; then
        for readers in 1 2 8; do
          for contender in tokio-broadcast disruptor bus; do
            one --contender $contender --mode spin --readers $readers $common
          done
        done
        for readers in 1 2 8 32; do
          for contender in tokio-broadcast disruptor bus; do
            one --contender $contender --mode block --readers $readers $common
          done
        done
      fi
      if [ "$rate" != 100000 ]; then
        for readers in 1 8; do
          for contender in shaq-thread shaq-process; do
            one --contender $contender --mode spin --readers $readers $common
            one --contender $contender --mode block --readers $readers $common
          done
        done
      fi
      # the other cross-process fan-outs (IPC=0 leaves them out): iceoryx2, and one Unix socket per reader
      if [ "${IPC:-1}" = 1 ]; then
        for readers in 1 2 8; do
          for contender in iceoryx2 iceoryx2-overflow uds; do
            one --contender $contender --mode spin --readers $readers $common
          done
        done
        for readers in 1 2 8 32; do
          for contender in iceoryx2 iceoryx2-overflow uds; do
            one --contender $contender --mode block --readers $readers $common
          done
        done
      fi
    done
  done
  # one stalled reader: reader 1 of 2 stops for 2 s, 1 s into the measured window
  for contender in cb-channel cb-arrayqueue hydrant-port hydrant-follower shaq-thread shaq-process; do
    one --contender $contender --mode spin --readers 2 --size 1100 --rate 8300 --warm 0.3 --secs 5 --stall-reader 1 --round $round
  done
  one --contender cb-channel --mode spin --readers 2 --size 1100 --rate 8300 --warm 0.3 --secs 5 --stall-reader 1 --lossless --round $round
  if [ "${INPROC:-1}" = 1 ]; then
    for contender in tokio-broadcast disruptor bus; do
      one --contender $contender --mode spin --readers 2 --size 1100 --rate 8300 --warm 0.3 --secs 5 --stall-reader 1 --round $round
    done
    for contender in disruptor bus; do
      one --contender $contender --mode spin --readers 2 --size 1100 --rate 8300 --warm 0.3 --secs 5 --stall-reader 1 --lossless --round $round
    done
  fi
  if [ "${IPC:-1}" = 1 ]; then
    for contender in iceoryx2 iceoryx2-overflow uds; do
      one --contender $contender --mode spin --readers 2 --size 1100 --rate 8300 --warm 0.3 --secs 5 --stall-reader 1 --round $round
    done
    for contender in iceoryx2 uds; do
      one --contender $contender --mode spin --readers 2 --size 1100 --rate 8300 --warm 0.3 --secs 5 --stall-reader 1 --lossless --round $round
    done
  fi
  # where a reader process stops keeping up with 128 KiB messages: 2 spinning readers, rates between 8,300 and 100,000 msg/s
  for rate in 60000 80000 90000; do
    for contender in hydrant-follower hydrant-port cb-channel iceoryx2; do
      one --contender $contender --mode spin --readers 2 --size 131072 --rate $rate --capacity 1024 --secs 1.5 --warm 0.3 --round $round
    done
  done
  echo "round $round done $(date +%T)" >>"$OUT.err"
done
