#!/bin/bash
# Copyright 2026 Couchbase, Inc.
# SPDX-License-Identifier: Apache-2.0
# journal_sweep.sh <journal_bench> <data-dir> [size...]: runs the bench at
# 1..128 threads, durable and async, for each record size (default 1024),
# and prints one summary line per run.
set -u
bench=$1; data=$2; shift 2
sizes=${*:-1024}
for mode in sync async; do
    flag=""
    [ "$mode" = async ] && flag="--no-sync-on-commit"
    for size in $sizes; do
        for threads in 1 2 4 8 16 32 64 128; do
            out=$("$bench" --path "$data" --threads "$threads" --streams 32 \
                    --size "$size" --seconds 20 --trim-lag-mb 256 $flag 2>&1)
            rm -rf "$data"
            echo "$out" | awk -v m=$mode -v s=$size -v t=$threads '
                /appends\/s/ {aps=$2}
                /payload MB\/s/ {mbs=$3}
                /latency us/ {lat=$0; sub(/.*mean=[0-9]+ /, "", lat)}
                /^  cpu / {cpu=$2}
                END {printf "%s size=%s threads=%s appends/s=%s MB/s=%s %s cpu_us=%s\n", m, s, t, aps, mbs, lat, cpu}'
        done
    done
done
