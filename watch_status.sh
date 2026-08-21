#!/bin/bash
# Prints a status line a minute, alongside the monitor, so progress is visible
# without waiting on the monitor's event filter.
cd /home/aditya/charm-aws
for i in $(seq 1 60); do
  ts=$(date +%H:%M:%S)
  alive=$(pgrep -cf "[r]un_breakdown" 2>/dev/null || echo 0)
  n=$(grep -c "Rescale timing" breakdown_final_n4.out 2>/dev/null || echo 0)
  step=$(grep -oE "^\[n=4\] (trial [0-9]+: (shrink|expand)|application running)|rebuilt [a-zA-Z_.]+" final.log 2>/dev/null | tail -1)
  iter=$(grep -oE "\] Iteration [0-9]+" breakdown_final_n4.out 2>/dev/null | tail -1)
  crash=$(grep -c "Final exit signal" breakdown_final_n4.out 2>/dev/null || echo 0)
  echo "$ts harness=$alive timings=$n exits=$crash | ${step:-setup} | ${iter:-no iterations yet}"
  [ "$n" -ge 6 ] && { echo "$ts SWEEP COMPLETE"; break; }
  [ "$alive" -eq 0 ] && { echo "$ts harness gone"; break; }
  sleep 60
done
