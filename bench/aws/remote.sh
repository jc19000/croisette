#!/usr/bin/env bash
# Runs on the client instance (bench/aws/aws.sh run). Starts each broker on $BROKER over SSH,
# drives it with croisette-bench over the network, and reads the broker's CPU, memory and ENA
# allowance counters on the broker host itself (croisette-bench's own /proc figures are local
# only, so its CPU column reads 0 here and is ignored).
set -uo pipefail
: "${BROKER:?private IP of the broker}" "${ARCH:?x86 or arm}"
ONLY=${ONLY:-fanin,fanout,qos1,tls,scale,idle}
BENCH=~/croisette/target/release/croisette-bench
B=(ssh -o StrictHostKeyChecking=accept-new -i ~/key.pem "ubuntu@$BROKER")
ulimit -n 1000000

# x86 (c7i): vCPU n and n+4 share a physical core; use one vCPU per core, skip core 0 (IRQs).
# arm (c7g): one vCPU is one core.
if [[ $ARCH == x86 ]]; then SCALE="1 1,2 1,2,3"; else SCALE="1 1,2 1,2,3,4"; fi

"${B[@]}" "cat >/tmp/mq.conf" <<EOF
listener 18832 0.0.0.0
allow_anonymous true
set_tcp_nodelay true
max_queued_messages 1000000
max_inflight_messages 0
max_connections -1
log_dest none
EOF
"${B[@]}" "cat >/tmp/mq-tls.conf" <<EOF
listener 18833 0.0.0.0
allow_anonymous true
set_tcp_nodelay true
max_queued_messages 1000000
max_inflight_messages 0
max_connections -1
log_dest none
certfile /home/ubuntu/croisette/tests/data/cert.pem
keyfile /home/ubuntu/croisette/tests/data/key.pem
EOF

broker_cmd() { # name -> command line on the broker host
  local c=/home/ubuntu/croisette/target/release/croisette tls="--tls-cert /home/ubuntu/croisette/tests/data/cert.pem --tls-key /home/ubuntu/croisette/tests/data/key.pem --tls-port 18833"
  case $1 in
    mosquitto) echo "taskset -c 1 mosquitto -c /tmp/mq.conf" ;;
    mosquitto-tls) echo "taskset -c 1 mosquitto -c /tmp/mq-tls.conf" ;;
    croisette) echo "$c --port 18832 --cores 1" ;;
    croisette-tls) echo "$c --port 18832 --cores 1 $tls" ;;
    croisette-cores-*) echo "$c --port 18832 --cores ${1#croisette-cores-} --mode adaptive" ;;
  esac
}

# Helpers on the broker host.
# probe.sh PID: summed schedstat CPU ns of the pid's threads, VmRSS KB, ENA allowance drops.
"${B[@]}" "cat >/tmp/probe.sh" <<'EOF'
p=$1; c=0
for f in /proc/$p/task/*/schedstat; do read -r a _ <"$f"; c=$((c + a)); done
r=$(awk '/VmRSS/{print $2}' /proc/$p/status)
dev=$(ip -o route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "dev") print $(i + 1)}')
e=$(ethtool -S "$dev" 2>/dev/null | awk '/allowance_exceeded/{s += $2} END{print s + 0}')
echo "$c $r $e"
EOF
# maxrss.sh PID: peak VmRSS KB while the pid lives, into /tmp/maxrss (idle runs close their
# connections before the end probe, so the peak is what counts).
"${B[@]}" "cat >/tmp/maxrss.sh" <<'EOF'
p=$1; m=0; echo 0 >/tmp/maxrss
while r=$(awk '/VmRSS/{print $2}' /proc/$p/status 2>/dev/null) && [ -n "$r" ]; do
  [ "$r" -gt "$m" ] && m=$r && echo "$m" >/tmp/maxrss
  sleep 0.2
done
EOF

run() { # broker-name, bench args...
  local name=$1; shift
  local port=18832 tls=() pid t0 t1 a peak
  [[ $name == *-tls ]] && port=18833 && tls=(--tls ~/croisette/tests/data/ca.pem)
  pid=$("${B[@]}" "ulimit -n 1000000; nohup $(broker_cmd "$name") </dev/null >/tmp/broker.log 2>&1 & echo \$!")
  sleep 1
  "${B[@]}" "nohup bash /tmp/maxrss.sh $pid </dev/null >/dev/null 2>&1 &"
  read -r c0 r0 e0 < <("${B[@]}" "bash /tmp/probe.sh $pid")
  t0=$(date +%s%N)
  line=$(timeout 300 "$BENCH" "$@" "${tls[@]}" --host "$BROKER" --port "$port" --broker-pid 0 2>&1 | tail -1)
  t1=$(date +%s%N)
  read -r c1 _ e1 < <("${B[@]}" "bash /tmp/probe.sh $pid")
  peak=$("${B[@]}" "cat /tmp/maxrss")
  "${B[@]}" "kill $pid; sleep 0.5; kill -9 $pid 2>/dev/null" || true
  a=$(awk -v c="$((c1 - c0))" -v t="$((t1 - t0))" 'BEGIN{printf "%.2f", c/t}')
  echo "$ARCH | $name | $* | $line | broker_cpu_cores_avg=$a rss_start_kb=$r0 rss_peak_kb=$peak ena_allowance_drops=$((e1 - e0))"
  sleep 1
}

echo "# $(date -u +%FT%TZ) broker=$BROKER arch=$ARCH $(uname -r)"
for b in mosquitto croisette; do
  [[ $ONLY == *fanin* ]] && for r in 20000 100000 200000 500000 1000000 2000000; do
    run $b flow --pubs 10 --subs 1 --rate $r --secs 4 --warmup 1 --threads 4
  done
  [[ $ONLY == *fanout* ]] && for r in 1000 4000 10000 20000 40000; do
    run $b flow --pubs 1 --subs 50 --filter bench/0 --rate $r --secs 4 --warmup 1 --threads 4
  done
  [[ $ONLY == *qos1* ]] && for r in 10000 20000 50000 100000 200000; do
    run $b flow --pubs 10 --subs 1 --rate $r --secs 4 --warmup 1 --threads 4 --qos 1
  done
  [[ $ONLY == *idle* ]] && run $b idle --conns 50000 --secs 5
done
[[ $ONLY == *tls* ]] && for b in mosquitto-tls croisette-tls; do
  for r in 20000 100000 500000; do run $b flow --pubs 10 --subs 1 --rate $r --secs 4 --warmup 1 --threads 4; done
  run $b idle --conns 50000 --secs 5
done
# Scaling: fan-out to 200 subscribers spread over the broker cores (no Mosquitto: one thread).
[[ $ONLY == *scale* ]] && for cores in $SCALE; do
  for r in 10000 20000 40000 80000; do
    run croisette-cores-$cores flow --pubs 1 --subs 200 --filter bench/0 --rate $r --secs 4 --warmup 1 --threads 12
  done
done
