#!/usr/bin/env bash
# croisette vs Mosquitto on EC2, over a real network: one broker instance, one client instance,
# same placement group. Everything is tagged and torn down by `down`.
#
#   bench/aws/aws.sh plan            print what `up` would create and its cost; creates nothing
#   bench/aws/aws.sh up              create key pair, security group, placement group, 2 instances
#   bench/aws/aws.sh run             run bench/aws/remote.sh on the client, fetch the results
#   bench/aws/aws.sh down            terminate the instances, delete everything `up` created
#   bench/aws/aws.sh status          list the tagged resources
#
# ARCH=x86 (c7i) or arm (c7g, Graviton). REGION defaults to us-east-2, among the cheapest.
# SPOT=1 (default) asks for one-time spot instances, capped at the on-demand price, in the
# availability zone where the broker + client pair is cheapest right now; SPOT=0 for on demand.
# The instances shut themselves down (terminate) after MAX_HOURS, whatever happens to this script.
set -euo pipefail
cd "$(dirname "$0")"

ARCH=${ARCH:-x86}
SPOT=${SPOT:-1}
MAX_HOURS=${MAX_HOURS:-3}
REF=${REF:-main}
REPO=${REPO:-https://github.com/jc19000/croisette.git}
case $ARCH in
  x86) BROKER_TYPE=${BROKER_TYPE:-c7i.2xlarge}; CLIENT_TYPE=${CLIENT_TYPE:-c7i.4xlarge}; AMI_ARCH=amd64 ;;
  arm) BROKER_TYPE=${BROKER_TYPE:-c7g.2xlarge}; CLIENT_TYPE=${CLIENT_TYPE:-c7g.4xlarge}; AMI_ARCH=arm64 ;;
  *) echo "ARCH must be x86 or arm" >&2; exit 2 ;;
esac
NAME=croisette-bench-$ARCH
STATE=.state/$ARCH
# The region `up` used, so that `run`, `down` and `status` find the resources again.
REGION=${REGION:-$(cat "$STATE/region" 2>/dev/null || echo us-east-2)}
# On-demand Linux $/h (2026-11, third-party listings): us-east-1, us-east-2 and us-west-2 share
# one price list; eu-west-1 is about 7 % dearer.
od_price() {
  local p
  case $1 in c7i.2xlarge) p=0.357 ;; c7i.4xlarge) p=0.714 ;; c7g.2xlarge) p=0.290 ;; c7g.4xlarge) p=0.580 ;; *) p=0 ;; esac
  [[ $REGION == eu-west-1 ]] && p=$(echo "$p * 1.07" | bc -l)
  printf %.3f "$p"
}
BROKER_PRICE=$(od_price "$BROKER_TYPE"); CLIENT_PRICE=$(od_price "$CLIENT_TYPE")
KEY=$STATE/key.pem
TAG="ResourceType=%s,Tags=[{Key=Project,Value=croisette-bench},{Key=Name,Value=$NAME}]"
AWS=(aws --region "$REGION")
SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$STATE/known_hosts" -o ConnectTimeout=10)

spot_now() { # type az -> latest spot price there
  "${AWS[@]}" ec2 describe-spot-price-history --instance-types "$1" --availability-zone "$2" \
    --product-descriptions Linux/UNIX --start-time "$(date -u +%Y-%m-%dT%H:%M:%S)" \
    --query 'SpotPriceHistory[0].SpotPrice' --output text
}

# AZs with a default subnet, cheapest broker + client pair first: "az broker_price client_price".
azs_by_price() {
  local az b c
  for az in $("${AWS[@]}" ec2 describe-subnets --filters Name=default-for-az,Values=true \
      --query 'Subnets[].AvailabilityZone' --output text); do
    if [[ $SPOT == 1 ]]; then
      b=$(spot_now "$BROKER_TYPE" "$az"); c=$(spot_now "$CLIENT_TYPE" "$az")
      [[ $b == None || $c == None ]] && continue
    else
      b=$BROKER_PRICE; c=$CLIENT_PRICE
    fi
    echo "$(echo "$b + $c" | bc -l) $az $b $c"
  done | sort -n | cut -d' ' -f2-
}

plan() {
  local az b c
  read -r az b c <<<"$(azs_by_price | head -1)"
  cat <<EOF
Region $REGION ($az), ARCH=$ARCH, croisette $REF, $([[ $SPOT == 1 ]] && echo "spot (one-time, capped at on-demand)" || echo "on demand")
  broker  $BROKER_TYPE  ~\$$(printf %.3f "$b")/h   (on demand \$$BROKER_PRICE)
  client  $CLIENT_TYPE  ~\$$(printf %.3f "$c")/h   (on demand \$$CLIENT_PRICE)
  2 x 30 GB gp3, 2 public IPv4, 1 key pair, 1 security group (SSH from this machine only),
  1 cluster placement group. Traffic stays on private IPs in one AZ (no transfer charge).
  ~\$$(printf %.2f "$(echo "$b + $c" | bc -l)")/h now; hard stop after $MAX_HOURS h: at most ~\$$(printf %.2f "$(echo "($BROKER_PRICE + $CLIENT_PRICE) * $MAX_HOURS + 0.2" | bc -l)") (spot can rise up to on demand).
EOF
}

ids() { # instance ids of this run, not terminated
  "${AWS[@]}" ec2 describe-instances --filters "Name=tag:Name,Values=$NAME" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text
}

host_ip() { # role public|private
  "${AWS[@]}" ec2 describe-instances --filters "Name=tag:Name,Values=$NAME" "Name=tag:Role,Values=$1" \
    "Name=instance-state-name,Values=running" \
    --query "Reservations[0].Instances[0].$([[ $2 == public ]] && echo PublicIpAddress || echo PrivateIpAddress)" --output text
}

user_data() {
  cat <<EOF
#!/bin/bash
set -eux
shutdown -h +$((MAX_HOURS * 60))
apt-get update -q
DEBIAN_FRONTEND=noninteractive apt-get install -y -q build-essential git mosquitto ethtool
systemctl disable --now mosquitto
sysctl -w net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535 net.ipv4.ip_local_port_range="1024 65535" fs.nr_open=1100000
cat >/etc/security/limits.d/bench.conf <<L
* soft nofile 1000000
* hard nofile 1000000
L
sudo -u ubuntu bash -lc 'cd ~ && curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal \
  && git clone $REPO croisette && cd croisette && git checkout $REF \
  && ~/.cargo/bin/cargo build --release --bin croisette --bin croisette-bench'
touch /home/ubuntu/ready
EOF
}

launch() { # role type (uses ami, subnet, sg, market from up)
  "${AWS[@]}" ec2 run-instances --image-id "$ami" --instance-type "$2" --key-name "$NAME" \
    --subnet-id "$subnet" --security-group-ids "$sg" --placement "GroupName=$NAME" \
    --instance-initiated-shutdown-behavior terminate "${market[@]}" \
    --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=30,VolumeType=gp3,DeleteOnTermination=true}' \
    --user-data "$(user_data)" \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Project,Value=croisette-bench},{Key=Name,Value=$NAME},{Key=Role,Value=$1}]" \
    --query 'Instances[0].InstanceId' --output text
}

up() {
  plan
  [[ -n $(ids) ]] && { echo "already up: $(ids)"; return; }
  mkdir -p "$STATE"
  echo "$REGION" >"$STATE/region"
  local ami vpc subnet sg myip az market=() launched=""
  [[ $SPOT == 1 ]] && market=(--instance-market-options 'MarketType=spot,SpotOptions={SpotInstanceType=one-time,InstanceInterruptionBehavior=terminate}')
  # Latest Ubuntu 24.04 from Canonical's account (ec2:DescribeImages; no SSM permission needed).
  ami=$("${AWS[@]}" ec2 describe-images --owners 099720109477 \
    --filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-$AMI_ARCH-server-*" Name=state,Values=available \
    --query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)
  vpc=$("${AWS[@]}" ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
  myip=$(curl -s https://checkip.amazonaws.com)
  "${AWS[@]}" ec2 create-key-pair --key-name "$NAME" --key-type ed25519 --query KeyMaterial --output text \
    --tag-specifications "$(printf "$TAG" key-pair)" >"$KEY"
  chmod 600 "$KEY"
  sg=$("${AWS[@]}" ec2 create-security-group --group-name "$NAME" --description "croisette bench" --vpc-id "$vpc" \
    --tag-specifications "$(printf "$TAG" security-group)" --query GroupId --output text)
  "${AWS[@]}" ec2 authorize-security-group-ingress --group-id "$sg" --protocol tcp --port 22 --cidr "$myip/32" >/dev/null
  "${AWS[@]}" ec2 authorize-security-group-ingress --group-id "$sg" --ip-permissions "IpProtocol=-1,UserIdGroupPairs=[{GroupId=$sg}]" >/dev/null
  "${AWS[@]}" ec2 create-placement-group --group-name "$NAME" --strategy cluster \
    --tag-specifications "$(printf "$TAG" placement-group)" >/dev/null
  # Both instances in one AZ (cluster placement group); on a capacity shortage, the next AZ.
  while read -r az _; do
    subnet=$("${AWS[@]}" ec2 describe-subnets --filters "Name=vpc-id,Values=$vpc" Name=default-for-az,Values=true \
      "Name=availability-zone,Values=$az" --query 'Subnets[0].SubnetId' --output text)
    echo "trying $az"
    if launch broker "$BROKER_TYPE" && launch client "$CLIENT_TYPE"; then launched=$az; break; fi
    local left; left=$(ids)
    if [[ -n $left ]]; then
      "${AWS[@]}" ec2 terminate-instances --instance-ids $left >/dev/null
      "${AWS[@]}" ec2 wait instance-terminated --instance-ids $left
    fi
  done < <(azs_by_price)
  [[ -n $launched ]] || { echo "no AZ has capacity for both instances; run: $0 down" >&2; exit 1; }
  "${AWS[@]}" ec2 wait instance-running --instance-ids $(ids)
  echo "waiting for the builds (a few minutes)..."
  local tries
  for role in broker client; do
    tries=0
    until ssh "${SSH_OPTS[@]}" -i "$KEY" "ubuntu@$(host_ip $role public)" test -f ready 2>/dev/null; do
      (( ++tries > 120 )) && { echo "$role not ready after 30 min (see /var/log/cloud-init-output.log); run: $0 down" >&2; exit 1; }
      sleep 15
    done
    echo "$role ready"
  done
}

run() {
  local client broker
  client=$(host_ip client public); broker=$(host_ip broker private)
  scp "${SSH_OPTS[@]}" -i "$KEY" "$KEY" remote.sh "ubuntu@$client:"
  ssh "${SSH_OPTS[@]}" -i "$KEY" "ubuntu@$client" \
    "chmod 600 key.pem && BROKER=$broker ARCH=$ARCH ONLY=${ONLY:-} bash remote.sh" | tee "../results-aws-$ARCH.txt"
}

down() {
  local i
  i=$(ids)
  if [[ -n $i ]]; then
    "${AWS[@]}" ec2 terminate-instances --instance-ids $i >/dev/null
    "${AWS[@]}" ec2 wait instance-terminated --instance-ids $i
  fi
  "${AWS[@]}" ec2 delete-placement-group --group-name "$NAME" 2>/dev/null || true
  local sg
  sg=$("${AWS[@]}" ec2 describe-security-groups --filters "Name=group-name,Values=$NAME" --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)
  [[ -n $sg && $sg != None ]] && "${AWS[@]}" ec2 delete-security-group --group-id "$sg"
  "${AWS[@]}" ec2 delete-key-pair --key-name "$NAME" >/dev/null 2>&1 || true
  rm -rf "$STATE"
  status
}

status() {
  "${AWS[@]}" resourcegroupstaggingapi get-resources --tag-filters Key=Project,Values=croisette-bench \
    --query 'ResourceTagMappingList[].ResourceARN' --output text 2>/dev/null || true
  "${AWS[@]}" ec2 describe-instances --filters Name=tag:Project,Values=croisette-bench \
    --query 'Reservations[].Instances[].[InstanceId,InstanceType,State.Name]' --output text
}

case ${1:-plan} in
  plan | up | run | down | status) "${1:-plan}" ;;
  *) echo "usage: $0 plan|up|run|down|status" >&2; exit 2 ;;
esac
