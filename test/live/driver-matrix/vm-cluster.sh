#!/usr/bin/env bash
# ============================================================
# vm-cluster.sh: VM 호스트에 control-plane VM 과 worker VM 으로 kubeadm 클러스터를 만들고 지운다(T2)
# 상세: 장치 없는 control-plane VM 하나와 worker VM 들(장치를 넘길 수 있음)을 같은 VM 호스트의 기본 망에 둔다.
#       containerd mirror 는 내부 레지스트리의 proxy cache 를 쓰고, CNI 는 flannel 이다. kubectl·helm 은 CP VM 안에서 쓴다.
#       사용: ./vm-cluster.sh create <클러스터> <K8s 부 버전> <CP 기준디스크> <worker>... | destroy <클러스터> | ip <VM>
#       worker 형식: <이름>=<기준디스크>[,hostdev=<BDF>][,hostdev=<BDF>][,mmio64=<MB>][,vcpu=N][,mem=MB]
# 생성일: 2026-11-29 | 수정일: 2026-11-30
# ============================================================
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./lib.sh

FLANNEL_VERSION="${FLANNEL_VERSION:-v0.28.10}"
HELM_BIN="${HELM_BIN:-$(command -v helm)}"
POD_CIDR="${POD_CIDR:-10.244.0.0/16}"

# containerd mirror: 원본 레지스트리 → 내부 proxy cache 프로젝트. 내부 레지스트리 자체는 HTTP 로 접근한다.
mirrors_script() {
  cat <<SH
      mkdir -p /etc/containerd/certs.d
      m() { mkdir -p "/etc/containerd/certs.d/\$1"; printf 'server = "%s"\n[host."http://$REG/v2/%s"]\n  capabilities = ["pull", "resolve"]\n  override_path = true\n' "\$2" "\$3" > "/etc/containerd/certs.d/\$1/hosts.toml"; }
      m registry.k8s.io https://registry.k8s.io cache-k8s
      m docker.io https://registry-1.docker.io cache-dockerhub
      m ghcr.io https://ghcr.io cache-ghcr
      m nvcr.io https://nvcr.io cache-nvcr
      mkdir -p "/etc/containerd/certs.d/$REG"
      printf 'server = "http://$REG"\n[host."http://$REG"]\n  capabilities = ["pull", "resolve"]\n' > "/etc/containerd/certs.d/$REG/hosts.toml"
SH
}

node_user_data() {
  local name=$1 minor=$2
  user_data_common "$name"
  cat <<UD
write_files:
  - path: /usr/local/sbin/kcloud-k8s-node.sh
    permissions: '0755'
    content: |
      #!/bin/bash
      set -euxo pipefail
      export DEBIAN_FRONTEND=noninteractive
      printf 'overlay\nbr_netfilter\n' > /etc/modules-load.d/k8s.conf
      modprobe overlay; modprobe br_netfilter
      printf 'net.bridge.bridge-nf-call-iptables=1\nnet.bridge.bridge-nf-call-ip6tables=1\nnet.ipv4.ip_forward=1\n' > /etc/sysctl.d/99-k8s.conf
      sysctl --system >/dev/null
      swapoff -a
      # snapshot 서버가 일시적으로 503 을 돌려주는 경우가 있어 저장소 조회·내려받기는 간격을 두고 다시 시도한다
      retry() { local i; for i in 1 2 3 4 5 6; do "\$@" && return 0; sleep 60; done; return 1; }
      retry apt-get update
      # kubeadm 1.31 은 사전 점검에서 conntrack 을 요구하는데 kubelet 패키지가 끌어오지 않는다
      retry apt-get install -y containerd apt-transport-https ca-certificates curl gpg conntrack
      mkdir -p /etc/containerd /etc/apt/keyrings
      containerd config default > /etc/containerd/config.toml
      sed -i 's/SystemdCgroup = false/SystemdCgroup = true/; s#config_path = ""#config_path = "/etc/containerd/certs.d"#' /etc/containerd/config.toml
      # containerd 2.x 의 CRI 는 transfer 서비스로 이미지를 받고, 그 경로는 HTTP 레지스트리의 hosts.toml 을 따르지 않는다(2.2.1 확인)
      sed -i 's/use_local_image_pull = false/use_local_image_pull = true/' /etc/containerd/config.toml
$(mirrors_script)
      systemctl restart containerd
      curl -fsSL https://pkgs.k8s.io/core:/stable:/v$minor/deb/Release.key | gpg --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg
      echo 'deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/v$minor/deb/ /' > /etc/apt/sources.list.d/kubernetes.list
      retry apt-get update
      retry apt-get install -y kubelet kubeadm kubectl
      apt-mark hold kubelet kubeadm kubectl
      touch /var/lib/kcloud-k8s-node.done
runcmd:
  - [bash, -c, '/usr/local/sbin/kcloud-k8s-node.sh > /var/log/kcloud-k8s-node.log 2>&1 || touch /var/lib/kcloud-k8s-node.failed']
UD
}

# create_node 이름 기준디스크 K8s부버전 [hostdev=BDF ...] [mmio64=MB] [vcpu=N] [mem=MB]
create_node() {
  local name=$1 base=$2 minor=$3; shift 3
  local vcpu=8 mem=16384 extra=() ud
  for o in "$@"; do
    case "$o" in
      hostdev=*) extra+=(--hostdev "${o#hostdev=},xpath0.set=./@managed=no") ;;
      mmio64=*) extra+=(--qemu-commandline="'-fw_cfg name=opt/ovmf/X-PciMmio64Mb,string=${o#mmio64=}'") ;;
      vcpu=*) vcpu=${o#vcpu=} ;;
      mem=*) mem=${o#mem=} ;;
    esac
  done
  ud=$(mktemp); node_user_data "$name" "$minor" > "$ud"
  vm_create "$name" "$base" "$vcpu" "$mem" 60 "$ud" "${extra[@]}"; local rc=$?
  rm -f "$ud"; return $rc
}

wait_node_ready() {  # wait_node_ready 이름 → IP
  local name=$1 ip t0=$SECONDS
  ip=$(vm_wait_ssh "$name" 900) || return 1
  while [ $((SECONDS - t0)) -lt 1200 ]; do
    vm "$ip" 'test -e /var/lib/kcloud-k8s-node.done' 2>/dev/null && { echo "$ip"; return 0; }
    vm "$ip" 'test -e /var/lib/kcloud-k8s-node.failed' 2>/dev/null && { echo "$name: 노드 준비 실패" >&2; vm "$ip" 'sudo tail -20 /var/log/kcloud-k8s-node.log' >&2; return 1; }
    sleep 10
  done
  return 1
}

cmd_create() {
  local cl=$1 minor=$2 cpbase=$3; shift 3
  local cp="$cl-cp" cpip
  create_node "$cp" "$cpbase" "$minor" vcpu=4 mem=8192 || return 1
  local specs=("$@") pids=()
  for spec in "${specs[@]}"; do
    local wname=${spec%%=*} rest=${spec#*=}
    IFS=, read -r -a parts <<<"$rest"
    create_node "$cl-$wname" "${parts[0]}" "$minor" "${parts[@]:1}" &
    pids+=($!)
  done
  cpip=$(wait_node_ready "$cp") || { echo "CP 준비 실패" >&2; return 1; }
  local patch; patch=$(vm "$cpip" "kubeadm version -o short")
  vm "$cpip" "sudo kubeadm init --kubernetes-version $patch --pod-network-cidr $POD_CIDR --apiserver-advertise-address $cpip > /tmp/kubeadm-init.log 2>&1 && mkdir -p ~/.kube && sudo cp /etc/kubernetes/admin.conf ~/.kube/config && sudo chown \$(id -u) ~/.kube/config" \
    || { vm "$cpip" 'tail -30 /tmp/kubeadm-init.log' >&2; return 1; }
  vm "$cpip" "kubectl apply -f https://github.com/flannel-io/flannel/releases/download/$FLANNEL_VERSION/kube-flannel.yml >/dev/null"
  scp -q "${SSHO[@]}" -i "$SSH_KEY" -o ProxyJump="$VMHOST" "$HELM_BIN" "ubuntu@$cpip:/tmp/helm" && vm "$cpip" 'sudo install -m 755 /tmp/helm /usr/local/bin/helm'
  local join; join=$(vm "$cpip" 'sudo kubeadm token create --print-join-command')
  for p in "${pids[@]}"; do wait "$p"; done
  for spec in "${specs[@]}"; do
    local w="$cl-${spec%%=*}" wip
    wip=$(wait_node_ready "$w") || { echo "$w 준비 실패" >&2; return 1; }
    vm "$wip" "sudo $join > /tmp/kubeadm-join.log 2>&1" || { vm "$wip" 'tail -20 /tmp/kubeadm-join.log' >&2; return 1; }
  done
  vm "$cpip" 'kubectl wait --for=condition=Ready nodes --all --timeout=600s >/dev/null && kubectl get nodes -o wide'
  echo "cp=$cpip"
}

cmd_destroy() {
  local cl=$1
  for n in $(host "sudo virsh list --all --name" | grep -E "^$cl-"); do vm_destroy "$n"; echo "destroyed $n"; done
}

# source 하면 함수만 쓴다(run-t2.sh 가 worker 를 다시 만들 때)
[ "${BASH_SOURCE[0]}" = "$0" ] || return 0
case "${1:-}" in
  create) shift; cmd_create "$@" ;;
  destroy) shift; cmd_destroy "$@" ;;
  ip) vm_ip "$2" ;;
  *) echo "usage: $0 create|destroy|ip ..." >&2; exit 2 ;;
esac
