#!/usr/bin/env bash
# Prepare a new Ubuntu 24.04 x86-64 computer for the MAF tests. The AWS plan in
# tools/test_host.yaml runs it as root at the first start. It changes system
# settings, so use it only on a computer that you delete after the tests.
set -euo pipefail

user=ubuntu
checkout=/home/$user/mycelial-maf
tools=/opt/maf-tools

[ "$(id -u)" = 0 ] || { echo "Run this as root." >&2; exit 1; }
grep -q '^VERSION_ID="24.04"' /etc/os-release && [ "$(uname -m)" = x86_64 ] ||
  { echo "This needs Ubuntu 24.04 on x86-64." >&2; exit 1; }

as_user() {
  runuser -u "$user" -- env HOME="/home/$user" XDG_RUNTIME_DIR="/run/user/$(id -u "$user")" \
    DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$(id -u "$user")/bus" \
    PATH="/home/$user/.local/bin:$tools/jdk/bin:/usr/bin:/bin:/usr/sbin:/sbin" "$@"
}

# A checked download: address, SHA-256, directory. The archive's top directory is dropped.
unpack() {
  local archive
  archive=$(mktemp)
  curl -fsSL --retry 3 "$1" -o "$archive"
  echo "$2  $archive" | sha256sum --check --quiet
  mkdir -p "$3"
  tar -xzf "$archive" -C "$3" --strip-components=1 --no-same-owner
  rm "$archive"
}

echo "== Packages"
export DEBIAN_FRONTEND=noninteractive
install -d -m 0755 /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
keys=$(gpg --batch --show-keys --with-colons /etc/apt/keyrings/docker.asc)
grep -qx 'fpr:::::::::9DC858229FC7DD38854AE2D88D81803C0EBFCD88:' <<< "$keys"
echo 'deb [arch=amd64 signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu noble stable' \
  > /etc/apt/sources.list.d/docker.list
apt-get update -qq
apt-get install -y -qq --no-install-recommends docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-ce-rootless-extras uidmap slirp4netns dbus-user-session \
  dbus-x11 gnome-keyring python3-venv systemd-container tmux
usermod -aG docker "$user"

echo "== Pinned Java and age"
unpack 'https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13%2B9/OpenJDK21U-jdk_x64_linux_hotspot_21.0.13_9.tar.gz' \
  d7f5d5cf865a2902b70ff549b97586a7d3f234e016f041ab447ea740c7d66d1c "$tools/jdk"
unpack https://github.com/FiloSottile/age/releases/download/v1.3.2/age-v1.3.2-linux-amd64.tar.gz \
  cbe24006683f8eb669266162894b9a522a1af52f2665fbc63a4bb032ed26ac10 "$tools/age"

echo "== Docker without root rights, for the restricted workers"
# Ubuntu 24.04 denies user namespaces to programs without an AppArmor profile.
printf '%s\n' 'abi <abi/4.0>,' 'include <tunables/global>' \
  '/usr/bin/rootlesskit flags=(unconfined) {' '  userns,' '}' > /etc/apparmor.d/usr.bin.rootlesskit
systemctl restart apparmor.service
mkdir -p /etc/systemd/system/user@.service.d
printf '%s\n' '[Service]' 'Delegate=cpu cpuset io memory pids' \
  > /etc/systemd/system/user@.service.d/delegate.conf
systemctl daemon-reload
loginctl enable-linger "$user"
systemctl restart "user@$(id -u "$user").service"
as_user dockerd-rootless-setuptool.sh install --force
as_user docker context use default

echo "== Python and the locked packages"
as_user python3 -m venv "/home/$user/.uv-tool"
as_user "/home/$user/.uv-tool/bin/python" -m pip install --quiet 'uv>=0.13.15'
as_user env --chdir="/home/$user" "/home/$user/.uv-tool/bin/uv" python install 3.14.11
as_user env --chdir="$checkout" python3 tools/setup_worktree.py

echo "== Settings for each sign-in"
cat > /etc/profile.d/maf-test-host.sh <<PROFILE
if [ "\$(id -un)" = "$user" ]; then
  umask 022  # MAF refuses a settings file that a group can change
  export PATH="\$HOME/.local/bin:$tools/jdk/bin:\$PATH"
  export XDG_RUNTIME_DIR="/run/user/\$(id -u)"
  export DBUS_SESSION_BUS_ADDRESS="unix:path=\$XDG_RUNTIME_DIR/bus"
  export MYCELIAL_AGE_BINARY="$tools/age/age"
  export MYCELIAL_ROOTLESS_SOCKET="\$XDG_RUNTIME_DIR/docker.sock"
fi
PROFILE

echo "== The computer"
as_user env --chdir="$checkout" git log -1 --format='commit %H'
uname -srm
grep PRETTY_NAME /etc/os-release
lscpu | grep 'Model name'
nproc
grep MemTotal /proc/meminfo
df -h / | tail -1
stat -fc 'cgroup filesystem: %T' /sys/fs/cgroup
as_user docker info --format '{{.ServerVersion}} {{.CgroupDriver}} cgroup v{{.CgroupVersion}}'
as_user docker --host "unix:///run/user/$(id -u "$user")/docker.sock" info \
  --format 'without root: {{.ServerVersion}} {{.CgroupDriver}} cgroup v{{.CgroupVersion}} {{.SecurityOptions}} {{.Warnings}}'
echo "MAF test computer is ready"
