#!/bin/bash
set -euo pipefail
vm_root=/home/pepinhei.guest/mycelial-qualification/src/outcomes
local_root=.scratch/framework-implementation/evidence/23/linux
for name in \
  23-regression-tail.xml 23-closed-request.xml 23-linux-quality.xml \
  23-linux-quality.log 23-linux-build.log 23-linux-manifest.log \
  23-final-exit-codes.json 23-correction-exit-codes.json \
  23-final-regression-tail.log 23-final-closed-request.log \
  23-final-quality-build-manifest.log; do
  limactl copy "mycelial-qualification:$vm_root/build/$name" "$local_root/$name"
done
limactl shell mycelial-qualification -- bash -lc \
  'cd "$HOME/mycelial-qualification/src/outcomes"; sha256sum dist/mycelial_maf-0.1.0.dev0-py3-none-any.whl > build/wheel-sha256.txt'
limactl copy "mycelial-qualification:$vm_root/build/wheel-sha256.txt" "$local_root/wheel-sha256.txt"
