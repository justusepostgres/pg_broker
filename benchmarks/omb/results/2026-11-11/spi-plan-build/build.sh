#!/usr/bin/env bash
set -euo pipefail
exec 9>/home/ubuntu/omb-pair.lock
flock -n 9
[[ $(hostname) = pg-broker-omb-verification-1 ]]
[[ -z $(sudo docker ps -q) ]]
! pgrep -x java >/dev/null
[[ $(df --output=avail -BG /home/ubuntu | tail -1 | tr -dc 0-9) -gt 100 ]]
cd /home/ubuntu
sha256sum -c omb-spiplan018-source.sha256
mkdir candidate-spiplan018
sudo docker run --name omb-build-spiplan018 --memory=6g --cpus=2 --network=none \
 -v /home/ubuntu/omb-spiplan018-source.tar.gz:/input.tar.gz:ro \
 -v /home/ubuntu/candidate-spiplan018:/out \
 sha256:dccffb5d7a3ac4a4ae357dfcf851613e38a1d8b0ee25d7834f75185aee827c28 \
 bash -c 'set -euo pipefail
 tar -xzf /input.tar.gz -C /src
 cd /src
 rustc --version > /out/rust-version.txt
 /opt/pgsql/bin/pg_config --version > /out/postgres-version.txt
 cargo build --release --locked --offline -p pg_broker
 cp target/release/libpg_broker.so /out/pg_broker-default.so
 cargo build --release --locked --offline -p pg_broker --features spi-plan-cache
 cp target/release/libpg_broker.so /out/pg_broker-cached.so
 ldd /out/pg_broker-default.so > /out/default-linkage.txt
 ldd /out/pg_broker-cached.so > /out/cached-linkage.txt
 ! grep -q "not found" /out/*-linkage.txt
 cd /out
 sha256sum pg_broker-default.so pg_broker-cached.so > SHA256SUMS
 printf "Build only; no runtime or benchmark verification.\n" > complete.txt'
