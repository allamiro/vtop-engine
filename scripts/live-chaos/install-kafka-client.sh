#!/usr/bin/env bash
# Installs the stock Kafka client of the live-chaos scenarios on a hosted Ubuntu
# runner: Ubuntu's kcat, on the librdkafka release that Cargo.lock pins.
#
# Not on Ubuntu 24.04's own librdkafka (2.3.0). An idempotent producer of
# librdkafka 2.3.0 and 2.4.0 can stop with "Unable to reconstruct MessageSet"
# after a batch was refused or timed out
# (https://github.com/confluentinc/librdkafka/issues/4736, fixed in 2.5.0): each
# record of the batch gets its own retry time. A producer that wakes between two
# of them puts only the first part together, sees that this is not the batch it
# sent before, and stops without sending it. A failover scenario refuses
# batches, so it could fail by chance with nothing wrong on the server. The only
# setting that avoids it is one record per batch, and then no scenario would
# retry a batch of several records any more.
#
# The source is the rdkafka-sys crate, which carries librdkafka's. cargo checks
# it against the checksum in Cargo.lock when it downloads it from crates.io; a
# crate that comes out of the restored build cache is not checked again. The
# engine's own Kafka source is built from the same crate.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

sudo apt-get update -qq
sudo apt-get install -y -qq --no-install-recommends \
  kcat cmake g++ libssl-dev zlib1g-dev libzstd-dev

crate="$(cargo metadata --locked --all-features --format-version 1 \
  | jq -er '.packages[] | select(.name == "rdkafka-sys") | "\(.version) \(.manifest_path)"')"
version="${crate%% *}"
version="${version#*+}"
source_dir="$(dirname "${crate#* }")/librdkafka"

build="$(mktemp -d)"
trap 'rm -rf "$build"' EXIT
cmake -S "$source_dir" -B "$build" -DCMAKE_BUILD_TYPE=Release \
  -DRDKAFKA_BUILD_TESTS=OFF -DRDKAFKA_BUILD_EXAMPLES=OFF \
  -DWITH_SSL=ON -DWITH_ZLIB=ON -DWITH_ZSTD=ON -DWITH_CURL=OFF -DWITH_SASL=OFF > "$build/configure.log" 2>&1 \
  || { cat "$build/configure.log"; exit 1; }
cmake --build "$build" --target rdkafka --parallel "$(nproc)" > "$build/build.log" 2>&1 \
  || { cat "$build/build.log"; exit 1; }
# /usr/local/lib comes before the distribution's directory for the loader.
sudo install -m 0644 "$build/src/librdkafka.so.1" /usr/local/lib/librdkafka.so.1
sudo ldconfig

client="$(kcat -V 2>&1)" || { echo "kcat does not start: $client" >&2; exit 1; }
grep -qF "librdkafka $version " <<< "$client" \
  || { echo "kcat does not run on librdkafka $version: $client" >&2; exit 1; }
echo "$client"
