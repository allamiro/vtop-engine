set -euo pipefail
export CARGO_TERM_COLOR=never
T=crates/vtop-log/tests/zz_measure.rs
cp .github/measure.rs $T
build() { cargo test --release --locked -p vtop-log --test zz_measure --no-run --message-format=json 2>err.txt | python3 -c "
import sys,json
for l in sys.stdin:
    m=json.loads(l)
    if m.get('executable') and m['target']['name']=='zz_measure': print(m['executable'])" > exe.txt || { cat err.txt; exit 1; }; cp "$(cat exe.txt)" "$1"; }
build ./after
git checkout -q HEAD~2 -- crates/vtop-log/src
git diff --cached --stat
build ./before
cmp before after && { echo "same binary"; exit 1; }
nproc; grep -m1 'model name' /proc/cpuinfo; free -g; df -h / /mnt || true; lsblk -o NAME,SIZE,ROTA,MODEL,MOUNTPOINT
sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /opt/hostedtoolcache || true
B=$PWD/ranges; mkdir -p $B; df -h $B
G=$((1024*1024*1024))
drop() { sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null; }
one() { # name bytes value segment repeats
  export DIR=$B/$1 BYTES=$2 VALUE=$3 SEGMENT=$4
  ./after build --ignored --exact --nocapture | grep BUILT
  du -sb $DIR
  drop; echo "RAW $1 $( { cat $DIR/*.segment $DIR/*.active 2>/dev/null | dd of=/dev/null bs=1M; } 2>&1 | tail -n1)"
  for n in $(seq $5); do for v in before after; do
    drop; echo "TIME $1 cold $v $n $(./$v time_open --ignored --exact --nocapture | grep OPENED)"
    if [ "$6" = warm ]; then echo "TIME $1 warm $v $n $(./$v time_open --ignored --exact --nocapture | grep OPENED)"; fi
  done; done
  rm -rf $DIR
}
one 1GiB-1KiB-seg256MiB $G 1024 $((G/4)) 3 warm
one 4GiB-1KiB-seg1GiB $((4*G)) 1024 $G 3 warm
one 4GiB-1KiB-oneopen $((4*G)) 1024 $((8*G)) 3 warm
one 1GiB-100B-seg256MiB $G 100 $((G/4)) 3 warm
one 24GiB-1KiB-seg1GiB $((24*G)) 1024 $G 2 cold
