# Streamgres benchmarks. Run one benchmark at a time, with the Mac plugged in.
# `just` lists the recipes.

# Python with psutil, e.g. PY=$(nix-shell -p 'python3.withPackages(p: [p.psutil])' --run 'which python3')
py := env_var_or_default("PY", "python3")
# The Streamgres commit these results were measured on.
streamgres := "140f5a70788792d568717565658a662d41c6865e"
run := "caffeinate -dimsu " + py + " bench.py"

default:
    @just --list

# Create and start the VM: 8 cores, 10 GB, rootful.
vm:
    podman machine init sync-bench --cpus 8 --memory 10240 --disk-size 40 --rootful
    podman machine start sync-bench

# Build the Streamgres image at the measured commit, and the harness image.
images:
    [ -d .work/streamgres ] || git clone https://github.com/juspay/streamgres .work/streamgres
    git -C .work/streamgres fetch -q && git -C .work/streamgres checkout -q {{streamgres}}
    podman --connection sync-bench-root build -f .work/streamgres/docker/server/Dockerfile -t localhost/streamgres:bench .work/streamgres
    podman --connection sync-bench-root build -f Containerfile -t localhost/syncbench:latest .

# Unit tests for the maths and the verdict rules.
test:
    cargo test --release
    python3 -m unittest

# Test 1: write rate.
write-rate:
    {{py}} bench.py setup --layout more-pg
    {{run}} selftest --layout more-pg --writers 64
    {{run}} dry --layout more-pg --writers 64
    {{run}} ladder --layout more-pg --writers 64 --rates 500,1000,2000,4000,8000,16000
    {{run}} fine --layout more-pg --writers 64 --rates 20000,24000,28000,32000

# Test 2: busy channel, with the defaults and with 2 group threads.
busy:
    {{py}} bench.py setup --layout busy
    {{run}} busy --writers 8 --rate 100 --layout busy --name busy --repeats 1 --viewers 200,400,800,1200,1600,2000,2400,2800,3200
    {{run}} busy --writers 8 --rate 100 --layout busy --name busy --repeats 5 --viewers 2000,2400,2800,3200
    {{run}} busy --writers 8 --rate 100 --layout busy --name busy-g2 --group-threads 2 --repeats 1 --viewers 2400
    {{run}} busy --writers 8 --rate 100 --layout busy --name busy-g2 --group-threads 2 --repeats 3 --viewers 3200

# Test 2 again with a third core for Streamgres.
busy3:
    {{py}} bench.py setup --layout busy3
    {{run}} busy --writers 8 --rate 100 --layout busy3 --name busy3 --repeats 3 --viewers 2400,3200,4000,4800
    {{run}} busy --writers 8 --rate 100 --layout busy3 --name busy3-g2 --group-threads 2 --repeats 1 --viewers 2400
    {{run}} busy --writers 8 --rate 100 --layout busy3 --name busy3-g2 --group-threads 2 --repeats 3 --viewers 3200

# Tests 3 and 4: hydrate, connection storms and update.
shapes:
    {{py}} bench.py setup --layout busy
    {{run}} shape-selftest --layout busy
    {{run}} hydrate --layout busy --repeats 3
    {{run}} storm --layout busy --repeats 3 --clients 200,800,3200
    {{run}} update --layout busy --repeats 3 --clients 1,100

# Everything, in order.
all: test write-rate busy busy3 shapes report

# Build results/report.html from the saved runs.
report:
    {{py}} bench.py report

# Stop the VM.
stop:
    podman machine stop sync-bench
