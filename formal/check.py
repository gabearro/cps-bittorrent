#!/usr/bin/env python3
"""Replay Lean contracts against the Nim engine. Fail closed on partial results."""
import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
BUILD = HERE / ".build"


@contextlib.contextmanager
def build_lock(path):
    # Concurrent targeted replays share Lake's object files. Hold the lock
    # through import so another build cannot replace a module as it loads.
    with path.open("a") as lock:
        if os.name == "posix":
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def run(*cmd, cwd=HERE, data="", timeout=300, env=None):
    proc = subprocess.run(cmd, input=data, text=True, cwd=cwd, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if proc.returncode:
        raise RuntimeError(f"{' '.join(map(str, cmd))} exited {proc.returncode}\n"
                           f"{proc.stdout[-1000:]}\n{proc.stderr[-4000:]}")
    return proc.stdout


def contracts(names, scratch):
    """Only Lean sees expected values. Probes never receive them."""
    run("lake", "build", "Audit", *("Swarm." + name for name in names))
    imports = "".join(f"import Swarm.{n}\n" for n in names)
    audit = "import Audit\n#eval auditContracts [" + ", ".join("`Swarm." + n for n in names) + "]\n"
    emit = "".join(f'  emit "{n}" Swarm.{n}.cases\n' for n in names)
    driver = scratch / "Emit.lean"
    driver.write_text(imports + audit + r"""
def emit (suite : String) (rows : List (String × String)) : IO Unit := do
  for (trace, observation) in rows do
    IO.println (suite ++ "\t" ++ trace ++ "\t" ++ observation)

def main : IO Unit := do
""" + emit)
    rows = {name: {} for name in names}
    for line in run("lake", "env", "lean", "--run", driver).splitlines():
        fields = line.split("\t")
        if len(fields) != 3 or fields[0] not in rows or not all(fields):
            raise ValueError(f"invalid contract output {line!r}")
        name, trace, expected = fields
        if trace in rows[name]:
            raise ValueError(f"{name} duplicate input {trace!r}")
        rows[name][trace] = expected
    for name in names:
        if not rows[name]:
            raise ValueError(f"{name} emitted no cases")
    return rows


def compile_probe(name, mm, target, cache):
    source = HERE / "probes" / (name + ".nim")
    if target != REPO:
        # Nim discovers project configuration from the main file. Compile
        # our adapter under the target so it uses that checkout's paths.
        staged = cache / source.name
        if not staged.exists() or staged.read_bytes() != source.read_bytes():
            shutil.copyfile(source, staged)
        source = staged
    exe = cache / name
    flags = ["-d:cpsWebTorrent"] if name == "WebTorrent" else []
    # Most probes use the same runtime and protocol modules. Let Nim
    # reuse unchanged generated objects within one build configuration.
    # Separate executables and the per-probe lock protect ongoing replays.
    variant = "webtorrent" if flags else "standard"
    with build_lock(cache / (variant + "-build.lock")):
        run("nim", "c", "--hints:off", "--threads:on", "--mm:" + mm, *flags,
            "--parallelBuild:2", "--nimcache:" + str(cache / (variant + "-cache")),
            "--path:" + str(target / "src"), "-o:" + str(exe), source, cwd=target)
    return exe


def observe(exe, traces, scratch):
    # A probe gets a fresh working directory with no real downloads or state.
    with tempfile.TemporaryDirectory(dir=scratch) as root:
        env = dict(os.environ, HOME=root, TMPDIR=root, XDG_CONFIG_HOME=root)
        lines = run(exe, data="".join(t + "\n" for t in traces), cwd=root, env=env).splitlines()
    if len(lines) != len(traces) or any(not v or "\t" in v for v in lines):
        raise ValueError(f"{exe.name} expected {len(traces)} nonempty replies, got "
                         f"{len(lines)}. Sample {lines[:3]!r}")
    return dict(zip(traces, lines))


def contract_digest(name, rows, traces):
    """Identify both source files and the exact ordered input/expectation pairs."""
    digest = hashlib.sha256()
    for source in (HERE / "Swarm" / (name + ".lean"), HERE / "probes" / (name + ".nim")):
        digest.update(source.read_bytes() + b"\0")
    for trace in traces:
        digest.update((trace + "\t" + rows[trace] + "\n").encode())
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("models", nargs="*", help="model names (default all)")
    parser.add_argument("--trace", help="replay an exact trace in one model")
    parser.add_argument("--mm", choices=["atomicArc", "arc", "orc"], default="atomicArc")
    parser.add_argument("--against", type=Path, default=REPO,
                        help="compile these probes against another configured engine checkout")
    parser.add_argument("--repeat", action="store_true", help="verify again in reverse order")
    parser.add_argument("--json", type=Path, help="write all mismatches as JSON")
    parser.add_argument("--limit", type=int, default=3, help="example mismatches per model")
    opts = parser.parse_args()
    target = opts.against.resolve()
    if not (target / "src/cps/bittorrent/client.nim").is_file():
        parser.error(f"not a cps-bittorrent checkout: {target}")
    models = {p.stem for p in (HERE / "Swarm").glob("*.lean")}
    probes = {p.stem for p in (HERE / "probes").glob("*.nim")}
    if not opts.models and models != probes:
        parser.error(f"unpaired adapters or models: {sorted(models ^ probes)}")
    names = opts.models or sorted(models)
    if not names or len(set(names)) != len(names) or any(
            not re.fullmatch("[A-Z][A-Za-z0-9]*", n) or n not in models & probes for n in names):
        parser.error(f"choose distinct models from {sorted(models & probes)}")
    if opts.trace is not None and len(names) != 1:
        parser.error("--trace requires one model")

    BUILD.mkdir(exist_ok=True)
    cache = (BUILD if target == REPO else target / ".nimcache" / "contracts") / opts.mm
    cache.mkdir(parents=True, exist_ok=True)
    results = {}
    total = missed = 0
    with tempfile.TemporaryDirectory(dir=BUILD) as tmp:
        scratch = Path(tmp)
        with build_lock(BUILD / "lake.lock"):
            suites = contracts(names, scratch)
        for name, rows in suites.items():
            traces = list(rows)
            if opts.trace is not None:
                if opts.trace not in rows:
                    parser.error(f"no such {name} case: {opts.trace!r}")
                traces = [opts.trace]
            with build_lock(cache / (name + ".lock")):
                exe = compile_probe(name, opts.mm, target, cache)
                observed = observe(exe, traces, scratch)
                if opts.repeat and observe(exe, traces[::-1], scratch) != observed:
                    raise RuntimeError(f"{name} inconsistent results on reverse replay")
            errors = [{"trace": t, "expected": rows[t], "observed": observed[t]}
                      for t in traces if observed[t] != rows[t]]
            errors.sort(key=lambda e: (len(e["trace"]), e["trace"]))
            if opts.json:
                results[name] = {"cases": len(traces), "differences": errors,
                                 "contract_sha256": contract_digest(name, rows, traces)}
            total += len(traces)
            missed += len(errors)
            print(f"{name}: {len(traces)} cases, {len(errors)} differences", flush=True)
            if opts.trace is not None and not errors:
                print(f"  {opts.trace} -> {observed[opts.trace]}")
            for err in errors[:max(0, opts.limit)]:
                print(f'  {err["trace"]}  expected {err["expected"]}  got {err["observed"]}')
    if opts.json:
        opts.json.write_text(json.dumps(results, indent=2) + "\n")
    print(f"{total} cases, {missed} differences across {len(suites)} models")
    return int(missed > 0)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"conformance check failed: {exc}", file=sys.stderr)
        sys.exit(2)
