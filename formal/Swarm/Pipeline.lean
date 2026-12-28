import Std

/-!
A seek competes with two older, unassembled pieces for a bounded working
set. The source's negotiated request window can shrink while those pieces
are downloading. Cancellation is justified only by a usable replacement.
-/
namespace Swarm.Pipeline

structure Dispatch where
  kept : Nat
  cancelled : Nat := 0
  fresh : Nat := 0

/-- Two full piece slots. Reclaim the smaller train only if a replacement
would fit. In strict deadline mode the new piece can also preempt older
individual blocks. In playback mode retain the remaining background work. -/
def plan (a b limit wanted : Nat) (eligible strict : Bool) : Dispatch :=
  let old := a + b
  let rest := old - min a b
  if eligible && old ≤ limit && limit > rest && wanted > 0 then
    let keep := if strict then min rest (limit - wanted) else rest
    { kept := keep, cancelled := old - keep, fresh := min wanted (limit - keep) }
  else { kept := old }

theorem preserves_work (a b limit wanted : Nat) (eligible strict : Bool) :
    let d := plan a b limit wanted eligible strict
    d.kept + d.cancelled = a + b ∧
    d.kept + d.fresh ≤ max (a + b) limit ∧
    (a + b > limit → d.kept = a + b ∧ d.fresh = 0) ∧
    (d.cancelled > 0 → d.fresh > 0) ∧
    (d.fresh > 0 → eligible = true ∧ d.kept + d.fresh ≤ limit ∧ d.fresh ≤ wanted) := by
  simp only [plan]
  cases strict <;> split <;> simp_all <;> omega

inductive Mode | playback | streaming deriving BEq
inductive Gate | ready | fullDisk | draining | retry | absent | choke | parked | slow
  deriving BEq

private def Gate.name : Gate → String
  | .ready => "ready" | .fullDisk => "disk-full" | .draining => "draining" | .retry => "retry"
  | .absent => "missing" | .choke => "choke" | .parked => "reader-wait" | .slow => "slow"

private def snapshot (old : Nat) (d : Dispatch) (moved : Bool) : String :=
  let first := if moved then 2 else 0
  s!"initial={old} cancel={d.cancelled} request={d.fresh} " ++
    s!"pending={d.kept + d.fresh} new={d.fresh} deadline={first}"

private def paths (initial limit : Nat) (mode : Mode) (gate : Gate) : List (String × String) :=
  let start := s!"fill-{initial}"
  let changed := s!"{start} reqq-{limit} {gate.name}"
  let method := if mode == .playback then "playback" else "streaming"
  let before := snapshot initial { kept := initial } false
  let action := plan 2 (initial - 2) limit 2 (gate == .ready) (mode == .streaming)
  [(start, before), (changed, before), (changed ++ " seek-" ++ method, snapshot initial action true)]

def cases : List (String × String) :=
  let traces := [3, 4].flatMap fun initial =>
    [Mode.playback, .streaming].flatMap fun mode =>
      let gates := [Gate.ready, .fullDisk, .draining, .retry, .absent, .choke] ++
        (if mode == .streaming then [.parked, .slow] else [])
      gates.flatMap fun gate =>
        [initial, 1].flatMap fun limit => paths initial limit mode gate
  (traces ++ paths 3 4 .playback .ready ++ paths 3 4 .streaming .ready).eraseDups

end Swarm.Pipeline
