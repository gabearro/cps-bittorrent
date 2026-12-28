import Std

namespace Swarm.WebTorrent

/- A persistent tracker with a 60-second ordinary interval and a 30-second
   minimum. A tick is 30 seconds. An existing peer occupies the last slot,
   so an automatic extra batch of offers is never useful. -/
inductive Phase where
  | joining | pending | cooling (forced : Bool) | ready | closed

inductive Payload where
  | fetching | owed | complete
  deriving DecidableEq

structure State where
  phase : Phase := .joining
  payload : Payload := .fetching

inductive Input where
  | ack | tick | force | finish | stop

def message (s : State) (event : String) : String :=
  s!"v1/{event}/{if s.payload == .fetching then 4 else 0}"

/-- Once admitted, the final event on a clean stop is stopped. Report a
    newly completed transfer first even if a refresh still awaits its reply. -/
def settle (s : State) (closing : Bool) : State × List String :=
  let owed := s.payload == .owed
  let completion := if owed then [message s "completed"] else []
  let phase := if closing then Phase.closed else if owed then .pending else .cooling false
  let next := { phase, payload := if owed then .complete else s.payload : State }
  (next, completion ++ if closing then [message s "stopped"] else [])

def step (s : State) (input : Input) : State × List String :=
  match s.phase, input with
  | .closed, _ => (s, [])
  | .joining, .stop => ({ s with phase := .closed }, [])
  | _, .stop => settle s true
  | .joining, .ack | .pending, .ack => settle s false
  | _, .finish =>
    if s.payload != .fetching then (s, [])
    else
      let done := { s with payload := .owed }
      match s.phase with
      | .joining | .pending => (done, [])
      | _ => settle done false
  | .cooling _, .force => ({ s with phase := .cooling true }, [])
  | .cooling false, .tick => ({ s with phase := .ready }, [])
  | .cooling true, .tick | .ready, .tick | .ready, .force =>
    ({ s with phase := .pending }, [message s "update"])
  | _, _ => (s, [])

def run (s : State) : List Input → State × List String
  | [] => (s, [])
  | input :: rest =>
    let (next, sent) := step s input
    let (last, later) := run next rest
    (last, sent ++ later)

/-- Refreshes while an announce is in flight cannot schedule a later extra
    message, even when followed by arbitrary further events. -/
theorem coalesced (s : State) (h : s.phase = .joining ∨ s.phase = .pending)
    (n : Nat) (later : List Input) :
    run s (List.replicate n .force ++ later) = run s later := by
  have stutter : step s .force = (s, []) := by
    rcases s with ⟨phase, payload⟩
    rcases h with h | h <;> simp only at h <;> subst phase <;> rfl
  induction n with
  | zero => rfl
  | succ n ih => simp only [List.replicate_succ, List.cons_append, run, stutter, List.nil_append, ih]

theorem stop_with_completion (later : List Input) :
    (run ⟨.pending, .owed⟩ (.stop :: later)).2 =
      ["v1/completed/0", "v1/stopped/0"] := by
  have closed : run ⟨.closed, .complete⟩ later = (⟨.closed, .complete⟩, []) := by
    induction later with
    | nil => rfl
    | cons i rest ih => simp [run, step, ih]
  simp [run, step, settle, message, closed]
  decide

private def describe : Input → String
  | .ack => "ack" | .tick => "tick" | .finish => "finish"
  | .force => "force" | .stop => "stop"

private def legal (s : State) : List Input :=
  let finish := if s.payload == .fetching then [Input.finish] else []
  match s.phase with
  | .joining => [.ack, .force] ++ finish
  | .pending => [.ack, .force, .stop] ++ finish
  | .cooling _ | .ready => [.tick, .force, .stop] ++ finish
  | .closed => []

private def explore (profile : String) (inputs : List Input) (depth : Nat) :
    List (String × String) :=
  let (s, sent) := run {} inputs
  let trace := String.intercalate " " (profile :: inputs.map describe)
  let row := (trace, String.intercalate " " (message {} "started" :: sent))
  row :: match depth with
  | 0 => []
  | n + 1 => (legal s).flatMap fun event => explore profile (inputs ++ [event]) n

private def publicProfiles := ["public", "outbound", "hybrid", "hybrid2"]

/-- A pending wire greeting claims the expected identity but is not active.
    Settling it transfers membership to the active peer or releases the ID. -/
private def members : List (String × String) :=
  publicProfiles.flatMap fun profile =>
    ["tcp", "utp", "claim", "connected", "gone"].map fun stage =>
      let present := stage != "gone"
      let active := present && stage != "claim"
      (s!"members {profile} {stage}", s!"{present}/{active}/{stage == "claim"}")

def cases : List (String × String) :=
  (publicProfiles.flatMap fun profile => explore profile [] (if profile == "public" then 6 else 3)) ++
  (["off", "private", "filtered", "bound", "proxy", "forced", "v2"].map (·, "-")) ++ members

end Swarm.WebTorrent
