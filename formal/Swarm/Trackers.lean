import Std

namespace Swarm.Trackers

/- Each character denotes a distinct HTTP URL. A tier has exactly one member,
   so the order between tiers is meaningful without fixing a random shuffle. -/
def endpoints (legacy : Option Char) (tiers : List Char) : List Char :=
  if tiers.isEmpty then legacy.toList else tiers

/-- Try one private tracker at a time. A refusal permits the next attempt.
    A positive minimum suspends that URL for the rest of this instant, even
    across a forced new round. No time passes in these traces. -/
def attempts : List Char → List Bool → List Char → List Char
  | [], _, _ => []
  | url :: rest, replies, suspended =>
    if url ∈ suspended then attempts rest replies suspended
    else url :: match replies with
      | [] => []
      | hold :: more => attempts rest more (if hold then url :: suspended else suspended)

/-- The minimum belongs to the URL across any number of further attempts. -/
theorem suspension_persists (url : Char) (plan : List Char) (replies : List Bool)
    (suspended : List Char) (h : url ∈ suspended) :
    url ∉ attempts plan replies suspended := by
  induction plan generalizing replies suspended with
  | nil => simp [attempts]
  | cons head tail ih =>
    simp only [attempts]
    split
    · exact ih replies suspended h
    next free =>
      have ne : url ≠ head := by rintro rfl; exact free h
      cases replies with
      | nil => simp [ne]
      | cons hold more =>
        simp only [List.mem_cons, ne, false_or]
        apply ih
        split <;> simp [h]

private def names : List Char → String
  | [] => "-"
  | xs => String.ofList xs

private def refusals (rows : List Bool) : List String :=
  rows.map fun hold => if hold then "defer" else "refuse"

private def privateCases : List (String × String) := Id.run do
  let mut result := []
  for legacy in [none, some 'a', some 'b', some 'x'] do
    for list in ["", "a", "b", "ab", "ba", "abc"] do
      let plan := endpoints legacy list.toList
      let trace := ["private", names legacy.toList, names list.toList]
      for n in List.range (plan.length + 1) do
        let replies := List.replicate n false
        result := (String.intercalate " " (trace ++ refusals replies),
                   names (attempts plan replies [])) :: result
  -- After the last refusal, a manual retry goes to the current tracker
  -- first. Subsequent refusals permit another pass in the same tier order.
  for list in ["a", "ab", "abc"] do
    let plan := list.toList
    let retry := plan.reverse.take 1 ++ plan.dropLast
    for k in List.range (plan.length + 1) do
      let round₁ := (List.range plan.length).map (· == k)
      for n in List.range (if k + 1 == plan.length then 1 else 2) do
        let round₂ := List.replicate n false
        let trace := ["private", "a", list] ++ refusals round₁ ++ ["force"] ++ refusals round₂
        -- A force alone never changes the active private tracker. Only a
        -- new refusal can start failover past suspended alternatives.
        let next := if round₁.getLast? == some true then [] else retry
        let calls := attempts (plan ++ next) (round₁ ++ round₂) []
        result := (String.intercalate " " trace, names calls) :: result
  return result.reverse

/- Single accepted route. The transfer starts with four bytes missing or as
   an existing seed. Each reply grants a fresh identity and a 120 s period. -/
inductive Payload where
  | missing | owed | seed
  deriving DecidableEq

inductive Gate where
  | busy | waiting (minimum : Nat) (forced : Bool) | closed

structure State where
  payload : Payload
  gate : Gate := .busy
  identity : Nat := 0

inductive Input where
  | accept (minimum : Nat) | force | finish | stop

inductive Event where
  | started | update | completed | stopped
  deriving DecidableEq

structure Call where
  event : Event
  left : Nat
  identity : Nat

def call (s : State) (event : Event) : Call :=
  ⟨event, if s.payload == .missing then 4 else 0, s.identity⟩

/-- An accepted response or a local completion can make the single owed
    completion immediately deliverable. Only ordinary updates owe a minimum. -/
def flush (s : State) : State × List Call :=
  match s.payload, s.gate with
  | .owed, .waiting .. => ({ s with payload := .seed, gate := .busy }, [call s .completed])
  | _, _ => (s, [])

def step (s : State) (input : Input) : State × List Call :=
  match input, s.gate with
  | .accept m, .busy => flush { s with gate := .waiting m false, identity := s.identity + 1 }
  | .finish, .closed => (s, [])
  | .finish, _ =>
    if s.payload == .missing then flush { s with payload := .owed } else (s, [])
  | .force, .waiting 0 _ => ({ s with gate := .busy }, [call s .update])
  | .force, .waiting m _ => ({ s with gate := .waiting m true }, [])
  | .stop, .waiting .. => ({ s with gate := .closed }, [call s .stopped])
  | _, _ => (s, [])

def run (s : State) : List Input → State × List Call
  | [] => (s, [])
  | input :: rest =>
    let (next, sent) := step s input
    let (last, later) := run next rest
    (last, sent ++ later)

def completions (calls : List Call) : Nat := (calls.map Call.event).count .completed

def remaining (s : State) : Nat := if s.payload == .seed then 0 else 1

private theorem completion_step (s : State) (input : Input) :
    completions (step s input).2 + remaining (step s input).1 = remaining s := by
  rcases s with ⟨p, g, i⟩
  cases g with
  | waiting m f =>
    cases m <;> cases p <;> cases input <;> rfl
  | _ => cases p <;> cases input <;> rfl

/-- No sequence of forces, completions or replies can double report a
    completion. An initial seed has zero completion events to spend. -/
theorem completion_bound (s : State) (inputs : List Input) :
    completions (run s inputs).2 ≤ remaining s := by
  induction inputs generalizing s with
  | nil => simp [run, completions]
  | cons input rest ih =>
    have h := completion_step s input
    have tail := ih (step s input).1
    simp only [run, completions, List.map_append, List.count_append] at *
    omega

private def describe (msg : Call) : String :=
  let event := match msg.event with
    | .started => "started" | .update => "update"
    | .completed => "completed" | .stopped => "stopped"
  let tag := if msg.identity == 0 then "-" else toString msg.identity
  s!"{event}/{msg.left}/{tag}"

private def describeInput : Input → String
  | .accept m => toString m
  | .finish => "finish"
  | .force => "force"
  | .stop => "stop"

private def schedule (s : State) : String :=
  match s.gate with
  | .waiting m forced => " @" ++ toString (if forced then m else max 120 m)
  | _ => ""

private def legal (s : State) : List Input :=
  let finish := if s.payload == .missing then [Input.finish] else []
  match s.gate with
  | .busy => [.force, .accept 0, .accept 60, .accept 240] ++ finish
  | .waiting .. => [.force, .stop] ++ finish
  | .closed => []

private def explore (initial : State) (trace : String) (inputs : List Input) (depth : Nat) :
    List (String × String) :=
  let (s, sent) := run initial inputs
  let calls := call initial .started :: sent
  let row := (trace, String.intercalate " " (calls.map describe) ++ schedule s)
  row :: match depth with
  | 0 => []
  | d + 1 => (legal s).flatMap fun input =>
    explore initial (trace ++ " " ++ describeInput input) (inputs ++ [input]) d

private def lifecycleCases : List (String × String) :=
  [false, true].flatMap fun seed =>
    let s : State := { payload := if seed then .seed else .missing }
    explore s (if seed then "seed" else "download") [] 5

/- A scrape overlaps a later announce. Only the fields actually supplied
   by the later announce supersede the corresponding scrape measurements. -/
private abbrev Counts := Option Nat × Option Nat

private def showCounts (xs : Counts) : String :=
  let field := fun x : Option Nat => (x.map toString).getD "-"
  field xs.1 ++ "/" ++ field xs.2

private def overlapCases : List (String × String) := Id.run do
  let mut result := []
  let readings : List Counts := [(none, none), (some 0, none), (none, some 1), (some 2, some 3)]
  for old in readings do
    for reply in none :: readings.map some do
      let report := (reply.map showCounts).getD "refuse"
      let supplied := reply.getD (none, none)
      for scrape in [(0, 0), (5, 6)] do
        let trace := s!"overlap {showCounts old} {report} {scrape.1}/{scrape.2}"
        let fresh := s!"{supplied.1.getD scrape.1}/{supplied.2.getD scrape.2}"
        result := (trace, fresh) :: result
  return result.reverse

def cases : List (String × String) := privateCases ++ lifecycleCases ++ overlapCases

end Swarm.Trackers
