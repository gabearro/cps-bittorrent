import Std

/-! No racing, no deadlines, no bandwidth or disk pressure. A grant can
    serve the whole tiny file. Check the union of reachable work, leaving
    all choices of owner and ordering to the client. -/
namespace Swarm.Demand

inductive Event where
  | openGrant | closeGrant | allow (n : Nat) | have (n : Nat) | lose (n : Nat) | gone
  deriving DecidableEq

abbrev History := List Event

def offers (base : Nat) (events : History) (n : Nat) : Bool :=
  (events.reverse.findSome? fun e => match e with
    | .have i => if i == n then some true else none
    | .lose i => if i == n then some false else none
    | _ => none).getD (base.testBit n)

def grants (events : History) (n : Nat) : Bool :=
  events.any (fun e => match e with | .allow i => i == n | _ => false) ||
  (events.reverse.findSome? fun e => match e with
    | .openGrant => some true
    | .closeGrant => some false
    | _ => none).getD false

def canServe (base : Nat) (events : History) (n : Nat) : Bool :=
  if .gone ∈ events then false else offers base events n && grants events n

def work (peers : List (Nat × History)) (n : Nat) : Nat :=
  if peers.any fun p => canServe p.1 p.2 n then 1 else 0

theorem single_owner (peers : List (Nat × History)) (n : Nat) :
    work peers n ≤ 1 := by unfold work; split <;> decide

theorem no_idle_block (peers : List (Nat × History)) (n : Nat) :
    work peers n = 1 ↔ ∃ p ∈ peers, canServe p.1 p.2 n = true := by
  simp [work, List.any_eq_true]

theorem other_owner (base : Nat) (events : History) (others : List (Nat × History)) (n : Nat) :
    work ((base, events ++ [.gone]) :: others) n = work others n := by
  have closed : canServe base (events ++ [.gone]) n = false := by
    simp [canServe]
  unfold work
  rw [List.any_cons]
  dsimp only
  rw [closed, Bool.false_or]

theorem allowed_but_missing (base : Nat) (events : History) (n : Nat) :
    canServe base (events ++ [.lose n, .allow n]) n = false := by
  simp [canServe, offers]

def token : Event → String
  | .openGrant => "open" | .closeGrant => "choke" | .gone => "left"
  | .allow i => "fast" ++ toString i | .have i => "+" ++ toString i | .lose i => "-" ++ toString i

abbrev Tape := List (Bool × Event)

def scenario (wake : Bool) (a b : Nat) (xs : Tape) : String × String :=
  let peers := [(a, (xs.filter (·.1)).map Prod.snd), (b, (xs.filter (!·.1)).map Prod.snd)]
  let words := xs.map fun e => (if e.1 then "A" else "B") ++ token e.2
  let key := [if wake then "standby" else "run", toString a, toString b] ++ words
  let indices := List.range 3
  let counts := indices.map (fun i => toString (work peers i))
  let ready := peers.filter (fun p => indices.any (canServe p.1 p.2))
  let status := if counts.all (· == "0") then "idle" else "busy"
  (String.intercalate " " key, String.join counts ++ " " ++ status ++ " " ++ toString ready.length)

def cases : List (String × String) :=
  let a := (true, Event.openGrant)
  let b := (false, Event.openGrant)
  let plans : List Tape := [
    [], [a], [b], [a,b], [b,a], [a,a,b], [a,b,(true,.closeGrant)],
    [a,b,(true,.closeGrant),a], [a,b,(true,.gone)], [b,a,(false,.gone)],
    [a,b,(true,.lose 0)], [a,b,(true,.lose 1),(false,.lose 2)],
    [a,b,(true,.lose 1),(true,.have 1)], [a,(true,.have 2),b,(false,.have 1)],
    [(true,.allow 0)], [(true,.allow 1),(false,.allow 1)], [(true,.allow 0),(false,.allow 2)],
    [(true,.allow 1),(true,.have 1)], [(true,.allow 0),(true,.lose 0),b],
    [(true,.allow 0),b,(false,.closeGrant)], [a,(false,.allow 2),(true,.gone)],
    [(true,.allow 0),(true,.allow 2),(false,.allow 1),a,b]]
  [false,true].flatMap fun wake =>
    (List.range 8).flatMap fun a =>
      (List.range 8).flatMap fun b => plans.map (scenario wake a b)

end Swarm.Demand
