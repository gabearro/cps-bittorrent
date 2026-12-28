import Std

/-! Availability of metadata and file payload are different promises.
    A peer with an upload grant can ask for either while a magnet resolves.
    The local node can explicitly decline even without a file layout. -/
namespace Swarm.Bootstrap

inductive Request where
  | metadata | data (piece : Nat)
  deriving DecidableEq

inductive Response where
  | serve | reject | quiet
  deriving DecidableEq

structure Offer where
  resolved : Bool
  readable : List Nat

def reply (fast : Bool) (atRequest : Offer) : Request → Response
  | .metadata => if atRequest.resolved then .serve else .reject
  | .data n =>
    if atRequest.resolved && atRequest.readable.contains n then .serve
    else if fast then .reject else .quiet

theorem served_requires_verified (fast : Bool) (s : Offer) (i : Nat)
    (h : reply fast s (.data i) = .serve) : s.resolved = true ∧ i ∈ s.readable := by
  cases fast <;> simp [reply] at h <;> exact h

def explicitReplies (fast : Bool) (xs : List (Offer × Request)) :=
  (xs.map fun p => reply fast p.1 p.2).filter (· != .quiet)

/-- Arbitrary mixtures of metadata and Fast block requests all get a
    terminal response, including when no file data is available yet. -/
theorem one_reply (xs : List (Offer × Request)) :
    (explicitReplies true xs).length = xs.length := by
  induction xs with
  | nil => rfl
  | cons p xs ih =>
    have h : reply true p.1 p.2 ≠ .quiet := by
      cases p.2 <;> simp [reply] <;> split <;> decide
    simp [explicitReplies, h] at ih ⊢
    exact ih

private def token : Request → String
  | .metadata => "info"
  | .data n => "b" ++ toString n

private def result (fast : Bool) (s : Offer) (r : Request) : String :=
  match reply fast s r with
  | .serve => "+" ++ token r
  | .reject => "-" ++ token r
  | .quiet => "."

private def atCuts (fast : Bool) (verified : List Nat) (xs : List Request) :
    List (String × String) :=
  let mode := if fast then "fast" else "plain"
  let disk := match verified with
    | [] => "missing"
    | [_] => "first"
    | _ => "full"
  (List.range (xs.length + 1)).map fun n =>
    let before := xs.take n
    let after := xs.drop n
    let tokens := [mode, disk] ++ before.map token ++ ["ready"] ++ after.map token
    let responses := before.map (result fast ⟨false, []⟩) ++ after.map (result fast ⟨true, verified⟩)
    (String.intercalate " " tokens, String.intercalate " " responses)

def cases : List (String × String) :=
  let orders : List (List Request) :=
    [[.metadata], [.data 0], [.data 1], [.data 0, .data 1], [.data 1, .data 0],
     [.metadata, .data 0], [.data 0, .metadata], [.data 0, .metadata, .data 1],
     [.metadata, .data 0, .data 1], [.data 1, .metadata, .data 0],
     [.data 0, .data 1, .metadata]]
  [false, true].flatMap fun fast =>
    [[], [0], [0, 1]].flatMap fun verified => orders.flatMap (atCuts fast verified)

end Swarm.Bootstrap
