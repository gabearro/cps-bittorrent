import Std

/-! A connected source's contribution to swarm availability is its last
    statement about each piece, regardless of when we learned the file layout.
    Each peer is choked throughout. There is no payload in flight. -/
namespace Swarm.Inventory

inductive Report where
  | all | empty | edges | have (i : Nat) | lost (i : Nat) | left

def claim (i : Nat) : Report → Option Bool
  | .all => some true
  | .empty | .left => some false
  | .edges => some (i == 0 || i == 8)
  | .have n => if n == i then some true else none
  | .lost n => if n == i then some false else none

def present (xs : List Report) (i : Nat) : Bool :=
  ((xs.reverse.findSome? (claim i)).getD false)

theorem latest (xs : List Report) (r : Report) (i : Nat) :
    present (xs ++ [r]) i = (claim i r).getD (present xs i) := by
  cases h : claim i r <;> simp [present, h]

theorem withdrawal (xs : List Report) (i : Nat) :
    present (xs ++ [.lost i]) i = false := by
  simp [latest, claim]

def copies (peers : List (List Report)) (i : Nat) : Nat :=
  (peers.filter (fun xs => present xs i)).length

/-- At most one contribution per peer, independently of repeated reports. -/
theorem one_per_peer (peers : List (List Report)) (i : Nat) :
    copies peers i ≤ peers.length :=
  List.length_filter_le _ _

/-- A disconnected source cannot withdraw another source's copy. -/
theorem disconnect (xs : List Report) (others : List (List Report)) (i : Nat) :
    copies ((xs ++ [.left]) :: others) i = copies others i := by
  simp [copies, latest, claim]

private def token : Report → String
  | .all => "all" | .empty => "empty" | .edges => "edges" | .left => "left"
  | .have i => "+" ++ toString i
  | .lost i => "-" ++ toString i

private def profile (localCopy xs : List Report) : String :=
  let ids := List.range 9
  let known := ids.filter (present xs)
  let want := known.any fun i => !present localCopy i
  s!"{known.length}/{want}"

private def casesFor (localCopy : Report) (a b : List Report) : List (String × String) :=
  let counts := String.join ((List.range 9).map fun i => toString (copies [a, b] i))
  let observe := s!"{counts} {profile [localCopy] a} {profile [localCopy] b}"
  let first := a.map fun r => "A" ++ token r
  let second := b.map fun r => "B" ++ token r
  let events := first.take 1 ++ second ++ first.drop 1
  -- Receive the exact same announcements on either side of metadata install.
  (List.range (events.length + 1)).map fun n =>
    (String.intercalate " " ([token localCopy] ++ events.take n ++ ["ready"] ++ events.drop n),
      observe)

def cases : List (String × String) :=
  let histories : List (List Report) :=
    [[.empty], [.all], [.edges], [.have 0], [.have 8],
     [.empty, .have 8], [.have 0, .have 0], [.have 0, .lost 0],
     [.all, .lost 8], [.edges, .lost 0], [.edges, .lost 8, .lost 0],
     [.edges, .lost 8, .have 8], [.all, .lost 7, .have 7],
     [.have 0, .have 7, .lost 0], [.empty, .have 0, .have 8, .lost 0],
     [.edges, .have 7, .lost 0, .lost 8], [.have 8, .lost 8, .have 8]]
  let others : List (List Report) :=
    [[.all], [.edges], [.empty], [.have 7], [.edges, .lost 8], [.all, .left]]
  [Report.empty, .edges, .all].flatMap fun ours =>
    others.flatMap fun b =>
      histories.flatMap fun a => casesFor ours a b ++ casesFor ours (a ++ [.left]) b

end Swarm.Inventory
