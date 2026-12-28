import Std

/-!
Physical mirrors and piece scripts may partition the same work differently.
A logical place is either already occupied by a peer's byte or needs one byte
from the origin. A held byte must survive assembly, even when its value is
different from the expected payload. Synthetic alignment is omitted entirely.
-/
namespace Swarm.WebSeeds

inductive Place where
  | fetch (expected : Char)
  | held (existing : Char)

def gather (plan : List Place) : List Char :=
  plan.filterMap fun place => match place with
    | .fetch byte => some byte
    | .held _ => none

def filled (plan : List Place) : List Char :=
  plan.map fun place => match place with
    | .fetch byte | .held byte => byte

/-- Assembly only gets the response bytes and the occupied positions.
    It has no access to the expected values of missing positions. -/
def occupancy (plan : List Place) : List (Option Char) :=
  plan.map fun place => match place with
    | .fetch _ => none
    | .held byte => some byte

def assemble : List (Option Char) → List Char → Option (List Char)
  | [], [] => some []
  | [], _ :: _ => none
  | some old :: rest, body => (assemble rest body).map (old :: ·)
  | none :: _, [] => none
  | none :: rest, byte :: body => (assemble rest body).map (byte :: ·)

/-- Correct assembly needs exactly the missing bytes in position order.
    Extra bytes, short responses and changes to a supplied byte cannot work. -/
theorem exact_reconstruction (plan : List Place) (body : List Char) :
    assemble (occupancy plan) body = some (filled plan) ↔ body = gather plan := by
  induction plan generalizing body with
  | nil => cases body <;> simp [assemble, occupancy, gather, filled]
  | cons p tail ih =>
    unfold occupancy gather filled at *
    cases p with
    | held old => simp [assemble, ih]
    | fetch expected =>
      cases body <;> simp [assemble, ih]
      exact and_comm

/-- Splitting at any number of file, block or response boundaries preserves
    the exact criterion, including empty groups and disjoint missing spans. -/
theorem partitioned_reconstruction (groups : List (List Place)) (body : List Char) :
    assemble (occupancy groups.flatten) body = some (filled groups.flatten) ↔
      body = (groups.map gather).flatten := by
  rw [exact_reconstruction]
  have partition : gather groups.flatten = (groups.map gather).flatten := by
    induction groups with
    | nil => rfl
    | cons h t ih =>
      unfold gather at *
      simp [ih]
  rw [partition]

structure Layout where
  width : Nat
  files : List String
  directory : Bool := false

def Layout.wire (t : Layout) : List Char :=
  t.files.flatMap String.toList

def Layout.payload (t : Layout) (piece : Nat) : List Char :=
  ((t.wire.drop (piece * t.width)).take t.width).filter (· != '_')

def Layout.label (t : Layout) : String :=
  let names := t.files.map fun s => if s.isEmpty then "~" else s
  (if t.directory && t.files.length == 1 then "+" else "") ++ String.intercalate "+" names

/-- The order and grouping of separate HTTP requests are free. The observer
    checks the multiset of requested symbols and the resulting destination. -/
def row (t : Layout) (piece : Nat) (origin : String)
    (blocks : Option Nat := none) (budget : Nat := 0) : String × String :=
  let payload := t.payload piece
  let plan := payload.mapIdx fun i c =>
    if blocks.all (fun m => m.testBit i) then Place.fetch c else Place.held '.'
  let mask := if blocks.isNone then "bytes" else String.ofList
    ((occupancy plan).map fun past => if past.isSome then '0' else '1')
  let trace := String.intercalate " " [origin, toString t.width, t.label, toString piece,
    mask, toString budget]
  let asked := String.ofList (gather plan).mergeSort
  (trace, "asked=" ++ asked ++ ",piece=" ++ String.ofList (filled plan))

private def ordinary (t : Layout) : List (String × String) :=
  let pieces := List.range ((t.wire.length + t.width - 1) / t.width)
  let direct := if t.files.length == 1 && !t.directory then ["19 /download.bin"] else []
  pieces.flatMap fun p =>
    (["17 /seed", "19 /pub/", "19full /pub/?tag=a%2Bb#section"] ++ direct).map fun origin =>
      row t p origin

private def partialPiece (t : Layout) (piece : Nat) : List (String × String) :=
  -- The empty mask offers no work and would never be scheduled.
  let masks := List.range (2 ^ (t.payload piece).length - 1)
  masks.flatMap fun i =>
    [0, 1, 2].flatMap fun budget =>
      ["17 /seed?tag=x", "19 /pub/", "19full /pub/"].map fun origin =>
        row t piece origin (some (i + 1)) budget

def cases : List (String × String) :=
  let layouts : List Layout :=
    [⟨4, ["abcdefg"], false⟩, ⟨4, ["abcdefg"], true⟩,
     ⟨3, ["a", "bcde", "f", "gh"], true⟩, ⟨4, ["a", "b", "c", "d", "efg"], true⟩,
     ⟨4, ["ab", "", "cd", "efg", ""], true⟩, ⟨4, ["abc_"], true⟩,
     ⟨4, ["a", "bc_", "defg"], true⟩, ⟨4, ["ab__", "cde_", "f"], true⟩]
  let split : Layout := ⟨4, ["ab", "cdef", "gh"], true⟩
  let padded : Layout := ⟨4, ["ab__", "c", "de_"], true⟩
  let urls := ["/seed", "/seed?", "/seed?tag=demo", "/seed?tag=demo&",
    "/seed?tag=demo%3F", "/seed?tag=demo?", "/seed?tag=demo?#section",
    "/seed?tag=demo?next"]
  let scripts := urls.flatMap fun url =>
    [row split 1 ("17 " ++ url), row split 1 ("17 " ++ url) (some 5) 1]
  layouts.flatMap ordinary ++ partialPiece split 1 ++ partialPiece padded 1 ++ scripts

end Swarm.WebSeeds
