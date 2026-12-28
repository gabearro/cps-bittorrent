import Std

/-! A v1 torrent is a tape of file labels, cut into fixed-size pieces.
A cell stands for 4096 equal-status bytes in the small executable fixtures.
The accounting and promotion lemmas apply to arbitrary lists of pieces.
-/

namespace Swarm.Selection

inductive Priority where
  | skip | normal | high | sequential
  deriving BEq, Repr

open Priority

def Priority.code : Priority → Char
  | skip => 'x'
  | normal => 'n'
  | high => 'h'
  | sequential => 's'

abbrev Choices := List Priority

inductive Location where
  | absent | payload | fragment
  deriving BEq

structure Cell where
  file : Nat
  location : Location := .absent

structure Piece where
  cells : List Cell
  verified : Bool := false

structure State where
  choices : Choices
  pieces : List Piece
  withdrawn : List Nat := []

def initial (sizes : List Nat) (choices : Choices) : State :=
  let tape := (sizes.mapIdx fun i n => List.replicate n ({file := i} : Cell)).flatten
  let pieces := (List.range ((tape.length + 3) / 4)).map fun i =>
    {cells := (tape.drop (4 * i)).take 4 : Piece}
  {choices, pieces}

def selected (cs : Choices) (i : Nat) : Bool := cs.getD i skip != skip

/-- Order a shared piece by its strongest use. Zero-length files have no cells. -/
def rank (cs : Choices) (p : Piece) : Priority :=
  [sequential, high, normal].find? (fun k => p.cells.any (fun c => cs[c.file]? == some k))
    |>.getD skip

def wanted (cs : Choices) (p : Piece) : Bool := p.cells.any fun c => selected cs c.file
def missing (p : Piece) : Bool := !p.verified
def needs (cs : Choices) (p : Piece) : Bool := wanted cs p && missing p

def bytes (pred : Piece → Bool) : List Piece → Nat
  | [] => 0
  | p :: ps => (if pred p then 4096 * p.cells.length else 0) + bytes pred ps

/-- No double-charging even if arbitrarily many requested files share a piece.
A partial download's debt is bounded by the debt of the whole torrent. -/
theorem accounting (cs : Choices) (ps : List Piece) :
    bytes (needs cs) ps + bytes (fun p => wanted cs p && p.verified) ps = bytes (wanted cs) ps ∧
    bytes (needs cs) ps ≤ bytes missing ps := by
  induction ps with
  | nil => simp [bytes]
  | cons p ps ih =>
    cases a : wanted cs p <;> cases b : p.verified <;>
      simp only [bytes, needs, missing, a, b, Bool.not_true, Bool.not_false, Bool.and_true,
        Bool.and_false, Bool.false_eq_true, ite_true, ite_false] at * <;>
      omega

def stored (cs : Choices) (c : Cell) : Cell :=
  {c with location := if selected cs c.file then .payload else .fragment}

def present (p : Piece) : Bool := p.cells.all fun c => c.location != .absent

/-- Recheck the entire piece before copying any fragment into an ordinary file. -/
def checked (cs : Choices) (p : Piece) : Piece :=
  if present p then
    ⟨p.cells.map (fun c => if selected cs c.file then stored cs c else c), true⟩
  else {p with verified := false}

def promote (old next : Choices) (p : Piece) : Piece :=
  if p.verified && p.cells.any (fun c => selected next c.file && !selected old c.file)
    then checked next p else p

def choose (s : State) (cs : Choices) : State :=
  {s with choices := cs, pieces := s.pieces.map (promote s.choices cs)}

private theorem promotionBound (a b : Choices) (ps : List Piece) :
    bytes Piece.verified (ps.map (promote a b)) ≤ bytes Piece.verified ps := by
  induction ps with
  | nil => simp [bytes]
  | cons p ps ih =>
    simp only [List.map_cons, bytes]
    apply Nat.add_le_add _ ih
    cases hv : p.verified <;> cases hp : present p <;>
      simp [promote, checked, hv, hp] <;> split <;> simp

/-- No history of priority edits can turn unverified data into seed credit,
even after repeated promotion and deselection of overlapping files. -/
theorem editHistoryBound (s : State) (edits : List Choices) :
    bytes Piece.verified (edits.foldl choose s).pieces ≤ bytes Piece.verified s.pieces := by
  induction edits generalizing s with
  | nil => exact Nat.le_refl _
  | cons cs edits ih =>
    exact Nat.le_trans (ih (choose s cs)) (promotionBound s.choices cs s.pieces)

def editPiece (s : Choices × Piece) (next : Choices) : Choices × Piece :=
  (next, promote s.1 next s.2)

/-- Once a newly requested file exposes missing bytes, no subsequent sequence
of priority changes can make that particular piece eligible for a HAVE. -/
theorem withdrawalPersists (old next : Choices) (p : Piece) (edits : List Choices)
    (affected : p.cells.any (fun c => selected next c.file && !selected old c.file) = true)
    (lost : present p = false) :
    (edits.foldl editPiece (next, promote old next p)).2.verified = false := by
  have revoked : (promote old next p).verified = false := by
    cases h : p.verified <;> simp [promote, h, affected, checked, lost]
  generalize he : promote old next p = q at *
  clear he affected lost
  induction edits generalizing next q with
  | nil => exact revoked
  | cons cs edits ih =>
    apply ih
    simp [promote, revoked]

inductive Event where
  | get (piece : Nat)
  | bad (piece : Nat)
  | set (file : Nat) (priority : Priority)
  | all (choices : Choices)
  | loss (file : Nat)
  | withdraw (piece : Nat)
  | check
  | tick

/-- Disk loss is discovered by a check or a promotion. Losing the ordinary
file leaves any independently cached boundary fragments intact. -/
def lose (i : Nat) (c : Cell) : Cell :=
  if c.file == i && c.location == .payload then {c with location := .absent} else c

def step (s : State) (event : Event) : Option State := do
  match event with
  | .get i | .bad i =>
    let p ← s.pieces[i]?
    guard (needs s.choices p && !s.withdrawn.contains i)
    if let .bad .. := event then return s
    let received : Piece := ⟨p.cells.map (stored s.choices), true⟩
    return {s with pieces := s.pieces.set i received}
  | .set i k =>
    guard (i < s.choices.length)
    return choose s (s.choices.set i k)
  | .all cs =>
    guard (cs.length == s.choices.length)
    return choose s cs
  | .loss i =>
    guard (!selected s.choices i)
    guard (s.pieces.any fun p => p.cells.any fun c => c.file == i && c.location == .payload)
    return {s with pieces := s.pieces.map fun p => {p with cells := p.cells.map (lose i)}}
  | .withdraw i =>
    guard (i < s.pieces.length && !s.withdrawn.contains i)
    return {s with withdrawn := i :: s.withdrawn}
  | .check => return {s with pieces := s.pieces.map (checked s.choices)}
  | .tick => return s

def bit (b : Bool) : Char := if b then '1' else '0'

def codes (cs : Choices) : String := String.ofList (cs.map Priority.code)

def Event.code : Event → String
  | .get i => s!"get{i}"
  | .bad i => s!"bad{i}"
  | .set i k => s!"f{i}{k.code}"
  | .all cs => "all=" ++ codes cs
  | .loss i => s!"loss{i}"
  | .withdraw i => s!"withdraw{i}"
  | .check => "check"
  | .tick => "tick"

/-- A final progress tick is implicit. On the fixture's uncongested,
non-super-seeding connection the remote view must then agree with the
verified inventory. Earlier sends may be immediate, batched or coalesced. -/
def observe (s : State) : String :=
  let ps := s.pieces
  let cs := s.choices
  let total := bytes (wanted cs) ps
  let need := bytes (needs cs) ps
  let ranks := codes (ps.map (rank cs))
  let requests := ps.mapIdx fun i p => needs cs p && !s.withdrawn.contains i
  let asks := String.ofList (requests.map bit)
  let inventory := String.ofList (ps.map fun p => bit p.verified)
  let tape := ps.flatMap Piece.cells
  let files := String.ofList (cs.mapIdx fun i _ =>
    let cells := tape.filter (fun c => c.file == i)
    if cells.isEmpty then '-' else bit (cells.all (fun c => c.location == .payload)))
  s!"rank={ranks} wanted={total} need={need} done={bit (total > 0 && need == 0)}" ++
    s!" left={bytes missing ps} seed={bit (ps.all Piece.verified)}" ++
    s!" asks={asks} interested={bit (requests.any id)} files={files} local={inventory} peer={inventory}"

def prefixes (sizes : List Nat) (cs : Choices) (events : List Event) : List (String × String) :=
  let layout := String.intercalate "," (sizes.map toString)
  (List.range (events.length + 1)).filterMap fun n => do
    let path := events.take n
    let s ← path.foldlM step (initial sizes cs)
    return (String.intercalate " " (layout :: codes cs :: path.map Event.code), observe s)

private def pairCases (sizes : List Nat) : List (String × String) :=
  let full : List (List Event) := [
    [.get 0, .set 0 skip, .loss 0, .set 0 normal, .get 0, .check],
    [.get 0, .set 0 skip, .loss 0, .set 0 normal, .withdraw 0, .get 1],
    [.get 0, .set 0 skip, .loss 0, .set 0 normal, .tick, .check],
    [.get 0, .withdraw 0, .set 0 skip, .loss 0, .set 0 normal, .get 1],
    [.get 0, .tick, .set 0 skip, .loss 0, .set 0 high],
    [.get 0, .set 0 skip, .loss 0, .check, .set 0 normal],
    [.get 0, .set 0 skip, .loss 0, .all [sequential, high], .get 0],
    [.get 0, .get 1, .set 0 skip, .loss 0, .set 0 normal, .get 0],
    [.get 1, .get 0, .set 1 skip, .loss 1, .all [high, normal], .get 1],
    [.bad 0, .get 0, .all [skip, skip], .all [normal, skip], .check],
    [.all [high, sequential], .set 1 skip, .get 0, .set 1 normal, .check]]
  let partialPaths : List (List Event) := [
    [.get 0, .set 0 normal, .check, .set 1 skip, .loss 1, .set 1 high],
    [.get 1, .get 0, .all [high, skip], .check, .set 1 normal],
    [.set 1 skip, .set 0 sequential, .get 0, .all [normal, high], .check]]
  full.flatMap (prefixes sizes [normal, normal]) ++
    partialPaths.flatMap (prefixes sizes [skip, normal])

def cases : List (String × String) :=
  let pairs := [[4, 2], [3, 2], [5, 4], [2, 2], [1, 8], [8, 4]]
  let mixed := prefixes [4, 4, 4] [normal, normal, normal]
    [.get 1, .get 0, .set 1 skip, .loss 1, .set 1 normal, .tick, .get 2, .get 1]
  let empty := prefixes [1, 0, 1, 2, 5] [skip, sequential, high, normal, skip]
    [.get 0, .set 0 sequential, .set 3 skip, .all [skip, high, skip, skip, skip],
     .set 4 normal, .get 2, .get 1, .check]
  let runs := ((pairs.flatMap pairCases) ++ mixed ++ empty).eraseDups
  ["utp", "tcp"].flatMap fun transport =>
    runs.map fun (trace, answer) => (transport ++ " " ++ trace, answer)

end Swarm.Selection
