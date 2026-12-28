import Std

/-!
Selection reasserts trust in previously verified pieces touching newly
wanted files. Each such piece requires *all* its bytes, even in a neighbor
that stays skipped. The effective contents of a file can be backed by an
ordinary payload or by verified boundary fragments.
-/
namespace Swarm.Promotion

structure Cell where
  file : Nat
  offset : Nat
  value : Char

structure Piece where
  id : Nat
  cells : List Cell

abbrev Disk := List (List Char)
abbrev Reading := Nat → Cell → Option Char

def view (d : Disk) : Reading :=
  fun _ c => d[c.file]?.bind fun bytes => bytes[c.offset]?

def valid (p : Piece) (read : Reading) : Bool :=
  p.cells.all fun c => read p.id c == some c.value

def lost (work : List Piece) (read : Reading) : List Nat :=
  (work.filter fun p => !valid p read).map Piece.id

/-- Only cells of the rechecked pieces have to agree with one observation.
    Reads may be scheduled in any order and unrelated paths may change. -/
theorem scoped_stability (work : List Piece) (read other : Reading)
    (same : ∀ p ∈ work, ∀ c ∈ p.cells, read p.id c = other p.id c) :
    lost work read = lost work other := by
  have agreement (p : Piece) (hp : p ∈ work) : valid p read = valid p other := by
    apply Bool.eq_iff_iff.mpr
    simp only [valid, List.all_eq_true]
    exact ⟨fun h c hc => by rw [← same p hp c hc]; exact h c hc,
           fun h c hc => by rw [same p hp c hc]; exact h c hc⟩
  unfold lost
  congr 1
  exact List.filter_congr fun p hp => by rw [agreement p hp]

def possible (work : List Piece) (history : List Disk) : Bool :=
  history.any fun d => (lost work (view d)).isEmpty

theorem no_false_accept (work : List Piece) (read : Reading) (history : List Disk)
    (never : possible work history = false) (d : Disk) (hd : d ∈ history)
    (coherent : ∀ p ∈ work, ∀ c ∈ p.cells, read p.id c = view d p.id c) :
    lost work read ≠ [] := by
  rw [scoped_stability _ _ _ coherent]
  intro allValid
  have yes : possible work history = true :=
    List.any_eq_true.mpr ⟨d, hd, by simp [allValid]⟩
  simp [never] at yes

structure Layout where
  width : Nat
  files : List String
  old : String
  wanted : String
  parts : Bool := false

def Layout.promoted (t : Layout) (i : Nat) : Bool :=
  t.old.toList[i]? == some '0' && t.wanted.toList[i]? == some '1'

def Layout.pieces (t : Layout) : List Piece :=
  let bytes := (t.files.mapIdx fun i f =>
    f.toList.mapIdx fun j c => Cell.mk i j c).flatten
  (List.range ((bytes.length + t.width - 1) / t.width)).map fun i =>
    ⟨i, (bytes.drop (i * t.width)).take t.width⟩

def Layout.work (t : Layout) : List Piece :=
  t.pieces.filter fun p => p.cells.any fun c => t.promoted c.file

def Layout.label (t : Layout) : String :=
  toString t.width ++ ":" ++ String.intercalate "+" t.files ++
  (if t.parts then " parts " else " files ") ++ t.old ++ ">" ++ t.wanted ++ " "

structure Site where
  piece : Nat
  file : Nat
  original : String
  fragment : Bool

def Site.edit (s : Site) (data : String) (replace := false) : String :=
  (if replace then "!" else "") ++
  (if s.fragment then "p" ++ toString s.piece ++ "." else "") ++
  toString s.file ++ "=" ++ (if data.isEmpty then "-" else data)

/-- Only edit single-byte files with one unambiguous source throughout.
    A newly promoted fragment can move to a regular file, so leave that
    byte intact while exercising edits to either side of the boundary. -/
def Layout.sites (t : Layout) (pieces : List Piece) : List Site :=
  pieces.flatMap fun p => p.cells.filterMap fun c => do
    let original ← t.files[c.file]?
    guard (original.length == 1 && !(t.parts && t.promoted c.file))
    return ⟨p.id, c.file, original, t.parts && t.old.toList[c.file]? == some '0'⟩

def stable (t : Layout) : List (String × String) :=
  let d := t.files.map String.toList
  let answer := fun (edits : String) (disk : Disk) =>
    let missing := lost t.work (view disk)
    (t.label ++ edits, "lost=" ++
      (if missing.isEmpty then "-" else String.intercalate "," (missing.map toString)))
  let sites := t.sites t.pieces
  answer "-" d :: (sites.flatMap fun s =>
    let bad := d.set s.file ['x']
    [answer (s.edit "x") bad, answer (s.edit "") (d.set s.file [])] ++
    (sites.filterMap fun z => do
      guard (s.file < z.file)
      return answer (s.edit "x" ++ "," ++ z.edit "x") (bad.set z.file ['x'])))

def changing (t : Layout) : List (String × String) :=
  let d := t.files.map String.toList
  let work := t.work
  let sites := t.sites work
  sites.flatMap fun i => sites.flatMap fun j =>
    if i.piece == j.piece then [] else
    let first := d.set j.file ['x']
    let both := first.set i.file ['x']
    let final := both.set j.file j.original.toList
    let canKeep := possible work [first, both, final]
    -- Only compare when even the intermediate version cannot support a
    -- complete selection. Either refusal or loss of trust is then legal.
    if canKeep then [] else
    (List.range (work.length - 1)).flatMap fun gap =>
      [false, true].map fun replace =>
        (t.label ++ j.edit "x" ++ " @" ++ toString (gap + 1) ++ " " ++
          i.edit "x" replace ++ "," ++ j.edit j.original, "kept-all=" ++ toString canKeep)

def cases : List (String × String) :=
  let layouts : List Layout :=
    [⟨1, ["a", "b", "c"], "001", "111", false⟩,
     ⟨1, ["a", "b", "c", "d"], "0001", "1111", false⟩,
     ⟨2, ["a", "bc", "d"], "101", "111", false⟩,
     ⟨2, ["a", "bc", "d"], "101", "111", true⟩,
     ⟨2, ["a", "bc", "d", "e"], "1011", "1111", false⟩,
     ⟨2, ["a", "bcde", "f"], "101", "111", false⟩,
     ⟨3, ["a", "b", "c", "d", "e", "f"], "100100", "110110", true⟩,
     ⟨3, ["a", "b", "c", "d", "e", "f"], "001001", "111111", false⟩]
  (layouts.flatMap fun t => stable t ++ changing t).eraseDups

end Swarm.Promotion
