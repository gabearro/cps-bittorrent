import Std

/-!
A piece is a list of obligations on file bytes. A certificate describes the
contents witnessed at one observation, whether or not a checkpoint exists
on disk. Only bytes in the manifest matter, including at a file boundary.
-/
namespace Swarm.Resume

structure Cell where
  file : Nat
  offset : Nat
  value : Char

abbrev Piece := List Cell
abbrev Disk := List (Option (List Char))

def readCell (d : Disk) (c : Cell) : Option Char :=
  d[c.file]?.join.bind fun bytes => bytes[c.offset]?

def present (d : Disk) (p : Piece) : Bool :=
  p.all fun c => readCell d c == some c.value

def sameFiles (old fresh : Disk) (p : Piece) : Bool :=
  p.all fun c => old[c.file]? == fresh[c.file]?

structure Snapshot where
  files : Disk
  verified : Piece → Bool

def scan (previous : Option Snapshot) (d : Disk) : Snapshot :=
  ⟨d, fun p =>
    match previous with
    | some s => if sameFiles s.files d p then s.verified p else present d p
    | none => present d p⟩

def Sound (previous : Option Snapshot) : Prop :=
  ∀ s, previous = some s → ∀ p, s.verified p = present s.files p

theorem sameFiles_preserves (a b : Disk) (p : Piece) (eq : sameFiles a b p = true) :
    present a p = present b p := by
  have agree (c : Cell) (hc : c ∈ p) : readCell a c = readCell b c := by
    have h : a[c.file]? = b[c.file]? := eq_of_beq (List.all_eq_true.mp eq c hc)
    simp only [readCell, h]
  apply Bool.eq_iff_iff.mpr
  simp only [present, List.all_eq_true]
  exact ⟨fun h c hc => by rw [← agree c hc]; exact h c hc,
         fun h c hc => by rw [agree c hc]; exact h c hc⟩

theorem scan_exact (previous : Option Snapshot) (ok : Sound previous) (d : Disk) (p : Piece) :
    (scan previous d).verified p = present d p := by
  cases previous with
  | none => rfl
  | some s =>
    simp only [scan]
    split
    · exact (ok s rfl p).trans (sameFiles_preserves _ _ _ ‹_›)
    · rfl

/-- Each observation may contain any edits since the preceding one.
    A lost, damaged or interrupted checkpoint erases the hint. -/
def revisit (previous : Option Snapshot) (observation : Option Disk) : Option Snapshot :=
  observation.map (scan previous)

theorem history_sound (log : List (Option Disk)) (initial : Option Snapshot) (ok : Sound initial) :
    Sound (log.foldl revisit initial) := by
  induction log generalizing initial with
  | nil => exact ok
  | cons entry rest ih =>
    apply ih
    intro s h p
    cases entry with
    | none => cases h
    | some d =>
      change some (scan initial d) = some s at h
      cases h
      exact scan_exact _ ok _ _

/-- A completion claim must have one witness for *all* its bytes, even if
    every earlier restart was partial and different pieces changed each time. -/
theorem completion_witness (log : List (Option Disk)) (during : List Disk)
    (ps : List Piece) (d : Disk) (hd : d ∈ during)
    (reported : ps.all (scan (log.foldl revisit none) d).verified = true) :
    ∃ witness ∈ during, ∀ p ∈ ps, ∀ c ∈ p, readCell witness c = some c.value := by
  refine ⟨d, hd, ?_⟩
  intro p hp c hc
  have valid := List.all_eq_true.mp reported p hp
  rw [scan_exact _ (history_sound log none (by intro s h; cases h))] at valid
  exact eq_of_beq (List.all_eq_true.mp valid c hc)

/- Tiny v1 layouts. Each ASCII character stands for one byte, with underscore
   denoting a zero-filled byte. Offsets restart at each file, pieces do not. -/
structure Layout where
  width : Nat
  files : List String

def Layout.pieces (t : Layout) : List Piece :=
  let bytes := (t.files.mapIdx fun i f =>
    f.toList.mapIdx fun j c => Cell.mk i j c).flatten
  (List.range ((bytes.length + t.width - 1) / t.width)).map fun i =>
    (bytes.drop (i * t.width)).take t.width

def encodeFile (bytes : List Char) : String :=
  if bytes.isEmpty then "~" else String.ofList bytes

structure Edit where
  file : Nat
  data : Option String
  replace : Bool := false

def Edit.apply (e : Edit) (d : Disk) : Disk :=
  d.set e.file (e.data.map String.toList)

def Edit.label (e : Edit) : String :=
  (if e.replace then "!" else "") ++ toString e.file ++ "=" ++
    ((e.data.map fun s => encodeFile s.toList).getD "-")

inductive ScanKind where
  | start | cold | check
  deriving BEq

inductive Timing where
  | stable
  | cancel (after : Nat)
  | edit (after : Nat) (changes : List Edit)

inductive Event where
  | edit (change : Edit)
  | examine (kind : ScanKind) (timing : Timing)
  | stop (clean : Bool)
  | lose (damaged : Bool)
  | commit (piece : Nat)

def Event.label : Event → String
  | .edit e => e.label
  | .stop clean => if clean then "stop" else "drop"
  | .lose damaged => if damaged then "damage" else "forget"
  | .commit i => "piece" ++ toString i
  | .examine kind timing =>
    let name := match kind with
      | .start => "start"
      | .cold => "cold"
      | .check => "check"
    name ++ match timing with
    | .stable => ""
    | .cancel n => "@" ++ toString n ++ ":cancel"
    | .edit n edits => "@" ++ toString n ++ ":" ++ String.intercalate "," (edits.map Edit.label)

def writeCell (d : Disk) (c : Cell) : Disk :=
  let old := d[c.file]?.join.getD []
  let sized := old ++ List.replicate (c.offset + 1 - old.length) '_'
  d.set c.file (some (sized.set c.offset c.value))

def prepare (t : Layout) (d : Disk) (opening : Bool) : Disk :=
  t.files.mapIdx fun i f =>
    d[i]?.join.or (if opening || f.isEmpty then some (List.replicate f.length '_') else none)

/-- During a non-atomic update even the intermediate files are allowed as
    witnesses. A retry or refusal is legal. False completion is observable
    without choosing an order for the scanner. -/
def versions (d : Disk) (edits : List Edit) : List Disk :=
  d :: match edits with
    | [] => []
    | e :: es => versions (e.apply d) es

def couldComplete (ps : List Piece) (d : Disk) (edits : List Edit) : Bool :=
  (versions d edits).any fun files => ps.all (present files)

theorem no_false_completion (log : List (Option Disk)) (ps : List Piece)
    (d : Disk) (edits : List Edit) (never : couldComplete ps d edits = false)
    (view : Disk) (h : view ∈ versions d edits) :
    ps.all (scan (log.foldl revisit none) view).verified = false := by
  apply Bool.eq_false_iff.mpr
  intro claimed
  obtain ⟨w, hw, valid⟩ := completion_witness log _ ps view h claimed
  have yes : couldComplete ps d edits = true := by
    refine List.any_eq_true.mpr ⟨w, hw, List.all_eq_true.mpr ?_⟩
    intro p hp
    exact List.all_eq_true.mpr fun c hc => beq_iff_eq.mpr (valid p hp c hc)
  simp [never] at yes

structure Session where
  disk : Disk
  running : Bool := false
  last : Option Snapshot := none
  observation : String := ""

/-- Stable observations include actual file contents so a correct piece
    count cannot conceal a rewritten or truncated pre-existing file. -/
def observed (t : Layout) (s : Snapshot) : String :=
  let bits := String.ofList (t.pieces.map fun p => if s.verified p then '1' else '0')
  let left := ((t.pieces.filter fun p => !s.verified p).map List.length).sum
  let files := s.files.map fun f => (f.map encodeFile).getD "-"
  "bits=" ++ bits ++ ",left=" ++ toString left ++ ",complete=" ++
    toString (t.pieces.all s.verified) ++ ",disk=" ++ String.intercalate "+" files

def advance (t : Layout) (s : Session) (event : Event) : Option Session := do
  match event with
  | .edit e =>
    guard (e.file < t.files.length)
    return { s with disk := e.apply s.disk, observation := "" }
  | .stop clean =>
    guard s.running
    return { disk := s.disk, last := if clean then s.last else none }
  | .lose _ =>
    guard (!s.running && s.last.isSome)
    return { disk := s.disk }
  | .commit i =>
    let p ← t.pieces[i]?
    let previous ← s.last
    -- Sequential, fully verified writes with no intervening user edit.
    guard (s.running && previous.files == s.disk && !previous.verified p)
    let d := p.foldl writeCell s.disk
    let now := scan s.last d
    return ⟨d, true, some now, observed t now⟩
  | .examine kind timing =>
    guard (s.running == (kind == .check))
    let d := prepare t s.disk (!s.running)
    match timing with
    | .stable =>
      let now := scan (if kind == .start then s.last else none) d
      return ⟨d, true, some now, observed t now⟩
    | .cancel n =>
      guard (0 < n && n < t.pieces.length)
      return { disk := d, observation := "aborted" }
    | .edit n changes =>
      guard (0 < n && n < t.pieces.length && !changes.isEmpty)
      let possible := couldComplete t.pieces d changes
      -- Only ask the yes/no question when every legitimate observation agrees.
      guard (!possible)
      -- The next clean restart must work even when this scan was refused.
      return { disk := changes.foldl (fun ds e => e.apply ds) d, running := true,
               observation := "complete=" ++ toString possible }

def exampleOf (t : Layout) (events : List Event) : Option (String × String) := do
  let initial : Session := { disk := t.files.map fun _ => none }
  let final ← events.foldlM (advance t) initial
  guard (!final.observation.isEmpty)
  let files := String.intercalate "+" (t.files.map fun f => encodeFile f.toList)
  return (toString t.width ++ ":" ++ files ++ " " ++
    String.intercalate " " (events.map Event.label), final.observation)

private def start := Event.examine .start .stable
private def cold := Event.examine .cold .stable
private def check := Event.examine .check .stable
private def stop := Event.stop true
private def cancel (kind : ScanKind) := Event.examine kind (.cancel 1)

private def populate (t : Layout) : List Event :=
  t.files.mapIdx fun i f => .edit ⟨i, some f, false⟩

private def fileCases (t : Layout) : List (List Event) :=
  let initial := populate t
  let ordinary :=
    [[cold], [start], [start, check], [start, stop, start], [start, stop, start, check],
     [start, .stop false, start], [start, stop, .lose true, start],
     [start, stop, .lose false, start], [start, stop, cancel .start],
     [start, stop, cancel .start, start], [start, cancel .check, start]]
  let changes := (t.files.mapIdx fun i f =>
    let wrong := String.ofList (List.replicate f.length 'x')
    let edits : List Edit := [⟨i, none, false⟩, ⟨i, some (f ++ "extra"), false⟩,
      ⟨i, some wrong, false⟩, ⟨i, some wrong, true⟩,
      ⟨i, some (String.ofList (f.toList.dropLast)), false⟩]
    edits.flatMap fun e =>
      let modify := Event.edit e
      [[start, modify, check], [start, modify, stop, start], [start, stop, modify, start],
       [start, stop, modify, start, stop, start],
       [start, stop, modify, start, .edit ⟨i, some f, true⟩, check]]).flatten
  (ordinary ++ changes).map (initial ++ ·)

private def downloadCases (t : Layout) : List (List Event) :=
  let indices := List.range t.pieces.length
  (List.range (2 ^ indices.length)).flatMap fun mask =>
    let writes := ((indices.filter fun i => mask.testBit i).reverse.map Event.commit)
    let run := [start] ++ writes
    [run, run ++ [stop, start], run ++ [.stop false, start], run ++ [stop, start, check]]

private def changingCases (t : Layout) : List (List Event) :=
  let size := t.files.length
  let bad := String.ofList (List.replicate t.width 'x')
  (List.range size).flatMap fun i =>
    (List.range size).flatMap fun j =>
      if i == j then [] else
      let before := t.files.set j bad
      let initial := populate { t with files := before }
      let replaced := before.mapIdx fun k f => Event.edit ⟨k, some f, true⟩
      let touched := [Event.edit ⟨i, before[i]?, true⟩, Event.edit ⟨j, before[j]?, true⟩]
      let changes : List Edit := [⟨i, some bad, false⟩, ⟨j, t.files[j]?, false⟩]
      (List.range (size - 1)).flatMap fun k =>
        let atGap := Timing.edit (k + 1) changes
        let opening := Event.examine .start atGap
        let force := Event.examine .check atGap
        let mixed := if size > 2 then [[start, stop] ++ touched ++ [opening]] else []
        let trials := [[opening], [.examine .cold atGap], [start, force],
          [start, stop, opening], [start, stop] ++ replaced ++ [opening]] ++ mixed
        trials.flatMap fun trial =>
          let run := initial ++ trial
          [run, run ++ [stop, start]]

def cases : List (String × String) :=
  let layouts : List Layout :=
    [⟨4, ["abcd", "efgh"]⟩, ⟨4, ["ab", "cdef", "ghi"]⟩,
     ⟨3, ["a", "", "bcde", "fg"]⟩, ⟨1, ["abcdefghi"]⟩, ⟨4, ["____", "efgh", "__"]⟩]
  let ordinary := layouts.flatMap fun t =>
    let downloads := if t.pieces.length ≤ 3 then downloadCases t else []
    (fileCases t ++ downloads).filterMap (exampleOf t)
  let changing := [Layout.mk 1 ["a", "b"], Layout.mk 4 ["abcd", "efgh", "ijkl"]].flatMap fun t =>
    (changingCases t).filterMap (exampleOf t)
  (ordinary ++ changing).eraseDups

end Swarm.Resume
