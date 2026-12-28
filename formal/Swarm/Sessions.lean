import Std

/-! Two independent one-piece files. A user's choice persists across clients.
The files can change on disk between checks, while the verified view changes
only through downloads, promotion checks or scans. One tracker may hold its
initial reply or a later update. The two event streams are independent. -/
namespace Swarm.Sessions

abbrev Pair (α : Type) := α × α
abbrev Bits := Pair Bool
abbrev Choice := Pair Char

def put {α} (p : Pair α) (second : Bool) (x : α) : Pair α :=
  if second then (p.1, x) else (x, p.2)

def full (p : Bits) : Bool := p.1 && p.2

def missing (p : Bits) (choice : Choice := ('n', 'n')) : Nat :=
  (if p.1 || choice.1 == 'x' then 0 else 16384) +
  (if p.2 || choice.2 == 'x' then 0 else 16384)

inductive Gate where
  | closed | initial | available | update
  deriving BEq

inductive Op where
  | start (delay : Bool) | stop (shutdown : Bool) | hold | ack
  | check | pick (choice : Choice) | get (second : Bool) | bad (second : Bool)
  | loss (second : Bool) | place (second : Bool) | block | free | clash
  deriving BEq

structure State where
  choice : Choice
  disk : Bits := (false, false)
  verified : Bits := (false, false)
  obstructed : Bool := false
  gate : Gate := .closed
  spent : Bool := true
  owed : Bool := false
  events : String := ""
  wire : List (Char × Nat) := []

def report (s : State) : State :=
  if s.owed then
    { s with spent := true, owed := false, wire := ('c', missing s.verified) :: s.wire }
  else s

/-- Only receiving data that finishes the whole payload earns a new completion.
    Rechecking a seed successfully keeps a pending report. Finding missing
    pieces withdraws it, including when promotion performs just a partial check. -/
def verify (s : State) (verified : Bits) (downloaded : Bool) : State :=
  let done := downloaded && !full s.verified && full verified
  { s with verified, owed := full verified && (s.owed || (done && !s.spent)),
           events := if done then s.events ++ "C" else s.events }

def promote (s : State) (c : Choice) : Bits :=
  let keep := fun (old new : Char) (verified disk : Bool) =>
    verified && (old != 'x' || new == 'x' || disk)
  (keep s.choice.1 c.1 s.verified.1 s.disk.1, keep s.choice.2 c.2 s.verified.2 s.disk.2)

def index (i : Bool) : String := if i then "1" else "0"

def step (s : State) : Op → State
  | .block => { s with obstructed := true }
  | .free => { s with obstructed := false }
  | .clash => { s with events := s.events ++ "!ES" }
  | .start delay =>
    if s.obstructed then
      { s with gate := .closed, verified := (false, false), owed := false, events := s.events ++ "!ES" }
    else
      { s with gate := if delay then .initial else .available, verified := s.disk,
               spent := full s.disk, owed := false, events := s.events ++ "A",
               wire := ('s', missing s.disk) :: s.wire }
  | .hold => { s with gate := .update, wire := ('u', missing s.verified) :: s.wire }
  | .ack => report { s with gate := .available }
  | .stop _ =>
    let t := if s.gate == .initial then s else report s
    { t with gate := .closed, spent := true, owed := false, events := t.events ++ "S",
             wire := if s.gate == .initial then t.wire else ('x', missing t.verified) :: t.wire }
  | .loss i => { s with disk := put s.disk i false }
  | .place i => { s with disk := put s.disk i true }
  | .check => verify s s.disk false
  | .pick c => verify { s with choice := c } (promote s c) false
  | .bad _ => s
  | .get i =>
    let t := verify { s with disk := put s.disk i true, events := s.events ++ index i }
                    (put s.verified i true) true
    if s.gate == .available then report t else t

abbrev Notices := List (Char × Nat)

/-- Reading newest first, the most recent non-update must be an incomplete
    start. A completion, stop or restart as a seed removes any entitlement. -/
def eligible : Notices → Bool
  | [] => false
  | (event, left) :: rest =>
    if event == 'u' then eligible rest else event == 's' && left != 0

def consistent : Notices → Prop
  | [] => True
  | (event, left) :: rest =>
    (event = 'c' → left = 0 ∧ eligible rest = true) ∧ consistent rest

def Valid (s : State) : Prop :=
  (s.owed = true → full s.verified = true ∧ s.spent = false) ∧
  (s.spent = false → eligible s.wire = true) ∧ consistent s.wire

private theorem valid_report {s : State} (h : Valid s) : Valid (report s) := by
  unfold report
  split
  next owed =>
    obtain ⟨hf, unspent⟩ := h.1 owed
    have hz : missing s.verified = 0 := by
      simp [full] at hf
      simp [missing, hf]
    simpa [Valid, consistent, hz] using And.intro (h.2.1 unspent) h.2.2
  next => exact h

private theorem valid_verify {s : State} (h : Valid s) (p : Bits) (d : Bool) :
    Valid (verify s p d) := by
  refine ⟨?_, h.2⟩
  intro owed
  rcases Bool.and_eq_true_iff.mp owed with ⟨whole, reason⟩
  refine ⟨whole, ?_⟩
  rcases Bool.or_eq_true_iff.mp reason with old | new
  · exact (h.1 old).2
  · simpa [verify] using (Bool.and_eq_true_iff.mp new).2

private theorem missing_on_start (p : Bits) : full p = false → missing p ≠ 0 := by
  rcases p with ⟨a, b⟩
  cases a <;> cases b <;> simp [full, missing]

private theorem valid_step {s : State} (h : Valid s) (op : Op) : Valid (step s op) := by
  cases op with
  | start delay =>
    simp only [step]
    split
    · exact ⟨by simp, h.2⟩
    · simpa [Valid, eligible, consistent] using And.intro (missing_on_start s.disk) h.2.2
  | stop shutdown =>
    simp only [step]
    by_cases held : (s.gate == Gate.initial) = true
    · simpa [Valid, held] using h.2.2
    · simpa [Valid, held, consistent] using (valid_report h).2.2
  | ack => exact valid_report (s := { s with gate := .available }) h
  | hold => simpa [step, Valid, eligible, consistent] using h
  | check => exact valid_verify h _ _
  | pick c => exact valid_verify (s := { s with choice := c }) h _ _
  | get i =>
    let r := { s with disk := put s.disk i true, events := s.events ++ index i }
    have good := valid_verify (s := r) h (put s.verified i true) true
    simp only [step]
    split
    · exact valid_report good
    · exact good
  | _ => exact h

/-- In arbitrary histories each completion reports zero bytes left, follows
    an incomplete start and is the first completion of its session. -/
theorem valid_history (choice : Choice) (ops : List Op) :
    Valid (ops.foldl step { choice }) := by
  have preserve : ∀ (s : State), Valid s → Valid (ops.foldl step s) := by
    induction ops with
    | nil => exact fun _ h => h
    | cons op _ ih => exact fun _ h => ih _ (valid_step h op)
  exact preserve _ (by simp [Valid, consistent])

def code (c : Choice) : String := String.ofList [c.1, c.2]

def Op.encode : Op → String
  | .start delay => if delay then "late" else "start"
  | .stop quit => if quit then "quit" else "stop"
  | .hold => "hold"
  | .ack => "ack"
  | .check => "check"
  | .pick c => "pick=" ++ code c
  | .get i => "get" ++ index i
  | .bad i => "bad" ++ index i
  | .loss i => "loss" ++ index i
  | .place i => "put" ++ index i
  | .block => "block"
  | .free => "free"
  | .clash => "clash"

def observe (s : State) : String :=
  let (status, claims) := if s.gate == .closed then ("csStopped", 0)
    else if full s.verified then ("csSeeding", 1) else ("csDownloading", 1)
  let wire := s.wire.reverse.map fun (c, n) => String.singleton c ++ toString n
  let bits := index s.verified.1 ++ index s.verified.2
  s!"{status} claims={claims} rank={code s.choice} have={bits} " ++
    s!"need={missing s.verified s.choice} events={s.events} wire={String.intercalate "," wire}"

open Op

abbrev Scenario := Choice × List Op

def scenarios : List Scenario := Id.run do
  let normal := ('n', 'n')
  let allSkipped := ('x', 'x')
  let mut runs : List Scenario := []
  for i in [false, true] do
    let j := !i
    let skip := put normal i 'x'
    let high := put normal i 'h'
    let pause := stop false
    let quit := stop true
    let begin := start false
    let late := start true
    let both := [get i, get j]
    for (opening, replies) in [([begin], []), ([late], [ack]), ([begin, hold], [ack])] do
      let done := opening ++ both
      for invalidation in [[loss i, check], [pick skip, loss i, pick normal]] do
        let revoked := done ++ invalidation
        for tail in [replies ++ [get i, pause, begin], [get i] ++ replies ++ [quit],
                     [place i, check] ++ replies ++ [pause], [pause, begin, get i, quit], [quit]] do
          runs := (normal, revoked ++ tail) :: runs
      for tail in [[check] ++ replies ++ [pause], [pick skip] ++ replies ++ [quit], [pause], [quit]] do
        runs := (normal, done ++ tail) :: runs
      runs := (normal, opening ++ [get i, place j, check] ++ replies ++ [pause]) :: runs
    for endRun in [pause, quit] do
      for (choice, ops) in [
          (normal, [block, begin, free, begin, clash, get i, endRun, begin, get j]),
          (normal, [begin, get i, pick skip, endRun, begin, loss i, pick high, get i, get j]),
          (normal, [begin, get i, pick skip, loss i, check, pick high, get i, get j, endRun]),
          (normal, [begin, get i, endRun, loss i, begin, get j, check, get i]),
          (normal, [begin, get i, endRun, place j, begin, check, clash, endRun]),
          (normal, [place i, place j, begin, hold, loss i, check, get i, ack, endRun]),
          (high, [begin, bad i, get i, endRun, begin, get j, endRun, begin]),
          (high, [begin, get i, pick allSkipped, endRun, begin, pick high, get j]),
          (skip, [place i, begin, get j, endRun, begin, pick normal, endRun]),
          (skip, [begin, get j, endRun, begin, check, pick high, get i, endRun]),
          (allSkipped, [begin, pick high, get j, pick skip, endRun, begin, pick normal, get i])] do
        runs := (choice, ops) :: runs
  return runs.reverse

/-- Prefix snapshots observe the actual lifecycle before teardown as well as
    after the last operation. Before the first start no client exists to read. -/
def cases : List (String × String) :=
  let prefixes := scenarios.flatMap fun (choice, ops) =>
    (List.range' 1 ops.length).filterMap fun n =>
      let path := ops.take n
      if path.contains (start true) || path.contains (start false) then some (choice, path)
      else none
  prefixes.eraseDups.map fun (choice, path) =>
    (String.intercalate " " (code choice :: path.map Op.encode),
     observe (path.foldl step { choice }))

end Swarm.Sessions
