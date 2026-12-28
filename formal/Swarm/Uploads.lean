import Std

/-! Independent upload contracts, observed before transport buffering.
    A grant covers ordinary *pending* work. Allowed Fast is a per-piece exception.
    A settled reply is never revoked. See notes/Uploads.md for the test boundary. -/
namespace Swarm.Uploads

structure Block where
  allowed : Bool
  offset : Nat
  deriving DecidableEq

inductive Event where
  | request (b : Block)
  | cancel (b : Block)
  | grant
  | choke
  | settle

structure Ledger where
  granted : Bool := false
  pending : List Block := []
  refused : List Block := []
  delivered : List Block := []

/-- A refusal stands for explicit REJECT on FAST and a silent drop on legacy.
A settle point assumes a healthy disk and enough bandwidth for admitted work. -/
def step (window : Nat) (s : Ledger) : Event → Ledger
  | .grant => { s with granted := true }
  | .choke =>
    { s with granted := false
             pending := s.pending.filter Block.allowed
             refused := s.pending.filter (fun b => !b.allowed) ++ s.refused }
  | .request b =>
    if (s.granted = true ∨ b.allowed = true) ∧ s.pending.length < window then
      { s with pending := b :: s.pending }
    else { s with refused := b :: s.refused }
  | .cancel b =>
    if b ∈ s.pending then
      { s with pending := s.pending.erase b, refused := b :: s.refused }
    else s
  | .settle => { s with pending := [], delivered := s.pending ++ s.delivered }

def offered : Event → List Block
  | .request b => [b]
  | _ => []

/-- Multiplicities matter, even for repeated requests for the same range. -/
def Valid (window : Nat) (s : Ledger) (inputs : List Block) : Prop :=
  s.pending.length ≤ window ∧
  (∀ b ∈ s.pending, s.granted = true ∨ b.allowed = true) ∧
  (s.pending ++ (s.refused ++ s.delivered)).Perm inputs

theorem step_valid (w : Nat) {s : Ledger} {requests : List Block} (ev : Event)
    (h : Valid w s requests) : Valid w (step w s ev) (offered ev ++ requests) := by
  obtain ⟨bound, authorized, exactReplies⟩ := h
  cases ev with
  | grant => exact ⟨bound, fun _ _ => Or.inl rfl, exactReplies⟩
  | choke =>
    refine ⟨Nat.le_trans (List.length_filter_le _ _) bound, ?_, ?_⟩
    · exact fun _ hb => Or.inr (List.mem_filter.mp hb).2
    · simp only [step, offered, List.nil_append, List.append_assoc]
      rw [← List.append_assoc]
      exact ((List.filter_append_perm Block.allowed s.pending).append_right _).trans exactReplies
  | request b =>
    simp only [step, offered, List.cons_append, List.nil_append]
    split
    · rename_i eligible
      refine ⟨eligible.2, ?_, exactReplies.cons b⟩
      intro c hc
      rcases List.mem_cons.mp hc with rfl | old
      · exact eligible.1
      · exact authorized c old
    · exact ⟨bound, authorized, List.perm_middle.trans (exactReplies.cons b)⟩
  | cancel b =>
    simp only [step, offered, List.nil_append]
    split
    · rename_i hb
      refine ⟨Nat.le_trans List.length_erase_le bound, ?_, ?_⟩
      · exact fun c hc => authorized c (List.mem_of_mem_erase hc)
      · exact List.perm_middle.trans (((List.perm_cons_erase hb).symm.append_right _).trans exactReplies)
    · exact ⟨bound, authorized, exactReplies⟩
  | settle => exact ⟨Nat.zero_le _, by simp [step],
                    (List.perm_append_comm_assoc s.refused s.pending s.delivered).trans exactReplies⟩

theorem history_valid (w : Nat) (events : List Event) :
    Valid w (events.foldl (step w) {}) (events.reverse.flatMap offered) := by
  suffices ∀ (s : Ledger) (requests : List Block), Valid w s requests →
      Valid w (events.foldl (step w) s) (events.reverse.flatMap offered ++ requests) by
    simpa using this {} [] ⟨Nat.zero_le _, by simp, List.Perm.refl _⟩
  induction events with
  | nil => exact fun _ _ h => h
  | cons ev rest ih =>
    intro s requests h
    simpa [List.reverse_cons, List.flatMap_append, List.append_assoc] using
      ih _ _ (step_valid w ev h)

/-- Every accepted or refused request is represented exactly once after drain. -/
theorem settled_exact (w : Nat) (events : List Event) :
    let done := step w (events.foldl (step w) {}) .settle
    (done.refused ++ done.delivered).Perm (events.reverse.flatMap offered) := by
  exact (step_valid _ .settle (history_valid w events)).2.2

private theorem preserves_refusal (w : Nat) (s : Ledger) (ev : Event) {b : Block}
    (h : b ∈ s.refused) : b ∈ (step w s ev).refused := by
  cases ev <;> simp only [step]
  · split <;> simp [h]
  · split <;> simp [h]
  · exact h
  · exact List.mem_append_right _ h
  · exact h

/-- A later grant never revives a refused ordinary request. Another request
for the same range is a separate occurrence in the conservation theorem. -/
theorem ordinary_revoked (w : Nat) (s : Ledger) (b : Block) (waiting : b ∈ s.pending)
    (ordinary : b.allowed = false) (later : List Event) :
    b ∈ (later.foldl (step w) (step w s .choke)).refused := by
  suffices ∀ q : Ledger, b ∈ q.refused → b ∈ (later.foldl (step w) q).refused by
    exact this _ (List.mem_append_left _ (List.mem_filter.mpr ⟨waiting, by simp [ordinary]⟩))
  induction later with
  | nil => exact fun _ h => h
  | cons ev rest ih => exact fun q h => ih _ (preserves_refusal w q ev h)

/- Any ordering of distinct interested, writable peers is admissible here.
   The slot contract does not prescribe scores, ties or optimistic choices. -/
def grants (slots : Nat) (order : List Nat) := order.take slots

theorem grant_bound (slots : Nat) {order : List Nat} (h : order.Nodup) :
    (grants slots order).Nodup ∧ (grants slots order).length = min slots order.length ∧
    ∀ p ∈ grants slots order, p ∈ order :=
  ⟨(List.take_sublist _ _).nodup h, List.length_take, fun _ hp => List.mem_of_mem_take hp⟩

/-- Count regular opportunities only, disregarding extra optimistic grants. -/
def regular : List Nat → Nat → List Nat
  | _, 0 => []
  | [], _ => []
  | p :: ps, k + 1 => p :: regular (ps ++ [p]) k

/-- With stable interest, every peer gets a turn in one regular cycle.
    The suffix can include additional peers behind the initial waiters. -/
theorem regular_cycle (waiters tail : List Nat) :
    regular (waiters ++ tail) waiters.length = waiters := by
  induction waiters generalizing tail with
  | nil => simp [regular]
  | cons p ps ih =>
    simp only [List.cons_append, List.length_cons, regular, List.append_assoc]
    rw [ih]

inductive Input where
  | interest (peer : Nat) (on : Bool)
  | leave (peer : Nat)
  | tick
  | request (b : Block)
  | cancel (b : Block)
  | submit
  | fill (n : Nat)

def blockKey (b : Block) := (if b.allowed then "f" else "n") ++ toString b.offset

def inputKey (named : Bool) : Input → String
  | .interest p on =>
    let sign := if on then "+" else "-"
    if named then (if p == 0 then "A" else "B") ++ sign else sign ++ toString p
  | .leave p => if named then (if p == 0 then "Ax" else "Bx") else "x" ++ toString p
  | .tick => "tick"
  | .request b => blockKey b
  | .cancel b => "!" ++ blockKey b
  | .submit => "submit"
  | .fill n => "fill" ++ toString n

def interested (peers : List Nat) : Input → List Nat
  | .interest p true => if p ∈ peers then peers else peers ++ [p]
  | .interest p false | .leave p => peers.erase p
  | _ => peers

def capacity (specified : Nat) := if specified = 0 then 4 else specified

def slotCase (role : String) (cap n : Nat) (actions : List Input) : String × String :=
  let samples := actions.foldl (fun (acc : List Nat × List String) action =>
    let peers := interested acc.1 action
    let size := (grants (capacity cap) peers).length
    (peers, acc.2 ++ [s!"{peers.length}/{size}/{peers.length - size}"])) ([], [])
  (s!"{role} slots {cap} {n} " ++ String.intercalate " " (actions.map (inputKey false)),
   String.intercalate " " samples.2)

def rotationCase (role : String) (cap n : Nat) : String × String :=
  let limit := capacity cap
  -- With a single fixed slot, every third round is exploratory.
  let ticks := if limit == 1 then n + (n - 1) / 2 else n
  let population := List.range n
  let served := (regular population n).eraseDups.length
  let count := (grants limit population).length
  (s!"{role} rotate {cap} {n} {ticks}", s!"served={served} grants={count}-{count}")

/- Single-slot replay uses at most two regular rounds. Newcomers without a
   turn go first. A vacancy between turns is filled immediately. -/
structure Replay where
  interestedPeers : List Nat := []
  served : List Nat := []
  owner : Option Nat := none
  history : List String := []
  events : List Event := []

def replay (s : Replay) (action : Input) : Replay :=
  let peers := interested s.interestedPeers action
  let offer := fun (owner : Option Nat) (served : List Nat) =>
    let key := match owner with
      | some 0 => "A"
      | some _ => "B"
      | none => "-"
    let update := if owner == s.owner then [] else
      [if owner == some 0 then Event.grant else Event.choke]
    { interestedPeers := peers, served, owner, history := s.history ++ [key],
      events := s.events ++ update : Replay }
  match action with
  | .interest _ _ | .leave _ =>
    let owner := if s.owner.any (peers.contains ·) then s.owner else peers.head?
    offer owner s.served
  | .tick =>
    let fresh := peers.filter (fun p => p ∉ s.served)
    let winner := (fresh ++ s.served.filter peers.contains).head?
    let turns := match winner with
      | some p => s.served.erase p ++ [p]
      | none => s.served
    offer winner turns
  | .request b => { s with events := s.events ++ [.request b] }
  | .cancel b => { s with events := s.events ++ [.cancel b] }
  | .fill n => { s with events := s.events ++ (List.range n).map (fun i => .request ⟨false, i⟩) }
  | .submit => s  -- Starting I/O does not transfer a block to a writer.

def uploadCase (role : String) (fast : Bool) (actions : List Input) : String × String :=
  let r := actions.foldl replay {}
  let done := step 64 (r.events.foldl (step 64) {}) .settle
  let pieces := done.delivered.map ("P" ++ blockKey ·)
  let rejects := if fast then done.refused.map ("R" ++ blockKey ·) else []
  let replies := (pieces ++ rejects).mergeSort
  let output := if replies.isEmpty then "-" else String.intercalate "," replies
  let channel := if fast then "fast" else "legacy"
  let controls := String.join (r.events.map fun e => match e with
    | .grant => "U"
    | .choke => "C"
    | _ => "")
  (s!"{role} {channel} " ++ String.intercalate " " (actions.map (inputKey true)),
   String.intercalate "," r.history ++ " A=" ++ controls ++ " replies=" ++ output)

private def demandCases (role : String) : List (String × String) := Id.run do
  let mut rows := []
  for cap in [0, 1, 2, 4, 64] do
    let n := capacity cap + 1
    let ready := (List.range n).map (fun i => Input.interest i true)
    rows := slotCase role cap n (ready ++ [.tick, .leave 0, .interest 1 false, .tick]) :: rows
    for size in [1, 3, 5, 9] do
      rows := rotationCase role cap size :: rows
    for i in [0, 1, 2] do
      for j in [0, 1, 2] do
        for k in [0, 1, 2] do
          rows := slotCase role cap 3 [.interest i true, .interest j true,
            .interest k true, .interest i false, .tick, .interest j false, .leave k] :: rows
  return rows.reverse

private def pendingCases (role : String) (fast : Bool) : List (String × String) := Id.run do
  let start : List Input := [.interest 0 true, .tick, .interest 1 true]
  let ordinary : Block := ⟨false, 0⟩
  let allowed : Block := ⟨true, 0⟩
  let mut rows := []
  for b in (if fast then [ordinary, allowed] else [ordinary]) do
    -- A request arriving after withdrawal can have crossed CHOKE in flight.
    rows := uploadCase role fast (start ++ [.tick, .request b]) :: rows
    for io in [[], [Input.submit]] do
      let issued := start ++ [.request b] ++ io
      for ending in [[], [.cancel b], [.tick], [.tick, .cancel b],
          [.tick, .interest 1 false], [.tick, .leave 1],
          [.cancel b, .tick, .interest 1 false]] do
        rows := uploadCase role fast (issued ++ ending) :: rows
  if fast then
    for pair in [[ordinary, allowed], [allowed, ordinary]] do
      let both := start ++ pair.map Input.request
      for ending in [[Input.tick], [.tick, .interest 1 false],
          [.cancel ordinary, .tick, .interest 1 false]] do
        rows := uploadCase role fast (both ++ ending) :: rows
    for n in [63, 64, 65] do
      rows := uploadCase role fast [.interest 0 true, .fill n] :: rows
    for offset in [0, 31, 63] do
      rows := uploadCase role fast [.interest 0 true, .fill 64,
        .cancel ⟨false, offset⟩, .request ⟨false, 64⟩] :: rows
  return rows.reverse

def cases : List (String × String) :=
  ["seed", "leech"].flatMap fun role =>
    demandCases role ++ pendingCases role true ++ pendingCases role false

end Swarm.Uploads
