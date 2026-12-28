import Std

/-!
A hybrid magnet already has the info dictionary but needs a piece layer.
A and B may have older connections on another port. Each host and global
slot stays charged until its disconnect reaches the client. A referral can
name either wire identity or both. The primary transfer key is irrelevant.
-/
namespace Swarm.Hybrid

inductive Host where
  | A | B | C
  deriving DecidableEq

def label : Host → String
  | .A => "A" | .B => "B" | .C => "C"

structure Offer where
  host : Host
  modern : Bool
  oldPort : Bool := false
  deriving DecidableEq

def Offer.name (o : Offer) : String :=
  (if o.modern then "v2" else "v1") ++ label o.host ++ (if o.oldPort then "-old" else "")

structure State where
  cap : Nat
  legacy : List Host := []
  trying : List Host := []
  ready : List Host := []
  closing : List Host := []
  aliases : List Host := []
  queue : List Offer := []
  actions : List String := []

def owners (s : State) : List Host := s.legacy ++ s.trying ++ s.ready ++ s.closing

def offer (s : State) (o : Offer) : State :=
  let same := fun p : Offer => p.host == o.host && p.oldPort == o.oldPort
  let queue := if s.queue.any same then
      s.queue.map fun p => if same p then { p with modern := p.modern || o.modern } else p
    else s.queue ++ [o]
  { s with queue }

-- Prefer an immediately available v2 referral while layers are missing.
-- No benefit from displacing a peer if such a candidate fits as-is.
def eligible (s : State) (o : Offer) : Bool :=
  decide (o.host ∉ owners s) &&
    (!s.ready.isEmpty || o.modern || (s.aliases.isEmpty && !s.queue.any (·.modern)))

def select (s : State) : Option Offer :=
  if (owners s).length < s.cap then (s.queue.filter (eligible s)).head? else none

/-- Every selected endpoint was offered and has both a free host and a free
    connection slot. This includes any number of outstanding handshakes. -/
theorem admissible {s : State} {o : Offer} (h : select s = some o) :
    o ∈ s.queue ∧ o.host ∉ owners s ∧ (owners s).length < s.cap := by
  unfold select at h
  split at h
  · rename_i capacity
    have mem : o ∈ s.queue.filter (eligible s) := List.mem_of_mem_head? (by simp [h])
    have chosen := List.mem_filter.mp mem
    simp [eligible] at chosen
    exact ⟨chosen.1, chosen.2.1, capacity⟩
  · contradiction

/-- The selected wire identity must be v2 if the queue offers it and
    no connected source can supply layers. -/
theorem prefer_v2 {s : State} {o : Offer} (h : select s = some o)
    (missing : s.ready = []) (available : s.queue.any (·.modern)) : o.modern := by
  unfold select at h
  split at h
  · have mem : o ∈ s.queue.filter (eligible s) := List.mem_of_mem_head? (by simp [h])
    have chosen := (List.mem_filter.mp mem).2
    simp [eligible, missing, available] at chosen
    exact chosen.2
  · contradiction

-- A v2 alternate on the *same* endpoint only becomes a queued candidate
-- once the old owner disconnects. Occupied hosts with other ports are also
-- eligible for a single handoff when no free v2 route can be used.
def replacement (s : State) : Option Host :=
  if s.closing ≠ [] ∨ s.trying ≠ [] ∨ s.ready ≠ [] then none
  else
    let blocked := s.legacy.find? fun h =>
      s.aliases.contains h || s.queue.any (fun o => o.host == h && o.modern)
    if blocked.isSome then blocked
    else if (owners s).length ≥ s.cap && s.queue.any (·.modern) then s.legacy.head?
    else none

def poll (s : State) : State :=
  match select s with
  | some o => { s with queue := s.queue.erase o, actions := s.actions ++ [o.name] }
  | none =>
    match replacement s with
    | none => { s with actions := s.actions ++ ["wait"] }
    | some h =>
      { s with
        legacy := s.legacy.erase h, closing := h :: s.closing
        actions := s.actions ++ ["retire1"] }

def release (s : State) : State :=
  let aliases := s.aliases.filter fun h => s.closing.contains h
  let freed := { s with closing := [], aliases := s.aliases.filter fun h => !s.closing.contains h }
  aliases.foldl (fun w h => offer w ⟨h, true, true⟩) freed

inductive Event where
  | v1 (h : Host) | v2 (h : Host) | alias (h : Host)
  | finish (h : Host) | poll | drain
  deriving DecidableEq

def step (s : State) : Event → State
  | .v1 h => offer s ⟨h, false, false⟩
  | .v2 h => offer s ⟨h, true, false⟩
  | .alias h =>
    if (owners s).contains h then { s with aliases := h :: s.aliases }
    else offer s ⟨h, true, true⟩
  | .finish h =>
    if s.trying.contains h then { s with trying := s.trying.erase h, legacy := h :: s.legacy }
    else s
  | .poll => poll s
  | .drain => release s

theorem pending_stays (s : State) (e : Event) (busy : s.closing ≠ []) (h : e ≠ .drain) :
    (step s e).closing = s.closing := by
  cases e <;> simp [step, poll, replacement, busy, offer] at * <;> split <;> rfl

/-- A pending retirement cannot cascade into further evictions when the
    scheduler wakes up repeatedly before disconnect processing. -/
theorem one_handoff (s : State) (es : List Event) (busy : s.closing ≠ [])
    (h : .drain ∉ es) : (es.foldl step s).closing = s.closing := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    have keep := pending_stays s e busy (by intro eq; apply h; simp [eq])
    have tail : Event.drain ∉ es := by intro mem; apply h; exact List.mem_cons_of_mem _ mem
    exact (ih (step s e) (by rw [keep]; exact busy) tail).trans keep

def render : Event → String
  | .v1 h => "v1" ++ label h | .v2 h => "v2" ++ label h
  | .alias h => "alias" ++ label h | .finish h => "finish" ++ label h
  | .poll => "poll" | .drain => "drain"

def observation (s : State) : String :=
  String.intercalate "/" s.actions ++ s!" queued={s.queue.length} closing={s.closing.length}" ++
    s!" requests={(!s.ready.isEmpty).toNat}"

def sample (primary : String) (start : State) (es : List Event) : String × String :=
  let slots := (start.legacy.map fun h => "legacy" ++ label h) ++
    (start.trying.map fun h => "trying" ++ label h) ++
    (start.ready.map fun h => "ready" ++ label h) ++
    (start.closing.map fun h => "closing" ++ label h)
  let tokens := [primary, toString start.cap] ++ slots ++ es.map render
  (String.intercalate " " tokens, observation (es.foldl step start))

private def schedules : List (State × List Event) := Id.run do
  let mut rows := []
  let routes : List (List Event) :=
    [[.v2 .A], [.v1 .A, .v2 .A], [.v2 .A, .v1 .A], [.v2 .A, .v2 .A]]
  for routesA in routes do
    for limit in [1, 2] do
      for initial in [({ cap := limit } : State),
                      { cap := limit, legacy := [.A] }, { cap := limit, trying := [.A] },
                      { cap := limit, closing := [.A] }] do
        rows := rows ++ [(initial, routesA ++ [.poll]),
                         (initial, routesA ++ [.v2 .C, .poll]),
                         (initial, [.v2 .C] ++ routesA ++ [.poll])]
        if (owners initial).contains .A then
          rows := rows ++ [(initial, routesA ++ [.poll, .poll]),
                           (initial, routesA ++ [.poll, .drain, .poll])]
      rows := rows ++ [({ cap := limit, trying := [.A] },
                        routesA ++ [.poll, .finish .A, .poll, .drain, .poll])]
    for initial in [{ cap := 2, legacy := [.B, .C] }, { cap := 2, legacy := [.B], closing := [.C] },
                    { cap := 1, ready := [.B] }, { cap := 2, legacy := [.B], trying := [.C] }] do
      rows := rows ++ [(initial, routesA ++ [.poll]), (initial, routesA ++ [.poll, .poll]),
                       (initial, routesA ++ [.poll, .drain, .poll])]
    let serving : State := { cap := 2, ready := [.A] }
    rows := rows ++ [(serving, routesA ++ [.poll]), (serving, routesA ++ [.v2 .C, .poll]),
                     (serving, routesA ++ [.v1 .C, .poll])]
  for limit in [1, 2] do
    let legacy : State := { cap := limit, legacy := [.A] }
    for route in [[Event.alias .A], [.alias .A, .alias .A]] do
      rows := rows ++ [(legacy, route ++ [.poll]), (legacy, route ++ [.poll, .drain, .poll])]
    rows := rows ++ [({ cap := limit }, [.v1 .A, .poll]),
                     ({ cap := limit }, [.v1 .A, .v2 .B, .poll])]
  return rows

def cases : List (String × String) :=
  ["primary1", "primary2"].flatMap fun key => schedules.map fun (s, es) => sample key s es

end Swarm.Hybrid
