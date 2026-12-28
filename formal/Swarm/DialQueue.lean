import Std

/-!
Ordinary transfers have a one-per-host concurrency limit. Offers, failed
handshakes and verified contact records refer to *endpoints*. A busy host
does not make two different advertised ports equivalent.

The observation is the set of starts per scheduling turn. A transient owner
may delay its host's fallback until release, but cannot spend it. Established
connections are only sampled while live. No promise of long-term retention
or a particular storage strategy for blocked contacts is required.
-/
namespace Swarm.DialQueue

inductive Endpoint where
  | first | other | free | target | sibling | relay | extra (n : Nat)
  deriving DecidableEq

def host : Endpoint → Nat
  | .first | .other | .extra _ => 1
  | .free => 2
  | .target | .sibling => 3
  | .relay => 4

def label : Endpoint → String
  | .first => "first" | .other => "other" | .free => "free" | .target => "target"
  | .sibling => "sibling" | .relay => "relay" | .extra n => s!"extra{n}"

structure State where
  cap : Nat
  live : List Endpoint := []
  offers : List Endpoint := []
  reserved : Bool := false
  established : Bool := false
  failures : Nat := 0
  banned : Bool := false
  failedFirst : Bool := false
  independentlyOffered : Bool := false
  starts : List Endpoint := []
  history : List String := []

def cost (s : State) := s.live.length + s.reserved.toNat

def eligible (s : State) (p : Endpoint) : Bool :=
  let exactJoin := s.reserved && p == .target
  let unavailable := host p == 1 && (s.banned || s.failures >= 5 || (p == .first && s.failedFirst))
  s.offers.contains p && !(s.live.map host).contains (host p) && !unavailable &&
    (!s.reserved || host p != host .target || exactJoin) &&
    (exactJoin || cost s < s.cap)

def start (s : State) (p : Endpoint) : State :=
  if eligible s p then
    { s with offers := s.offers.erase p, live := p :: s.live,
             reserved := s.reserved && p != .target, starts := p :: s.starts }
  else s

theorem selected_free (s : State) (p : Endpoint) (h : eligible s p) :
    p ∈ s.offers ∧ host p ∉ s.live.map host := by
  simp [eligible] at h
  exact ⟨h.1.1.1.1, by simpa using h.1.1.1.2⟩

/-- Every sequence of candidate considerations respects a reservation.
    Its exact target can convert the reserved slot into a live one. -/
theorem respects_budget (s : State) (xs : List Endpoint) (h : cost s ≤ s.cap) :
    cost (xs.foldl start s) ≤ s.cap := by
  induction xs generalizing s with
  | nil => exact h
  | cons p xs ih =>
    have same : (start s p).cap = s.cap := by unfold start; split <;> rfl
    rw [List.foldl_cons, ← same]
    apply ih
    rw [same]
    unfold start
    split
    · rename_i chosen
      simp [eligible] at chosen
      rcases chosen.2 with ⟨r, t⟩ | free
      · simp [cost, r, t] at h ⊢
        omega
      · cases hr : s.reserved <;> simp [cost, hr] at free ⊢
        · omega
        · cases (p != Endpoint.target) <;> simp <;> omega
    · exact h

/-- With the owner still present, any number and order of candidate
    considerations preserve the competing endpoint for this host. -/
theorem transient_retention (s : State) (p : Endpoint) (xs : List Endpoint)
    (offered : p ∈ s.offers) (occupied : host p ∈ s.live.map host) :
    p ∈ (xs.foldl start s).offers := by
  induction xs generalizing s with
  | nil => exact offered
  | cons q qs ih =>
    simp only [List.foldl_cons, start]
    split
    · rename_i chosen
      have ne : p ≠ q := by
        intro eq
        apply (selected_free s q chosen).2
        rwa [← eq]
      apply ih
      · exact (List.mem_erase_of_ne ne).mpr offered
      · simp [occupied]
    · exact ih s offered occupied

def schedule (s : State) : State :=
  let after := s.offers.foldl start s
  let names := (after.starts.map label).mergeSort
  let result := if names.isEmpty then "-" else String.intercalate "+" names
  { after with history := after.history ++ [result], starts := [] }

def offer (s : State) (p : Endpoint) : State :=
  if s.live.contains p || s.offers.contains p || s.offers.length ≥ 200 then s
  else { s with offers := s.offers ++ [p] }

inductive Event where
  | trying | closing | active | batch | pair | cache
  | next | mapped | same | free | reserve | target | sibling | expire
  | three | four | forget | ban | drop | poll | fill | manual
  deriving Repr, DecidableEq

def step (s : State) : Event → State
  | .trying => { s with live := .first :: s.live }
  | .closing | .active => { s with live := .first :: s.live, established := true }
  | .batch | .same => offer s .first
  | .pair => offer (offer s .first) .other
  | .cache => offer s .other
  | .next | .mapped => offer { s with independentlyOffered := true } .other
  | .free => offer s .free
  | .reserve => { s with reserved := true, live := .relay :: s.live }
  | .target => offer s .target
  | .sibling => offer s .sibling
  | .expire => { s with reserved := false }
  | .three => { s with failures := 3 }
  | .four => { s with failures := 4 }
  | .forget => if s.independentlyOffered then s else { s with offers := s.offers.erase .other }
  | .ban => { s with banned := true }
  | .drop =>
    { s with live := s.live.erase .first, failedFirst := true,
             failures := s.failures + (!s.established).toNat }
  | .poll => schedule s
  | .fill => (List.range 200).foldl (fun w i => offer w (.extra i)) s
  | .manual => { s with offers := .free :: s.offers.take 199 }

def render : Event → String
  | .trying => "trying" | .closing => "closing" | .active => "active"
  | .batch => "batch" | .pair => "pair" | .cache => "cache"
  | .next => "next" | .mapped => "mapped" | .same => "same" | .free => "free"
  | .reserve => "reserve" | .target => "target" | .sibling => "sibling" | .expire => "expire"
  | .three => "three" | .four => "four" | .forget => "forget" | .ban => "ban"
  | .drop => "drop" | .poll => "poll" | .fill => "fill" | .manual => "manual"

def sample (mode : String) (cap : Nat) (events : List Event) : String × String :=
  let line := String.intercalate " " ([mode, toString cap] ++ events.map render)
  let state := events.foldl step { cap }
  (line, String.intercalate "/" state.history)

def cases : List (String × String) := Id.run do
  let mut rows := []
  for mode in ["download", "seed"] do
    for cap in [1, 2, 3] do
      for initial in [Event.batch, .trying, .closing] do
        let sources : List (List Event) :=
          [[.next], [.mapped], [.next, .mapped], [.same]] ++
          (if cap ≥ 2 then [[.cache]] else [])
        for routes in sources do
          for others in [[], [Event.free]] do
            let path := [initial] ++ routes ++ others ++ [.poll, .drop, .poll]
            rows := sample mode cap path :: rows
    for cap in [2, 3] do
      for initial in [Event.trying, .closing] do
        for backoff in [Event.three, .four] do
          rows := sample mode cap [initial, backoff, .next, .poll, .drop, .poll] :: rows
      for path in [[Event.cache, .poll, .forget], [.cache, .next, .poll, .forget],
                   [.next, .poll, .ban], [.next, .poll, .poll]] do
        rows := sample mode cap ([.trying] ++ path ++ [.drop, .poll]) :: rows
      rows := sample mode cap [.active, .next, .free, .poll] :: rows
    for cap in [3, 4] do
      rows := sample mode cap [.pair, .poll, .drop, .poll] :: rows
      for routes in [[], [.free], [.target], [Event.sibling]] do
        rows := sample mode cap ([.trying, .reserve, .next] ++ routes ++
          [.poll, .drop, .poll, .expire, .poll]) :: rows
    for initial in [Event.trying, .active] do
      rows := sample mode 2 [initial, .fill, .manual, .poll] :: rows
  return rows.reverse

end Swarm.DialQueue
