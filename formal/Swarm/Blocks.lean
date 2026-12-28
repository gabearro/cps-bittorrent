import Std

/-!
One last block, two peer endpoints, and optionally an outstanding HTTP range.
The underlying state is a set of obligations, one per current transport. Both
peers may race independently of an HTTP reservation. The first valid answer settles the
block. A requested block may still arrive after a local cancellation.

See BEP 3 (peer messages), BEP 6 (modifications to existing messages,
reject request and allowed fast), and notes/Blocks.md for local policies.
-/
namespace Swarm.Blocks

inductive Side | a | b deriving DecidableEq, BEq

def Side.other : Side → Side | .a => .b | .b => .a

inductive Inventory | present | absent | all | none deriving DecidableEq, BEq

inductive Msg
  | grant | choke | allow | have | suggest | reject | wrongLength | data | close
  deriving DecidableEq, BEq

inductive Event
  | connect (who : Side) (generation : Nat) (fast : Bool) (inventory : Inventory)
  | frame (who : Side) (generation : Nat) (msg : Msg)
  | timeout

structure Link where
  generation : Nat := 0
  live : Bool := false
  fast : Bool := false
  offered : Bool := false
  choked : Bool := true
  allowed : Bool := false
  deferred : Bool := false
  issued : Bool := false
  pending : Bool := false
  sent : String := ""

structure State where
  peer : Side → Link := fun _ => {}
  http : Bool := false
  deliveries : Nat := 0

def Link.retire (p : Link) : Link :=
  { p with live := false, pending := false }

def Link.cancel (p : Link) : Link :=
  if p.pending then { p with pending := false, sent := p.sent ++ "C" } else p

def Link.opened (generation : Nat) (fast : Bool) (inventory : Inventory) (log : String) : Link :=
  { generation, fast, sent := log
    live := fast || inventory == .present || inventory == .absent
    offered := inventory == .present || inventory == .all }

/-- Local effects before deciding whether a new request is needed.
A FAST choke changes permission to *start* work. Only a response, local
cancellation or connection loss ends the existing obligation. -/
def Link.react (p : Link) : Msg → Link
  | .close => p.retire
  | .have => { p with offered := true }
  | .grant => { p with choked := false, deferred := p.deferred && !p.choked }
  | .choke => { p with choked := true, pending := p.fast && p.pending }
  | .allow => if p.fast then { p with allowed := true } else p.retire
  | .suggest | .wrongLength => if p.fast then p else p.retire
  | .reject =>
    if !p.fast then p.retire
    -- A required rejection after a choke leaves a later allowed grant usable.
    else if p.pending then { p with pending := false, deferred := !p.choked || p.allowed } else p
  | .data => if p.fast && !p.issued then p.retire else p

def Link.offer (p : Link) (deliveries : Nat) : Link :=
  if deliveries == 0 && p.live && p.offered && !p.pending && !p.deferred &&
      (!p.choked || p.allowed) then
    { p with pending := true, issued := true, sent := p.sent ++ "R" }
  else p

def State.replace (s : State) (who : Side) (p : Link) : State :=
  { s with peer := fun i => if i = who then p else s.peer i }

/-- The winning connection consumes its request. Every still-pending
competitor receives one matching cancel. The HTTP transfer has its own
lifecycle and is never the target of a peer-wire CANCEL. -/
def State.win (s : State) (who : Side) : State :=
  { http := s.http
    deliveries := s.deliveries + 1
    peer := fun i =>
      if i = who then { s.peer i with pending := false } else (s.peer i).cancel }

def step (s : State) : Event → State
  | .connect who g fast inv =>
    let p := s.peer who
    if !p.live && g > p.generation then s.replace who (.opened g fast inv p.sent) else s
  | .frame who g m =>
    let p := s.peer who
    if p.generation ≠ g ∨ p.live = false then s
    else if m = .data ∧ p.pending = true then s.win who
    else s.replace who ((p.react m).offer s.deliveries)
  | .timeout =>
    { s with peer := fun i =>
        let p := s.peer i
        if p.pending then { p.cancel with deferred := true } else p }

theorem stale_ignored (s : State) (who : Side) (g : Nat) (m : Msg)
    (old : (s.peer who).generation ≠ g) : step s (.frame who g m) = s := by
  simp [step, old]

/-- A request belongs to a live source that advertised this piece, with
an actual request in its current session and no prior winner. -/
def Link.Valid (p : Link) (n : Nat) : Prop :=
  p.pending = true → n = 0 ∧ p.live = true ∧ p.offered = true ∧ p.issued = true

def Safe (s : State) : Prop :=
  s.deliveries ≤ 1 ∧ ∀ i, (s.peer i).Valid s.deliveries

theorem Link.react_valid {p : Link} {n : Nat} (h : p.Valid n) (m : Msg) :
    (p.react m).Valid n := by
  cases m <;> simp [Valid, react, retire] at * <;> grind

theorem Link.offer_valid {p : Link} {n : Nat} (h : p.Valid n) :
    (p.offer n).Valid n := by
  simp [Valid, offer] at *
  split <;> simp_all

theorem Safe.replace {s : State} (h : Safe s) (who : Side) {p : Link}
    (hp : p.Valid s.deliveries) : Safe (s.replace who p) := by
  refine ⟨h.1, fun i => ?_⟩
  simp only [State.replace]
  split
  · exact hp
  · exact h.2 i

theorem Safe.win {s : State} (h : Safe s) (who : Side)
    (owes : (s.peer who).pending = true) : Safe (s.win who) := by
  have noneYet := (h.2 who owes).1
  refine ⟨by simp [State.win, noneYet], fun i => ?_⟩
  simp [State.win, Link.Valid, Link.cancel]
  grind

theorem Safe.step {s : State} (h : Safe s) (e : Event) : Safe (step s e) := by
  cases e with
  | connect who g fast inv =>
    simp only [Blocks.step]
    split
    · exact h.replace who (by simp [Link.Valid, Link.opened])
    · exact h
  | frame who g m =>
    simp only [Blocks.step]
    split
    · exact h
    · split
      · next hm => exact h.win who hm.2
      · exact h.replace who (Link.offer_valid (Link.react_valid (h.2 who) m))
  | timeout =>
    refine ⟨h.1, fun i => ?_⟩
    simp [Blocks.step, Link.Valid, Link.cancel]
    grind

theorem safe_history (history : List Event) (s : State) (h : Safe s) :
    Safe (history.foldl step s) := by
  induction history generalizing s with
  | nil => exact h
  | cons e es ih => exact ih _ (h.step e)

theorem at_most_one_winner (history : List Event) (http : Bool) :
    let finalState := history.foldl step { http }
    finalState.deliveries ≤ 1 ∧
      (finalState.deliveries = 1 → ∀ i, (finalState.peer i).pending = false) := by
  have h := safe_history history { http } (by simp [Safe, Link.Valid])
  refine ⟨h.1, fun answered i => ?_⟩
  have hp := h.2 i
  simp only [Link.Valid] at hp
  grind

private def Side.tag : Side → String | .a => "A" | .b => "B"

private def Event.text : Event → String
  | .connect who g fast inv =>
    let suffix := match inv with
      | .present => "" | .absent => "-empty" | .all => "-all" | .none => "-none"
    who.tag ++ toString g ++ "." ++ (if fast then "fast" else "plain") ++ suffix
  | .frame who g m =>
    let name := match m with
      | .grant => "grant" | .choke => "choke" | .allow => "allow" | .have => "have"
      | .suggest => "suggest" | .reject => "reject" | .wrongLength => "bad-reject"
      | .data => "block" | .close => "close"
    who.tag ++ toString g ++ "." ++ name
  | .timeout => "timeout"

private def label (s : String) : String := if s.isEmpty then "-" else s

private def observe (s : State) : String :=
  let names (test : Link → Bool) :=
    label (String.join ([Side.a, .b].filterMap fun i =>
      if test (s.peer i) then some i.tag else none))
  let owners := names Link.pending
  let n := (s.peer .a).pending.toNat + (s.peer .b).pending.toNat
  let status := if s.deliveries > 0 then "bsReceived"
                else if n > 0 || s.http then "bsRequested" else "bsEmpty"
  let bytes := s.deliveries * "one final block".utf8ByteSize
  let free := decide (s.deliveries = 0 ∧ n = 0 ∧ s.http = false)
  s!"{status} free={free.toNat} web={s.http.toNat} bytes={bytes} accepted={bytes} live={names Link.live} " ++
    s!"queues={owners} pending={n} racers={owners} extra={n - 1} " ++
    s!"A={label (s.peer .a).sent} B={label (s.peer .b).sent}"

private abbrev Trace := List Event

private def single (fast : Bool) : List Trace :=
  let start := Event.connect .a 1 fast
  let f := Event.frame .a 1
  let base : List (List Msg) := [
    [.grant, .grant, .data], [.grant, .close], [.grant, .choke, .close],
    [.grant, .data, .data], [.data]]
  let variant : List (List Msg) := if fast then [
    [.suggest, .grant, .data], [.allow, .choke, .data], [.allow, .reject, .grant, .data],
    [.grant, .reject, .grant], [.grant, .wrongLength, .data],
    [.grant, .choke, .reject, .grant, .data],
    [.grant, .choke, .allow, .reject], [.grant, .allow, .choke, .data]]
    else [[.grant, .choke, .grant, .data], [.grant, .choke, .data],
          [.allow], [.suggest], [.grant, .reject]]
  (base ++ variant).map (fun msgs => start .present :: msgs.map f) ++
    [[start .absent, f .grant, f .have, f .data], [start .all], [start .none],
     [start .present, f .grant, .timeout, f .data]] ++
    (if fast then [[start .none, f .allow, f .have, f .data],
                   [start .all, f .allow, f .data],
                   [start .present, f .grant, .timeout, f .reject]] else [])

private def races (fa fb : Bool) : List Trace :=
  let start := [Event.connect .a 1 fa .present, .frame .a 1 .grant,
                .connect .b 1 fb .present, .frame .b 1 .grant]
  [start ++ [.timeout]] ++ [Side.a, .b].flatMap fun first =>
    let p := Event.frame first 1
    let q := Event.frame first.other 1
    let endings : List Trace := [
      [p .data, q .data], [p .close, q .data], [p .choke, q .data],
      [p .close, q .close], [p .grant, q .data]]
    let fastReplies := if (if first = .a then fa else fb) then
      [[p .reject, q .data], [p .choke, p .reject, q .data],
       [q .data, p .reject], [p .wrongLength, q .data]]
      else []
    (endings ++ fastReplies).map (start ++ ·)

private def replacements (fast : Bool) : List Trace :=
  let start := [Event.connect .a 1 true .present, .frame .a 1 .grant, .frame .a 1 .close,
                .connect .a 2 fast .present, .frame .a 2 .grant]
  [Msg.choke, .reject, .data, .close].map fun delayed =>
    start ++ [.frame .a 1 delayed, .frame .a 2 .data]

private def mixed : List Trace :=
  [false, true].flatMap fun fast =>
    let start := [Event.connect .a 1 fast .present, .frame .a 1 .grant]
    let exits := if fast then [Msg.close, .reject] else [.close, .choke]
    (exits.map fun m => start ++ [.frame .a 1 m]) ++
      [start ++ [.timeout], start ++ [.frame .a 1 .data],
       start ++ [.connect .b 1 true .present, .frame .b 1 .grant,
                 .frame .a 1 .close, .frame .b 1 .reject]]

private def prefixes (http : Bool) (paths : List Trace) : List (String × String) :=
  let traces := paths.flatMap fun path =>
    (List.range path.length).map fun i => path.take (i + 1)
  let inputs := if http then [] :: traces else traces
  (inputs.map fun events =>
    let words := (if http then ["web"] else []) ++ events.map Event.text
    (String.intercalate " " words, observe (events.foldl step { http }))).eraseDups

def cases : List (String × String) :=
  let ordinary := [false, true].flatMap fun fast =>
    single fast ++ replacements fast ++ [false, true].flatMap (races fast)
  prefixes false ordinary ++ prefixes true mixed

end Swarm.Blocks
