import Std

/-!
One public swarm, one negotiated relay and one target endpoint. The wire reader
and the inbox can make progress independently. Each solicitation can receive
one answer. Disconnecting or disabling a relay affects *future* requests.
A direct transport and an incoming simultaneous open compete for one slot.
-/
namespace Swarm.Rendezvous

inductive Answer where
  | decline | connect
  deriving BEq, DecidableEq

inductive Route where
  | vacant | dialing | accepting | incoming | outbound | tcp
  deriving BEq, DecidableEq

inductive Event where
  | ask | dht | syn | utp | tcp
  | read (answer : Answer) | other | eof | withdraw | drain | reopen | enable
  | later (seconds : Nat)

-- Accounting is per request, independently of connection success.
structure Ledger where
  asked : Nat := 0
  refused : Nat := 0
  matched : Nat := 0
  awaiting : Bool := false
  confirmed : Bool := false

def Ledger.issue (l : Ledger) : Ledger :=
  { l with asked := l.asked + 1, awaiting := true, confirmed := false }

def Ledger.cancel (l : Ledger) : Ledger := { l with awaiting := false }

def Ledger.deliver (l : Ledger) (a : Option Answer) : Ledger :=
  if l.awaiting then
    match a with
    | none => l
    | some .decline => { l.cancel with refused := l.refused + 1 }
    | some .connect => { l.cancel with matched := l.matched + 1, confirmed := true }
  else l

def Ledger.valid (l : Ledger) : Prop :=
  l.refused + l.matched + l.awaiting.toNat ≤ l.asked ∧
  l.confirmed.toNat ≤ l.matched ∧ (l.confirmed → ¬l.awaiting)

theorem Ledger.issue_valid {l : Ledger} (h : l.valid) : l.issue.valid := by
  simp [valid, issue] at *
  omega

theorem Ledger.cancel_valid {l : Ledger} (h : l.valid) : l.cancel.valid := by
  simp [valid, cancel] at *
  omega

theorem Ledger.deliver_valid {l : Ledger} (h : l.valid) (a : Option Answer) :
    (l.deliver a).valid := by
  unfold deliver
  split
  · rename_i ha
    match a with
    | none => exact h
    | some .decline | some .connect =>
      simp [valid, cancel, ha] at h ⊢
      omega
  · exact h

@[simp] theorem Ledger.deliver_asked (l : Ledger) (a : Option Answer) :
    (l.deliver a).asked = l.asked := by
  unfold deliver
  split
  · match a with
    | none | some .decline | some .connect => rfl
  · rfl

structure State where
  book : Ledger := {}
  route : Route := .vacant
  enabled : Bool := true
  ownerPresent : Bool := true
  -- The first matching answer is durable once the reader accepts it.
  inbox : Option Answer := none
  clock : Nat := 0
  sent : Nat := 0
  quietUntil : Nat := 0

def State.request (s : State) (via : Route) : State :=
  if s.enabled && s.route == .vacant && s.inbox.isNone && s.clock >= s.quietUntil then
    { s with
      route := via, sent := s.clock, quietUntil := s.clock + 30000
      book := s.book.issue, ownerPresent := true }
  else s

def State.drain (s : State) : State :=
  let b := s.book.deliver s.inbox
  let next := if s.book.awaiting && decide (s.inbox = some .decline)
              then max s.quietUntil (s.clock + 90000) else s.quietUntil
  { s with book := if s.enabled then b else b.cancel, inbox := none, quietUntil := next }

def step (s : State) : Event → State
  | .ask => s.request .vacant
  | .dht => s.request .dialing
  | .read a =>
    if s.enabled && s.book.awaiting && s.clock < s.sent + 30000 && s.inbox.isNone then
      { s with inbox := some a }
    else s
  | .other => s -- Same relay, different target port.
  | .drain => s.drain
  | .eof => { s with enabled := false, ownerPresent := false }
  | .withdraw => { s with enabled := false }
  | .reopen | .enable => { s with enabled := true }
  | .later seconds => { s with clock := s.clock + seconds * 1000 }
  | .syn =>
    if s.route == .dialing || s.route == .vacant then { s with route := .accepting }
    else s
  | .utp =>
    match s.route with
    | .dialing => { s with route := .outbound, book := s.book.cancel }
    | .accepting => { s with route := .incoming }
    | _ => s
  | .tcp =>
    if s.route == .dialing then { s with route := .tcp, book := s.book.cancel }
    else s

def run (s : State) (events : List Event) : State := events.foldl step s

theorem step_valid (s : State) (e : Event) (h : s.book.valid) : (step s e).book.valid := by
  cases e <;> simp only [step, State.request, State.drain] <;> (try split) <;>
    first | exact h | exact Ledger.issue_valid h | exact Ledger.cancel_valid h |
      exact Ledger.deliver_valid h _ | exact Ledger.cancel_valid (Ledger.deliver_valid h _)

/-- This covers arbitrary histories, including retries, duplicate replies,
    late control messages and either direction winning the target slot. -/
theorem accounting (es : List Event) : (run {} es).book.valid := by
  suffices ∀ s : State, s.book.valid → (run s es).book.valid from this {} (by simp [Ledger.valid])
  induction es with
  | nil => exact fun _ h => h
  | cons e _ ih => exact fun s h => ih (step s e) (step_valid s e h)

def delay : Event → Nat
  | .later seconds => seconds * 1000
  | _ => 0

def elapsed (es : List Event) : Nat := (es.map delay).sum

theorem hold_step (s : State) (e : Event) (h : s.clock < s.quietUntil) :
    (step s e).clock = s.clock + delay e ∧
    s.quietUntil ≤ (step s e).quietUntil ∧
    (step s e).book.asked = s.book.asked := by
  have wait : ¬s.clock ≥ s.quietUntil := by omega
  cases e <;> simp [step, delay, State.request, State.drain, wait] <;>
    (repeat' first | split | simp [Ledger.cancel, Nat.le_max_left])

/-- A reconnect, a new capability advertisement or a repeated hint cannot
    shorten a pair's quiet period. The claim is independent of the traces below. -/
theorem quiet (s : State) (es : List Event) (h : s.clock + elapsed es < s.quietUntil) :
    (run s es).book.asked = s.book.asked := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    have time : elapsed (e :: es) = delay e + elapsed es := by simp [elapsed]
    obtain ⟨clock, bound, count⟩ := hold_step s e (by omega)
    exact (ih (step s e) (by omega)).trans count

/-- Committing a matched refusal protects the next 90 seconds, even if the
    reader already reached EOF or decoded an extension withdrawal. -/
theorem after_refusal (s : State) (es : List Event) (pending : s.book.awaiting)
    (received : s.inbox = some .decline) (soon : elapsed es < 90000) :
    (run s.drain es).book.asked = s.book.asked := by
  have cooldown : s.clock + 90000 ≤ s.drain.quietUntil := by
    simp [State.drain, pending, received, Nat.le_max_right]
  have rest : s.drain.clock + elapsed es < s.drain.quietUntil := by
    change s.clock + elapsed es < _
    omega
  rw [quiet _ _ rest]
  simp [State.drain, Ledger.cancel]
  split <;> simp

def State.introduced (s : State) : Bool :=
  s.book.confirmed && decide (s.route = .incoming ∨ s.route = .outbound)

/-- In the solicited races covered here, any success needs a matched reply
    and a completed uTP greeting. A TCP fallback cannot earn that credit. -/
theorem evidence (es : List Event) (h : (run {} es).introduced) :
    let s := run {} es
    s.book.matched > 0 ∧ (s.route = .incoming ∨ s.route = .outbound) := by
  have enough := (accounting es).2.1
  simp [State.introduced] at h
  rw [h.1] at enough
  exact ⟨enough, h.2⟩

def observe (s : State) : String :=
  let introduced := s.introduced
  let credited := introduced && s.ownerPresent
  let direct := s.route == .tcp || (s.route == .outbound && !introduced)
  let held := s.route == .vacant && s.book.awaiting && s.clock < s.sent + 1500
  s!"asked={s.book.asked} wire={s.book.asked} refused={s.book.refused} matched={s.book.matched}" ++
    s!" introduced={introduced.toNat} credited={credited.toNat} direct={direct.toNat} held={held.toNat}"

def render : Event → String
  | .ask => "ask" | .dht => "dht" | .syn => "syn" | .utp => "utp" | .tcp => "tcp"
  | .read .decline => "decline" | .read .connect => "connect" | .other => "other"
  | .eof => "eof" | .withdraw => "withdraw" | .drain => "drain"
  | .reopen => "reopen" | .enable => "enable" | .later sec => s!"later{sec}"

private def refusals : List (List Event) := Id.run do
  let mut traces := []
  for start in [Event.ask, .dht] do
    for frames in [[Event.read .decline], [.other], [.read .decline, .read .decline]] do
      let sent := [start] ++ frames
      traces := traces ++ [sent, sent ++ [.drain]]
      if start matches .ask then
        for sec in [29, 45, 95] do
          traces := traces ++ [sent ++ [.drain, .later sec, .ask]]
      for (stop, restart) in [(Event.eof, Event.reopen), (.withdraw, .enable)] do
        for timing in [[stop, .drain], [.drain, stop, .drain]] do
          let committed := sent ++ timing
          traces := traces ++ [committed]
          if start matches .ask then
            for sec in [29, 45, 95] do
              traces := traces ++ [committed ++ [restart, .later sec, .ask]]
          else
            for win in [Event.utp, .tcp] do
              traces := traces ++ [committed ++ [win]]
  return traces

private def connections : List (List Event) := Id.run do
  let mut traces := [[Event.ask], [.dht], [.ask, .later 1], [.ask, .later 2]]
  for start in [Event.dht, .ask] do
    let accepted := [start, Event.syn]
    traces := traces ++ [accepted, accepted ++ [.utp]]
    for intro in [[Event.read .connect], [.read .connect, .read .connect]] do
      for handling in [[Event.drain], [.eof, .drain], [.withdraw, .drain],
                       [.eof, .drain, .reopen]] do
        let replies := intro ++ handling
        traces := traces ++ [accepted ++ replies, accepted ++ replies ++ [.utp],
                             accepted ++ [.utp] ++ replies]
        if start matches .dht then
          let race := [start] ++ replies
          traces := traces ++ [race, race ++ [.utp], race ++ [.tcp], race ++ [.syn, .utp]]
  for win in [Event.utp, .tcp] do
    traces := traces ++ [[.dht, win], [.dht, win, .read .connect, .drain]]
  return traces

def cases : List (String × String) :=
  (refusals ++ connections).map fun trace =>
    (String.intercalate " " (trace.map render), observe (run {} trace))

end Swarm.Rendezvous
