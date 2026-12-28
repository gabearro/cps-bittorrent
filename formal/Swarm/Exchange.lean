import Std

/-! BEP 11 from one recipient's point of view. A single established endpoint
    can be added, refreshed with new flags, or withdrawn. Connection policy
    and local torrent completion are irrelevant to the remote facts. -/
namespace Swarm.Exchange

structure Remote where
  prefersEncryption : Bool
  utp : Bool
  outgoing : Bool
  complete : Bool := false
  uploadOnly : Bool := false
  listening : Bool := true
  connected : Bool := true

def offer (p : Remote) : Option Nat :=
  if p.connected && (p.outgoing || p.utp || p.listening) then
    some ((if p.prefersEncryption then 1 else 0) +
          (if p.complete || p.uploadOnly then 2 else 0) +
          (if p.utp then 4 else 0) +
          (if p.outgoing then 16 else 0))
  else none

/-- The two low bits reflect the remote facts for every transport and
    direction, including changes while a connection stays open. -/
theorem preference_and_inventory (p : Remote) (flags : Nat) (sent : offer p = some flags) :
    (flags % 2 = 1 ↔ p.prefersEncryption) ∧
    ((flags / 2) % 2 = 1 ↔ (p.complete || p.uploadOnly)) := by
  unfold offer at sent
  split at sent
  · have eq := Option.some.inj sent
    subst flags
    generalize (p.complete || p.uploadOnly) = seed
    cases seed <;> cases p.prefersEncryption <;> cases p.utp <;> cases p.outgoing <;> decide
  · contradiction

inductive Delta where
  | quiet
  | add (flags : Nat)
  | drop
  deriving DecidableEq

structure Recipient where
  known : Option Nat := none
  due : Nat := 0

def announce (r : Recipient) (now : Nat) (wanted : Option Nat) : Delta :=
  if now < r.due ∨ r.known = wanted then .quiet
  else match wanted with
    | none => .drop
    | some flags => .add flags

def receive (r : Recipient) (now : Nat) : Delta → Recipient
  | .quiet => r
  | .drop => ⟨none, now + 60⟩
  | .add flags => ⟨some flags, now + 60⟩

/-- After a permitted update the recipient's knowledge is exact, even
    when several changes happened between opportunities to send. -/
theorem synchronized (r : Recipient) (now : Nat) (wanted : Option Nat)
    (ready : r.due ≤ now) :
    (receive r now (announce r now wanted)).known = wanted := by
  by_cases same : r.known = wanted
  · simp [announce, same, receive]
  · cases wanted <;> simp [announce, Nat.not_lt_of_le ready, same, receive]

/-- After a send, even a different recommendation must wait a full minute. -/
theorem pacing (r : Recipient) (now later : Nat) (a b : Option Nat)
    (short : later < now + 60) (sent : announce r now a ≠ .quiet) :
    r.due ≤ now ∧ announce (receive r now (announce r now a)) later b = .quiet := by
  have allowed : ¬(now < r.due ∨ r.known = a) := by
    intro h
    exact sent (by simp [announce, h])
  refine ⟨Nat.le_of_not_lt (fun h => allowed (.inl h)), ?_⟩
  cases a <;> simp [announce, allowed, receive, short]

inductive Event where
  | full | firstPiece | all | finish | upload | resume | leave | listen | unlisten
  | poll (seconds : Nat)

private def Event.word : Event → String
  | .full => "full"
  | .firstPiece => "partial"
  | .all => "all"
  | .finish => "finish"
  | .upload => "upload"
  | .resume => "resume"
  | .leave => "leave"
  | .listen => "listen"
  | .unlisten => "unlisten"
  | .poll t => "@" ++ toString t

/-- Two pieces. A final HAVE follows a bitfield with the first piece set. -/
private def replay (p : Remote) (r : Recipient) : List Event → List Delta
  | [] => []
  | .poll t :: rest =>
    let change := announce r t (offer p)
    change :: replay p (receive r t change) rest
  | event :: rest =>
    let next := match event with
      | .full | .all | .finish => {p with complete := true}
      | .firstPiece => {p with complete := false}
      | .upload => {p with uploadOnly := true}
      | .resume => {p with uploadOnly := false}
      | .leave => {p with connected := false}
      | .listen => {p with listening := true}
      | .unlisten => {p with listening := false}
      | .poll _ => p
    replay next r rest

private def scenario (seed prefer ipv6 : Bool) (p : Remote) (events : List Event) :
    String × String :=
  let family := if ipv6 then "6" else "4"
  let setup := [if seed then "seed" else "down", if prefer then "prefer" else "plain",
    (if p.utp then "utp" else "tcp") ++ family, if p.outgoing then "out" else "in",
    if p.prefersEncryption then "e1" else "e0"]
  let describe : Delta → String
    | .quiet => "none"
    | .drop => family ++ ":6881-"
    | .add flags => family ++ ":6881+" ++ toString flags
  (String.intercalate " " (setup ++ events.map Event.word),
    String.intercalate " " ((replay p {} events).map describe))

private def histories : List (List Event) :=
  [[.firstPiece, .poll 0], [.full, .poll 0], [.all, .poll 0],
   [.firstPiece, .finish, .poll 0],
   [.firstPiece, .poll 0, .finish, .poll 59, .poll 60, .leave, .poll 120],
   [.firstPiece, .poll 0, .upload, .poll 60, .resume, .poll 120],
   [.firstPiece, .poll 0, .upload, .resume, .poll 60],
   [.firstPiece, .poll 0, .unlisten, .poll 60, .listen, .poll 120],
   [.firstPiece, .poll 0, .leave, .poll 59, .poll 60, .poll 120]]

def cases : List (String × String) :=
  let choices := [false, true]
  choices.flatMap fun ipv6 =>
    choices.flatMap fun outgoing =>
      choices.flatMap fun utp =>
        let remote : Remote := {prefersEncryption := false, utp, outgoing}
        let inventory := choices.flatMap fun seed =>
          histories.map (scenario seed false ipv6 remote)
        let preferences := [(false, true), (true, false), (true, true)].map fun (localPref, e) =>
          scenario false localPref ipv6 {remote with prefersEncryption := e} [.firstPiece, .poll 0]
        inventory ++ preferences

end Swarm.Exchange
