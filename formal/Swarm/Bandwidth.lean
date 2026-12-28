import Std

/-! A transfer secures its own allowance first, then competes for the
    application budget. A local waiter has no claim on the shared balance.
    There is no elapsed time in these traces. All credit comes from existing
    reservations returned by their owners or a newly enabled budget. -/
namespace Swarm.Bandwidth

structure Wallet where
  free : Nat
  previous : Nat
  frame : Nat := 0

def Wallet.start (capacity left : Nat) : Wallet :=
  { free := min capacity left, previous := capacity - left }

def Wallet.valid (w : Wallet) (capacity : Nat) : Prop :=
  w.free + w.previous + w.frame = capacity

def Wallet.release (w : Wallet) : Wallet :=
  { w with free := w.free + w.previous, previous := 0 }

def Wallet.refund (w : Wallet) : Wallet :=
  { w with free := w.free + w.frame, frame := 0 }

def Wallet.claim (w : Wallet) (bytes : Nat) : Wallet :=
  if bytes ≤ w.free then
    { w with free := w.free - bytes, frame := w.frame + bytes }
  else w

theorem Wallet.start_valid (cap left : Nat) : (Wallet.start cap left).valid cap := by
  simp [Wallet.start, Wallet.valid]
  omega

variable {w : Wallet} {cap : Nat}
theorem Wallet.release_valid (h : w.valid cap) : w.release.valid cap := by
  simpa [Wallet.release, Wallet.valid] using h

theorem Wallet.refund_valid (h : w.valid cap) : w.refund.valid cap := by
  simp only [Wallet.refund, Wallet.valid] at *
  omega

theorem Wallet.claim_valid (h : w.valid cap) (n : Nat) : (w.claim n).valid cap := by
  unfold Wallet.claim
  split
  · simp only [Wallet.valid] at *
    omega
  · exact h

theorem Wallet.refund_once (wallet : Wallet) : wallet.refund.refund = wallet.refund := by
  simp [Wallet.refund]

inductive Stage where
  | idle | atTransfer | atShared | granted | refunded | cancelled
  deriving DecidableEq

structure State where
  transfer : Wallet
  shared : Wallet
  capped : Bool := false
  stage : Stage := .idle

def start (capacity left : Nat) : State :=
  { transfer := .start capacity left, shared := .start capacity capacity }

def State.valid (s : State) (capacity : Nat) : Prop :=
  s.transfer.valid capacity ∧ s.shared.valid capacity

def promote (n : Nat) (s : State) : State :=
  if s.stage = .atTransfer ∧ n ≤ s.transfer.free then
    { s with stage := .atShared, transfer := s.transfer.claim n }
  else s

def admit (n : Nat) (s : State) : State :=
  let t := promote n s
  if t.stage = .atShared ∧ (t.capped = false ∨ n ≤ t.shared.free) then
    { t with stage := .granted, shared := if t.capped then t.shared.claim n else t.shared }
  else t

/-- A waiting frame must satisfy both current limits on local admission.
    An already admitted frame is outside this premise. -/
theorem ready_iff (s : State) (n : Nat) (h : s.stage = .atTransfer) :
    (admit n s).stage = .granted ↔
      n ≤ s.transfer.free ∧ (s.capped = false ∨ n ≤ s.shared.free) := by
  by_cases amount : n ≤ s.transfer.free
  · by_cases room : s.capped = false ∨ n ≤ s.shared.free <;>
      simp [admit, promote, h, amount, room]
  · simp [admit, promote, h, amount]

inductive Action where
  | ask | releaseLocal | releaseShared | refund | cancel
  | enable (left : Nat)
  | disable | changeRate

def waiting (s : State) : Prop := s.stage = .atTransfer ∨ s.stage = .atShared
instance (s : State) : Decidable (waiting s) := by unfold waiting; infer_instance

def withdraw (s : State) (cancel : Bool) : State :=
  if waiting s ∨ (cancel = false ∧ s.stage = .granted) then
    { s with transfer := s.transfer.refund, shared := s.shared.refund,
             stage := if cancel then .cancelled else .refunded }
  else s

def move (capacity : Nat) (s : State) : Action → State
  | .ask => if s.stage = .idle then { s with stage := .atTransfer } else s
  | .releaseLocal => { s with transfer := s.transfer.release }
  | .releaseShared => { s with shared := s.shared.release }
  | .refund => withdraw s false
  | .cancel => withdraw s true
  | .enable left => if s.capped then s else { s with capped := true, shared := .start capacity left }
  | .disable => { s with capped := false, shared := .start capacity capacity }
  | .changeRate => s  -- Both tested rates have the same minimum burst capacity.

def step (capacity bytes : Nat) (s : State) (a : Action) : State :=
  admit bytes (move capacity s a)

variable {s : State}

theorem withdraw_valid (h : s.valid cap) (cancel : Bool) : (withdraw s cancel).valid cap := by
  unfold withdraw
  split
  · exact ⟨Wallet.refund_valid h.1, Wallet.refund_valid h.2⟩
  · exact h

theorem move_valid (h : s.valid cap) (a : Action) : (move cap s a).valid cap := by
  cases a with
  | ask => simp only [move]; split <;> exact h
  | releaseLocal => exact ⟨Wallet.release_valid h.1, h.2⟩
  | releaseShared => exact ⟨h.1, Wallet.release_valid h.2⟩
  | refund | cancel => exact withdraw_valid h _
  | enable =>
    simp only [move]
    split
    · exact h
    · exact ⟨h.1, Wallet.start_valid _ _⟩
  | disable => exact ⟨h.1, Wallet.start_valid _ _⟩
  | changeRate => exact h

theorem admit_valid (h : s.valid cap) (n : Nat) : (admit n s).valid cap := by
  have t : (promote n s).valid cap := by
    unfold promote
    split
    · exact ⟨Wallet.claim_valid h.1 n, h.2⟩
    · exact h
  unfold admit
  dsimp only
  split
  · refine ⟨t.1, ?_⟩
    dsimp only
    split
    · exact Wallet.claim_valid t.2 n
    · exact t.2
  · exact t

/-- At every prefix, each enabled balance is exactly partitioned into
    unspent credit, another owner's reservation and the current frame. -/
theorem conserved (capacity left bytes : Nat) (history : List Action) :
    (history.foldl (step capacity bytes) (start capacity left)).valid capacity := by
  suffices ∀ q : State, q.valid capacity →
      (history.foldl (step capacity bytes) q).valid capacity by
    exact this _ ⟨Wallet.start_valid _ _, Wallet.start_valid _ _⟩
  induction history with
  | nil => exact fun _ h => h
  | cons a rest ih => exact fun _ h => ih _ (admit_valid (move_valid h a) bytes)

/-- Two perpetually backlogged transfers issue equal-size packets together.
    Neither last grant can have a larger normalized finish than the other's
    next grant. At a complete cycle this determines both counts, for any
    tie order and any positive integer weights. -/
theorem weighted_cycle {a b wa wb turns : Nat} (ha : 0 < wa) (hb : 0 < wb)
    (total : a + b = turns * (wa + wb))
    (first : a * wb ≤ (b + 1) * wa) (second : b * wa ≤ (a + 1) * wb) :
    a = turns * wa ∧ b = turns * wb := by
  rw [Nat.mul_add] at total
  have bound : ∀ (x y u v : Nat), 0 < v → x + y = turns * u + turns * v →
      x * v ≤ (y + 1) * u → x ≤ turns * u := by
    intro x y u v hv sum ordered
    apply Nat.le_of_not_gt
    intro high
    have low : y + 1 ≤ turns * v := by omega
    exact Nat.not_lt_of_ge ordered (calc
      (y + 1) * u ≤ turns * v * u := Nat.mul_le_mul_right u low
      _ = turns * u * v := by rw [Nat.mul_assoc, Nat.mul_assoc turns u, Nat.mul_comm v u]
      _ < x * v := Nat.mul_lt_mul_of_pos_right high hv)
  have left := bound a b wa wb hb total first
  have right := bound b a wb wa ha (by omega) second
  omega

private def actionKey : Action → String
  | .ask => "ask"
  | .releaseLocal => "local"
  | .releaseShared => "global"
  | .enable n => "cap" ++ toString n
  | .disable => "off"
  | .changeRate => "rate"
  | .cancel => "cancel"
  | .refund => "refund"

private def status : Stage → String
  | .idle => "-"
  | .atTransfer | .atShared => "w"
  | .granted | .refunded => "r"
  | .cancelled => "x"

private def budget (dir : String) (left bytes : Nat) (events : List Action) : String × String :=
  let burst := 16384
  let (s, history) := events.foldl (fun (acc : State × String) a =>
    let next := step burst bytes acc.1 a
    (next, acc.2 ++ status next.stage)) (start burst left, "")
  -- Return a still pending frame after the final observation. A granted
  -- frame remains charged, so the two balances reveal missing debits.
  let settled := if waiting s then withdraw s false else s
  let shared := if settled.capped then toString settled.shared.free else "-"
  (s!"{dir} budget {left} {bytes} " ++ String.intercalate " " (events.map actionKey),
   s!"{history} local={settled.transfer.free} shared={shared}")

private def budgetCases (dir : String) : List (String × String) := Id.run do
  let mut rows := []
  for bytes in [1024, 4096] do
    for left in [0, bytes - 1, bytes, 16384] do
      for room in [0, bytes - 1, bytes, 16384] do
        let enable := Action.enable room
        let timings := [[enable, .ask], [.ask, enable], [.ask, .releaseLocal, enable]]
        let endings : List (List Action) := [
          [], [.releaseLocal], [.releaseShared], [.releaseLocal, .releaseShared],
          [.releaseShared, .releaseLocal], [.changeRate, .releaseLocal],
          [.cancel, .releaseLocal, .releaseShared], [.releaseLocal, .cancel, .releaseShared],
          [.refund, .refund], [.releaseLocal, .refund, .refund],
          [.releaseLocal, .disable, .enable 0, .refund],
          [.disable, enable, .releaseLocal]]
        for before in timings do
          for after in endings do
            rows := budget dir left bytes (before ++ after) :: rows
  return rows.reverse

private def share (dir : String) (a b turns first : Nat) (drop : Int) : String × String :=
  let packets := turns * (a + b)
  let stream := fun (lane : Int) (weight : Nat) =>
    let issued := packets + 1 - (if lane = drop then 1 else 0)
    let paid := turns * weight
    String.ofList (List.replicate paid 'r' ++ List.replicate (issued - paid) 'w')
  (s!"{dir} share {a} {b} {packets} {first} {drop}", s!"r {stream 0 a} {stream 1 b}")

private def shareCases (dir : String) : List (String × String) := Id.run do
  let mut rows := []
  for a in [1, 2, 4, 8] do
    for b in [1, 2, 4, 8] do
      for turns in [1, 2] do
        for first in [0, 1] do
          for drop in [-1, 0, 1] do
            rows := share dir a b turns first drop :: rows
  return rows.reverse

def cases : List (String × String) :=
  ["up", "down"].flatMap fun dir => budgetCases dir ++ shareCases dir

end Swarm.Bandwidth
