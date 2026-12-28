import Std

/-! A shared disk budget is a FIFO prefix of outstanding requests.
    The same contract covers positive piece sizes and unit worker slots.
    There is no distinction between a grant awaiting collection and one
    already in use. Both consume capacity until retired. -/
namespace Swarm.Resources

structure Job where
  owner : String
  extra : Nat

def Job.units (j : Job) := j.extra + 1

def cost : List Job → Nat
  | [] => 0
  | x :: xs => x.units + cost xs

def fit : Nat → List Job → List Job
  | _, [] => []
  | budget, x :: xs =>
    if x.units ≤ budget then x :: fit (budget - x.units) xs else []

-- The oldest request always makes progress, including a single piece
-- larger than the entire budget. Every other request must fit.
def admitted (budget : Nat) : List Job → List Job
  | [] => []
  | x :: xs => x :: fit (budget - x.units) xs

private theorem fit_bounds (budget : Nat) (jobs : List Job) :
    fit budget jobs <+: jobs ∧ cost (fit budget jobs) ≤ budget := by
  induction jobs generalizing budget with
  | nil => simp [fit, cost]
  | cons x xs ih =>
    obtain ⟨ordered, bound⟩ := ih (budget - x.units)
    rw [fit]
    split
    · exact ⟨(List.prefix_cons_inj x).mpr ordered, by rw [cost]; omega⟩
    · simp [cost]

/-- Every outstanding queue is served in order and within budget, except
    that one oversized request can progress alone. -/
theorem fifo_limit (budget : Nat) (jobs : List Job) :
    admitted budget jobs <+: jobs ∧
    (cost (admitted budget jobs) ≤ budget ∨
      ∃ x, admitted budget jobs = [x] ∧ budget < x.units) := by
  cases jobs with
  | nil => simp [admitted, cost]
  | cons x xs =>
    obtain ⟨ordered, bound⟩ := fit_bounds (budget - x.units) xs
    rw [admitted]
    refine ⟨(List.prefix_cons_inj x).mpr ordered, ?_⟩
    by_cases large : budget < x.units
    · right
      refine ⟨x, ?_, large⟩
      rw [Nat.sub_eq_zero_of_le (Nat.le_of_lt large)]
      cases xs <;> simp [fit, Job.units]
    · left; rw [cost]; omega

private theorem fit_all (budget : Nat) (xs rest : List Job) (h : cost xs ≤ budget) :
    xs <+: fit budget (xs ++ rest) := by
  induction xs generalizing budget with
  | nil => exact List.nil_prefix
  | cons x xs ih =>
    rw [cost] at h
    rw [List.cons_append, fit, ite_eq_left (by omega), List.prefix_cons_inj]
    exact ih _ (by omega)

/-- No longer FIFO prefix could fit. This permits free bytes only when the
    queue is exhausted or the next request cannot fit. -/
theorem maximal (budget : Nat) (jobs xs : List Job)
    (ordered : xs <+: jobs) (fits : cost xs ≤ budget) :
    xs <+: admitted budget jobs := by
  obtain ⟨rest, rfl⟩ := ordered
  cases xs with
  | nil => exact List.nil_prefix
  | cons x xs =>
    rw [cost] at fits
    rw [List.cons_append, admitted, List.prefix_cons_inj]
    exact fit_all _ _ _ (by omega)

inductive Event where
  | submit (job : Job)
  | retire (owner : String)
  | poll

def step (jobs : List Job) : Event → List Job
  | .submit job => jobs ++ [job]
  | .retire owner => jobs.filter (·.owner != owner)
  | .poll => jobs

def token : Event → String
  | .submit j => j.owner ++ toString j.units
  | .retire owner => "-" ++ owner
  | .poll => "?"

def exampleCase (kind : String) (cap : Nat) (events : List Event) : String × String :=
  let jobs := events.foldl step []
  let active := admitted cap jobs
  let ready := ["A", "B", "C", "D"].filter fun id => active.any (·.owner == id)
  (s!"{kind}:{cap} " ++ String.intercalate " " (events.map token),
   s!"{cost active}/{jobs.length - active.length}/" ++
     if ready.isEmpty then "-" else String.join ready)

open Event

-- Exercise cancellation at the head, middle and tail, a producer taking a
-- second turn, and collection or cancellation on either side of a handoff.
def family (kind : String) (cap a b : Nat) : List (String × String) :=
  let start := [submit ⟨"A", a⟩, submit ⟨"B", b⟩, submit ⟨"C", 0⟩]
  let d := submit ⟨"D", 0⟩
  let ra := retire "A"
  let rb := retire "B"
  let rc := retire "C"
  let rd := retire "D"
  let again := submit ⟨"A", 0⟩
  let tails := [[], [poll], [ra], [rb], [rc], [ra, poll], [ra, rb], [rb, ra],
    [d], [d, rb], [d, rc], [d, ra], [d, ra, rb], [d, ra, poll, rb],
    [d, ra, again, rb], [d, ra, again, rc, poll, rb],
    [d, ra, again, rb, rc, rd], [d, rb, rc, poll, ra, rd]]
  tails.map fun tail => exampleCase kind cap (start ++ tail)

def cases : List (String × String) :=
  let pending := [0, 1, 2, 4].flatMap fun cap =>
    [0, 1, 3].flatMap fun a => [0, 1, 3].flatMap fun b => family "pending" cap a b
  let workers := ["verify", "write"].flatMap fun kind =>
    [1, 2, 3].flatMap fun cap => family kind cap 0 0
  pending ++ workers

end Swarm.Resources
