import Std

/-! A single-tracker magnet, one swarm, no dialing yet. The evidence that
a tracker returned an endpoint survives deduplication and metadata arrival.
We observe a set of dial candidates, independent of heap order or priority. -/
namespace Swarm.Magnet

inductive Source where
  | tracker | dht | pex
  deriving DecidableEq

inductive Endpoint where
  | a | b
  deriving DecidableEq

abbrev Referral := Source × Endpoint

def eligible (restricted : Bool) (atPeer : Endpoint) (r : Referral) : Bool :=
  r.2 == atPeer && (!restricted || r.1 == .tracker)

def retained (restricted : Bool) (seen : List Referral) (atPeer : Endpoint) : Bool :=
  seen.any (eligible restricted atPeer)

/-- Evidence is cumulative. In a private swarm the exact tracker endpoint
    is necessary and sufficient, even in a long sequence of other referrals. -/
theorem private_iff (xs : List Referral) (p : Endpoint) :
    retained true xs p = true ↔ (.tracker, p) ∈ xs := by
  simp only [retained, List.any_eq_true]
  constructor
  · rintro ⟨⟨s, q⟩, h, ok⟩
    simp [eligible] at ok
    obtain ⟨rfl, rfl⟩ := ok
    exact h
  · intro h
    exact ⟨(.tracker, p), h, by simp [eligible]⟩

/-- All arrival orders have the same legal candidates when no dial,
    capacity eviction, or change of tracker intervenes. -/
theorem order_independent {xs ys : List Referral} (h : xs.Perm ys)
    (restricted : Bool) (p : Endpoint) : retained restricted xs p = retained restricted ys p := by
  apply Bool.eq_iff_iff.mpr
  simp only [retained, List.any_eq_true]
  exact ⟨fun ⟨x, hx, e⟩ => ⟨x, h.mem_iff.mp hx, e⟩, fun ⟨x, hx, e⟩ => ⟨x, h.mem_iff.mpr hx, e⟩⟩

private def token (r : Referral) : String :=
  let source := match r.1 with
    | .tracker => "tracker"
    | .dht => "dht"
    | .pex => "pex"
  source ++ (if r.2 == .a then "A" else "B")

private def histories : Nat → List (List Referral)
  | 0 => [[]]
  | n+1 => (histories n).flatMap fun xs =>
      [Source.tracker, .dht, .pex].flatMap fun s => [Endpoint.a, .b].map fun p => (s, p) :: xs

/-- Reveal metadata at every cut of every zero-to-three-report history. -/
def cases : List (String × String) :=
  (List.range 4).flatMap fun n => (histories n).flatMap fun xs =>
    [false, true].flatMap fun restricted =>
      let key := if restricted then "private" else "public"
      let reports := xs.map token
      let answer := [Endpoint.a, .b].map fun p => if retained restricted xs p then "1" else "0"
      (List.range (n+1)).map fun cut =>
        (String.intercalate " " (reports.take cut ++ [key] ++ reports.drop cut),
         String.join answer)

end Swarm.Magnet
