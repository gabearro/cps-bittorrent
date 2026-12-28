import Std

/- A completed write followed by an orderly close is a promise to deliver
   the bytes before EOF, within the retention budget. The opener can still
   be waiting for its first reply. An exact retransmission from that opener
   is the same attempt, even if the accepting application has already left.
   The model uses message identities and a prefix of promised bytes. -/
namespace Swarm.Closing

def admissions (seen : List Nat) : List Nat → Nat
  | [] => 0
  | a :: rest =>
      if a ∈ seen then admissions seen rest
      else 1 + admissions (a :: seen) rest

theorem one_attempt (a : Nat) (retry rest : List Nat)
    (same : ∀ t ∈ retry, t = a) :
    admissions [a] (retry ++ rest) = admissions [a] rest := by
  induction retry with
  | nil => rfl
  | cons t ts ih =>
    have eq := same t (by simp)
    subst t
    simpa [admissions] using ih (by intro x hx; exact same x (by simp [hx]))

def readPrefix (written delivered : List Nat) : List Nat :=
  written.takeWhile fun i => delivered.contains i

def ended (written delivered : List Nat) : Bool :=
  delivered.contains 0 && written.all fun i => delivered.contains i

theorem eof_after_delivery {written delivered : List Nat}
    (h : ended written delivered = true) : readPrefix written delivered = written := by
  unfold ended at h
  induction written with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.all_cons, Bool.and_eq_true] at h
    have tail := ih (by simp only [Bool.and_eq_true]; exact ⟨h.1, h.2.2⟩)
    have here : x ∈ delivered := by simpa using h.2.1
    simpa [readPrefix, List.takeWhile_cons, here] using tail

theorem hole_keeps_route (written delivered : List Nat) (i : Nat)
    (promised : i ∈ written) (lost : i ∉ delivered) : ended written delivered = false := by
  cases h : ended written delivered with
  | false => rfl
  | true =>
    simp [ended, List.all_eq_true] at h
    exact False.elim (lost (h.2 i promised))

private def scenario (start : Nat) (written arrived : List Nat) (action : String)
    (retried : List Nat) : String × String :=
  let packets := arrived.map fun i => if i == 0 then "FIN" else s!"D{i}"
  let input := String.intercalate " " ([toString start, toString written.length, action] ++ packets)
  let read := String.join ((readPrefix written arrived).map toString)
  let eof := ended written arrived
  let n := admissions [] (1 :: retried)
  (input, s!"accepts={n} bytes={read} eof={eof.toNat} retained={(!eof).toNat}")

def cases : List (String × String) := Id.run do
  let mut rows := #[]
  for start in [1, 65535] do
    for n in [0, 1, 2, 3] do
      let written := List.range' 1 n
      -- 0 stands for the final marker, outside the byte identities.
      for history in [written ++ [0], 0 :: written.reverse, written, 0 :: written.drop 1,
                      written.reverse ++ [0], [0, 0] ++ written].eraseDups do
        rows := rows.push (scenario start written history "reply" [])
        rows := rows.push (scenario start written history "before" [1])
        rows := rows.push (scenario start written history "after" [1])
        rows := rows.push (scenario start written history "twice" [1, 1])
      -- A distinct opening can reuse the address and connection ID.
      for fresh in ["new-time", "new-seq"] do
        let count := admissions [] [1, 2]
        rows := rows.push (s!"{start} {n} {fresh}", s!"accepts={count} retained=0")
  return rows.toList

end Swarm.Closing
