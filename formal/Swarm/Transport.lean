import Std

namespace Swarm.Transport

/- A flight is an ordered list of packet lengths. Packet identities start at
   one and remain absolute until the observation is put on the wire. In these
   short flights every gap fits a SACK and all arrivals fit the receiver.
   An arrival history may have gaps, duplicates and a premature FIN. -/
def ready (order seen : List Nat) : List Nat :=
  order.takeWhile (fun i => seen.contains i)

/-- Any extension of the set of arrivals preserves the entire readable
    prefix, even when the new arrivals fill several gaps at once. -/
theorem ready_extends (order : List Nat) {old new : List Nat} (h : old ⊆ new) :
    ready order old <+: ready order new := by
  induction order with
  | nil => simp [ready]
  | cons i tail ih =>
    by_cases found : i ∈ old
    · simpa [ready, List.takeWhile_cons, found, h found] using ih
    · simp [ready, List.takeWhile_cons, found]

theorem ready_has_no_duplicates {order : List Nat} (seen : List Nat)
    (h : order.Nodup) : (ready order seen).Nodup :=
  h.sublist (List.takeWhile_prefix _).sublist

def weight (sizes : List Nat) (ids : List Nat) : Nat :=
  (ids.map (fun i => sizes.getD (i - 1) 0)).sum

def covered (ids seen : List Nat) := ids.filter (fun i => seen.contains i)
def missing (ids seen : List Nat) := ids.filter (fun i => !seen.contains i)

/-- Cumulative and selective acknowledgments partition a flight by identity.
    A repeated report cannot create credit, even for unequal packet sizes. -/
theorem flight_conservation (sizes ids seen : List Nat) :
    weight sizes (covered ids seen) + weight sizes (missing ids seen) =
      weight sizes ids := by
  induction ids with
  | nil => simp [covered, missing, weight]
  | cons i ids ih =>
    by_cases h : i ∈ seen <;>
      simp [covered, missing, weight, h] at ih ⊢ <;> omega

private def csv (ns : List Nat) : String :=
  if ns.isEmpty then "-" else String.intercalate "," (ns.map toString)

private def runs (sizes ids : List Nat) : String :=
  if ids.isEmpty then "-" else String.intercalate "," <|
    ids.map (fun i => s!"{i}x{sizes.getD (i - 1) 0}")

private def wire (start i : Nat) : Nat := (start + 65535 + i) % 65536

private def trace (kind : String) (start : Nat) (sizes arrivals : List Nat)
    (reports : List Nat := []) (drain : Bool := false) : String :=
  let ds := arrivals.map (fun i => if i == sizes.length + 1 then "FIN" else s!"D{i}")
  let reads := if drain then ["READ"] else []
  let acks := reports.map (fun i => s!"A{i}")
  String.intercalate " " ([kind, toString start, csv sizes] ++ ds ++ reads ++ acks)

/- FIN is the slot immediately after the flight. Its arrival alone cannot
   release bytes or end the stream while any DATA before it is missing. -/
private def receiveCase (start : Nat) (sizes arrivals : List Nat) : String × String :=
  let data := List.range' 1 sizes.length
  let fin := sizes.length + 1
  let order := data ++ [fin]
  let prefixIds := ready order arrivals
  let later := covered (order.drop prefixIds.length) arrivals
  let sack := csv (later.map (wire start))
  let free := 4096 - weight sizes (covered data arrivals)
  let eof := if prefixIds.contains fin then 1 else 0
  let delivered := runs sizes (ready data arrivals)
  (trace "rx" start sizes arrivals,
   s!"data={delivered} ack={wire start prefixIds.length} sack={sack} free={free} eof={eof}")

/- Report j covers the set of the first j arrivals. Narrow flights let a
   single report describe every received packet. A replay conveys the same
   evidence. At most three simultaneous repairs are needed in these cases. -/
private def repairs (ids arrivals reports : List Nat) : List Nat :=
  ids.filter fun i => reports.any fun j =>
    let seen := arrivals.take j
    !seen.contains i && ((covered ids seen).filter (· > i)).length >= 3

/-- A pause or reopening is a snapshot, not an increment. Delivery order
    cannot change the newest snapshot for any number of reports. -/
theorem newest_invariant {xs ys : List Nat} (h : xs.Perm ys) :
    xs.foldl max 0 = ys.foldl max 0 := by
  apply h.foldl_eq'
  intro x _ y _ z
  omega

private def senderCase (start : Nat) (sizes arrivals reports : List Nat)
    (window := false) (drain := false) : String × String :=
  let ids := List.range' 1 sizes.length
  -- Emission order is known independently of delivery order. With READ,
  -- the extra report immediately after the full flight reopens the window.
  let newest := reports.foldl max 0
  let seen := arrivals.take newest
  let credit := weight sizes (covered ids seen)
  let pending := weight sizes (missing ids seen)
  let accounting := s!"acked={credit} flight={pending}"
  if window then
    let free := if newest > arrivals.length then 1500 else 1500 - credit
    (trace "window" start sizes arrivals reports drain,
     s!"{accounting} window={free} sendable={free - pending}")
  else
    (trace "flight" start sizes arrivals reports,
     s!"{accounting} repair={csv (repairs ids arrivals reports)}")

/- Only the delivery schedule changes. The accepted side writes each byte
   once, and each DATA arrives after the initiator received a SYN reply. -/
private def openingCase (before : Nat) (retry : Bool) (arrivals : List Nat) :
    String × String :=
  let count := arrivals.length
  let sizes := List.replicate count 1
  let ids := List.range' 1 count
  let reply := if retry then "RESYN" else "STATE"
  let writes := List.replicate before "WRITE" ++ [reply] ++
    List.replicate (count - before) "WRITE"
  let events := writes ++ arrivals.map (fun i => s!"D{i}")
  (String.intercalate " " ("open" :: events),
   s!"data={runs sizes (ready ids arrivals)} acked={weight sizes (covered ids arrivals)}")

private def words (alphabet : List Nat) : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => (words alphabet n).flatMap fun w => alphabet.map (fun x => w ++ [x])

private def subsets : List Nat → List (List Nat)
  | [] => [[]]
  | x :: xs => (subsets xs).flatMap fun tail => [tail, x :: tail]

def cases : List (String × String) := Id.run do
  let mut rows := #[]
  for start in [1, 65535] do
    -- All nonempty prefixes up to four arrivals, including repeated FIN.
    for n in [1, 2, 3, 4] do
      for history in words [1, 2, 3, 4] n do
        rows := rows.push (receiveCase start [1, 2, 3] history)
    -- Byte and 32-bit SACK boundaries, then movement of the cumulative edge.
    for history in [[2, 9], [9, 10, 34], [9, 10, 34, 1], [34, 1, 2, 3]] do
      rows := rows.push (receiveCase start (List.replicate 34 1) history)
    for seen in subsets [1, 2, 3, 4, 5, 6] do
      let n := seen.length
      if n == 0 then continue
      for reports in [[n], [n, n], [n, 1], List.range' 1 n] |>.eraseDups do
        rows := rows.push (senderCase start [1, 2, 3, 4, 5, 6] seen reports)
    -- Two DATA exactly fill the permitted 1500-byte low-level buffer.
    -- A1 and A2 have distinct cumulative ACKs. READ and A2 share an ACK.
    for sizes in [[750, 750], [1380, 120]] do
      for reports in [[1], [2], [1, 2], [2, 2], [2, 1]] do
        rows := rows.push (senderCase start sizes [1, 2] reports true)
      for reports in [[3], [2, 3], [1, 2, 3], [3, 2], [3, 1]] do
        rows := rows.push (senderCase start sizes [1, 2] reports true true)
  for n in [1, 2, 3] do
    let packets := List.range' 1 n
    for incoming in [packets, packets.reverse].eraseDups do
      for before in List.range (n + 1) do
        for retry in [false, true] do
          rows := rows.push (openingCase before retry incoming)
  return rows.toList

end Swarm.Transport
