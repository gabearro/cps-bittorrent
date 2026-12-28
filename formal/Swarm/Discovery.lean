import Std

/-!
DHT referral contract for a fixed set of endpoints that fit the routing table.
A node key is (address family, id). The only prior evidence at startup is a
cached response with a known age in seconds. Other events are recent and in
chronological order. No routing bucket or lookup algorithm is modeled.
-/
namespace Swarm.Discovery

inductive Family where
  | ipv4 | ipv6
  deriving DecidableEq

inductive Activity where
  | cache (age : Nat)
  | reply
  | ping
  | readOnly
  | timeout
  deriving DecidableEq

structure Event where
  family : Family
  id : Nat
  activity : Activity

/-- Only responses to our own requests establish reachability. -/
def Activity.confirmed : Activity → Bool
  | .reply | .cache _ => true
  | _ => false

/-- A new inbound query may renew a previously responsive endpoint.
    Follow the client's conservative policy of withholding timed-out nodes. -/
def Activity.fresh : Activity → Bool
  | .cache age => decide (age < 900)
  | .reply | .ping => true
  | _ => false

def evidence (h : List Event) (f : Family) (id : Nat) : List Event :=
  h.filter fun e => e.family == f && e.id == id && e.activity != .readOnly

def observed : List Event → List Nat
  | [] => []
  | e :: tail => (observed tail).insert e.id

def eligible (h : List Event) (f : Family) (sender : Nat) : List Nat :=
  (observed h).filter fun id =>
    let events := evidence h f id
    id != sender && events.any (·.activity.confirmed) &&
      events.getLast?.any (·.activity.fresh)

def closer (target a b : Nat) : Bool := decide ((a ^^^ target) ≤ (b ^^^ target))

def referred (h : List Event) (f : Family) (sender target : Nat) : List Nat :=
  ((eligible h f sender).mergeSort (closer target)).take 8

variable {h : List Event} {f : Family} {sender target x y : Nat}

/-- Every referral has a witness in the correct address family for both
    past reachability and recent activity. These may be different events. -/
theorem witnesses (hx : x ∈ referred h f sender target) :
    x ≠ sender ∧
    (∃ e ∈ h, e.family = f ∧ e.id = x ∧ e.activity.confirmed) ∧
    (∃ e ∈ h, e.family = f ∧ e.id = x ∧ e.activity.fresh) := by
  have he := List.mem_mergeSort.mp (List.mem_of_mem_take hx)
  obtain ⟨hsome, hr⟩ := Bool.and_eq_true_iff.mp (List.mem_filter.mp he).2
  obtain ⟨hs, hc⟩ := Bool.and_eq_true_iff.mp hsome
  obtain ⟨c, hcm, hcc⟩ := List.any_eq_true.mp hc
  obtain ⟨r, hrm, hrf⟩ := (Option.any_eq_true _ _).mp hr
  have source : ∀ e ∈ evidence h f x, e ∈ h ∧ e.family = f ∧ e.id = x := by
    intro e hm
    simp [evidence] at hm
    exact ⟨hm.1, hm.2.1.1, hm.2.1.2⟩
  obtain ⟨cm, cf, ci⟩ := source c hcm
  obtain ⟨rm, rf, ri⟩ := source r (List.mem_of_getLast? hrm)
  exact ⟨by simpa using hs, ⟨c, cm, cf, ci, hcc⟩, ⟨r, rm, rf, ri, hrf⟩⟩

/-- Requiring a *recent reply* in all cases would also be incorrect. A
    regular query renews a previously confirmed, still retained contact. -/
theorem renewed (hs : x ≠ sender)
    (confirmed : (evidence h f x).any (·.activity.confirmed)) :
    x ∈ eligible (h ++ [⟨f, x, .ping⟩]) f sender := by
  have extended : evidence (h ++ [⟨f, x, .ping⟩]) f x =
      evidence h f x ++ [⟨f, x, .ping⟩] := by simp [evidence]
  apply List.mem_filter.mpr
  constructor
  · clear extended confirmed
    induction h with
    | nil => simp [observed]
    | cons e events ih => simp [observed, ih]
  · simp [extended, hs, confirmed, Activity.fresh]

theorem observed_unique (history : List Event) : (observed history).Nodup := by
  induction history with
  | nil => simp [observed]
  | cons e events ih =>
    by_cases hmem : e.id ∈ observed events <;> simp [observed, hmem, ih]

/-- Repeated messages do not use up contact slots. -/
theorem full_distinct_reply (h : List Event) (f : Family) (sender target : Nat) :
    (referred h f sender target).Nodup ∧
    (referred h f sender target).length = min 8 (eligible h f sender).length := by
  constructor
  · have unique : (eligible h f sender).Nodup :=
      List.filter_sublist.nodup (observed_unique h)
    exact (List.take_sublist _ _).nodup ((List.mergeSort_perm _ _).symm.nodup unique)
  · simp [referred]

/-- Omitting an eligible contact is legal only if none of the selected
    contacts is farther from the target in XOR distance. -/
theorem nearest (hx : x ∈ referred h f sender target)
    (hy : y ∈ eligible h f sender) (omitted : y ∉ referred h f sender target) :
    (x ^^^ target) ≤ (y ^^^ target) := by
  let ranked := (eligible h f sender).mergeSort (closer target)
  have sorted : ranked.Pairwise (fun a b => closer target a b = true) := by
    apply List.pairwise_mergeSort
    · intro a b c
      simp only [closer, decide_eq_true_eq]
      exact Nat.le_trans
    · intro a b
      simp [closer, Nat.le_total]
  have present : y ∈ ranked := List.mem_mergeSort.mpr hy
  have rest : y ∈ ranked.drop 8 := by
    rw [← List.take_append_drop 8 ranked, List.mem_append] at present
    exact present.resolve_left omitted
  exact of_decide_eq_true (sorted.rel_of_mem_take_of_mem_drop hx rest)

private def Family.digit : Family → String
  | .ipv4 => "4"
  | .ipv6 => "6"

private def Family.other : Family → Family
  | .ipv4 => .ipv6
  | .ipv6 => .ipv4

private def Event.encode (e : Event) : String :=
  let key := e.family.digit ++ ":" ++ toString e.id
  match e.activity with
  | .reply => "reply" ++ key
  | .cache age => "cache" ++ key ++ ":" ++ toString age
  | .timeout => "timeout" ++ key
  | .ping => "ping" ++ key
  | .readOnly => "ro" ++ key

private def exampleFor (history : List Event) (inbound : Family) (method : String)
    (target := 1) (sender := 250) (both := false) : String × String :=
  let request := method ++ inbound.digit ++ ":" ++ toString target ++ ":" ++ toString sender
    ++ (if both then ":both" else "")
  let field := fun f : Family =>
    let nodes := if both || f == inbound then referred history f sender target else []
    "v" ++ f.digit ++ "[" ++ String.intercalate "," (nodes.mergeSort.map toString) ++ "]"
  (String.intercalate " " (history.map Event.encode ++ [request]),
   field .ipv4 ++ " " ++ field .ipv6)

private def liveness (f : Family) : List (String × String) :=
  let starts : List Activity := [.reply, .cache 890, .cache 910, .cache 86400]
  let paths : List (List Activity) :=
    [[], [.readOnly], [.ping], [.ping, .ping], [.ping, .reply], [.reply, .reply]] ++
    starts.flatMap fun start =>
      [[], [.ping], [.timeout], [.timeout, .reply], [.timeout, .ping]].map (start :: ·)
  paths.flatMap fun path =>
    ["find", "peers"].map fun method =>
      exampleFor (path.map fun a => ⟨f, 16, a⟩) f method

private def families (f : Family) : List (String × String) :=
  let histories : List (List Event) :=
    [[⟨f, 16, .reply⟩, ⟨f.other, 16, .reply⟩],
     [⟨f, 16, .reply⟩, ⟨f.other, 16, .ping⟩],
     [⟨f, 16, .cache 1200⟩, ⟨f.other, 16, .ping⟩],
     [⟨f, 32, .reply⟩, ⟨f.other, 16, .reply⟩, ⟨f, 32, .timeout⟩]]
  histories.flatMap fun history =>
    [false, true].flatMap fun both =>
      ["find", "peers"].map fun method => exampleFor history f method (both := both)

-- Each half contains at most seven fixture IDs even with the requester.
-- No insertion depends on replacement, no target exactly matches a node.
private def coverage (f : Family) : List (String × String) :=
  let ids := (List.range 10).map fun i => (i + 1) * 16
  let alive := fun (family : Family) (nodes : List Nat) =>
    nodes.map fun id => Event.mk family id .reply
  let full := alive f ids
  let orderings := [full, full.reverse, full ++ alive f.other ids]
  let controls := orderings.flatMap fun h =>
    [1, 99, 201].flatMap fun goal =>
      [250, 32].map fun who => exampleFor h f "find" goal who (h.length > 10)
  let rest := alive f (ids.drop 2)
  let mixed : List (List Event) :=
    [⟨f, 16, .ping⟩ :: alive f (ids.drop 1),
     ⟨f, 16, .cache 1200⟩ :: alive f (ids.drop 1),
     full ++ [⟨f, 16, .timeout⟩],
     full ++ [⟨f, 16, .timeout⟩, ⟨f, 32, .timeout⟩],
     [⟨f, 16, .cache 1200⟩, ⟨f, 32, .cache 1200⟩] ++ rest ++
       [⟨f, 16, .timeout⟩, ⟨f, 32, .timeout⟩]]
  controls ++ mixed.flatMap fun h =>
    ["find", "peers"].flatMap fun method =>
      [250, 48].map fun who => exampleFor h f method 1 who

def cases : List (String × String) :=
  [Family.ipv4, .ipv6].flatMap fun f => liveness f ++ families f ++ coverage f

end Swarm.Discovery
