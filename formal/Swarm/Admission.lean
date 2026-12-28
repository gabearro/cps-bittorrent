import Std

/-! While the info dictionary is unknown, both wire swarms can supply
    metadata. Ask whether any dial fits, without ranking peers. A handoff
    makes sense only when releasing one stale address would enable a dial.
    Trying and closing peers continue to consume their seats. -/
namespace Swarm.Admission

inductive Stage where
  | trying | grace | stale | serving | closing
  deriving DecidableEq

abbrev Seat := String × Stage

def free (held : List Seat) (host : String) : Bool :=
  !held.any (fun p => p.1 == host)

def fits (cap : Nat) (held : List Seat) (offers : List String) : Bool :=
  decide (held.length < cap) && offers.any (free held)

def unsettled (held : List Seat) : Bool :=
  held.any fun p => p.2 == .trying || p.2 == .closing || p.2 == .serving

inductive Action where
  | admit | rotate | wait
  deriving DecidableEq

def plan (cap : Nat) (held : List Seat) (offers : List String) : Action :=
  if fits cap held offers then .admit
  else if unsettled held then .wait
  else if held.any (fun p => p.2 == .stale && fits cap (held.erase p) offers) then .rotate
  else .wait

theorem grant (cap : Nat) (held : List Seat) (offers : List String) :
    plan cap held offers = .admit ↔
      held.length < cap ∧ ∃ h ∈ offers, ∀ p ∈ held, p.1 ≠ h := by
  have eq : plan cap held offers = .admit ↔ fits cap held offers := by
    unfold plan
    split
    · simp_all
    · split
      · simp_all
      · split <;> simp_all
  simpa [fits, free, List.any_eq_true] using eq

theorem rotation_useful {cap : Nat} {held : List Seat} {offers : List String}
    (h : plan cap held offers = .rotate) :
    ¬fits cap held offers ∧ ¬unsettled held ∧
    ∃ p ∈ held, p.2 = .stale ∧ fits cap (held.erase p) offers := by
  unfold plan at h
  split at h
  · contradiction
  split at h
  · contradiction
  split at h
  · rename_i blocked settled existsOne
    exact ⟨blocked, settled, by simpa [List.any_eq_true] using existsOne⟩
  · contradiction

theorem no_second_retirement (cap : Nat) (held : List Seat) (offers : List String)
    (host : String) (pending : (host, Stage.closing) ∈ held) :
    plan cap held offers ≠ .rotate := by
  intro h
  apply (rotation_useful h).2.1
  exact List.any_eq_true.mpr ⟨(host, .closing), pending, by simp⟩

private def name : Stage → String
  | .trying => "trying" | .grace => "grace" | .stale => "stale"
  | .serving => "serving" | .closing => "closing"

private def sample (mode : String) (spare : Nat) (held : List Seat)
    (offers : List String) : String × String :=
  let cap := held.length + spare
  let members := held.map fun p => name p.2 ++ p.1
  let actions := offers.map fun h => "offer" ++ h
  let key := String.intercalate " " ([mode, toString cap] ++ members ++ actions ++ ["poll"])
  let expected := match plan cap held offers with
    | .admit => "dial"
    | .rotate => "retire wait"
    | .wait => "wait wait"
  (key, expected)

def cases : List (String × String) :=
  let stages := [Stage.trying, .grace, .stale, .serving, .closing]
  let members := stages.flatMap fun a =>
    let one := [("A", a)]
    one :: stages.map (fun b => one ++ [("B", b)])
  ["single", "dual", "mixed"].flatMap fun mode =>
    [0,1].flatMap fun extra =>
      members.flatMap fun seats =>
        [[], ["A"], ["B"], ["C"], ["A","B"], ["A","C"], ["C","A"], ["A","B","C"]].map
          (sample mode extra seats)

end Swarm.Admission
