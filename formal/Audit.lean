import Lean

/- Run at elaboration time in the replay driver. Walking declarations in
   the imported module also checks private lemmas, including any theorem
   not referenced by a finite example. -/
open Lean

def auditContracts (modules : List Name) : CoreM Unit := do
  let env ← getEnv
  for mod in modules do
    let some idx := env.getModuleIdx? mod | throwError "missing model {mod}"
    let mut hasProof := false
    for ci in env.header.moduleData[idx.toNat]!.constants do
      if ci.isTheorem && ci.name.getPrefix == mod then hasProof := true
      if ci.isTheorem || ci.name == mod ++ `cases then
        let deps ← collectAxioms ci.name
        for dep in deps do
          unless [`propext, `Classical.choice, `Quot.sound].contains dep do
            throwError "{ci.name} depends on unsupported axiom {dep}"
    unless hasProof do throwError "no theorem in the namespace {mod}"
