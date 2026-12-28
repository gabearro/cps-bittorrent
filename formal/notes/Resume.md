# Resume and recheck

The project’s [resume and storage contract](../../README.md#resume-originals-and-removable-volumes) relates verified pieces to the payload on disk. A hint from a past clean stop can save work. It cannot change which bytes qualify. This is a local client contract. The stronger consistency requirement tested here is that a scan cannot claim a complete torrent if **no instant** during the scan had all of its bytes.

The [Lean model](../Swarm/Resume.lean) treats a piece as byte obligations across files. It proves that after arbitrary observations, replacements and lost checkpoints, a coherent completion needs a single witness for every byte. During a scheduled edit, a retry, an incomplete result or a refusal are all acceptable. The test only asks about completion when every intermediate version is incomplete. Stable scans compare the full piece map, bytes remaining, completion and file contents.

The [offline probe](../probes/Resume.nim) builds tiny v1 fixtures under a unique temporary directory. It calls `openAndVerify`, `verifyExistingFiles`, `restoreVerifiedPieces`, `applyRecheck` and `closeWithResume`. It also submits whole pieces and checks real payload reads after any disputed completion. It never starts the networking session. Cancellation callbacks inject edits at a known piece boundary instead of relying on timers. All files are selected. The fixtures cover short tails, zero-length files, zero bytes, split pieces and multi-byte bitfields. They do not model volume loss, process crashes during an individual syscall or the macOS UI.

## Reproduction on 859156f

`python3 formal/check.py Resume --repeat` found 24 mismatches in 627 traces, identical in reverse order. All 82 follow-up restart checks passed. The smallest example is `1:a+b 0=a 1=x cold@1:0=x,1=b`. Two one-byte pieces require files containing `a` and `b`. After the first piece, the files change from `a+x` through `x+x` to `x+b`. The client reported `complete=true,read=x+b` where the only sound completion claim was `complete=false`.

The same defect occurred with a checkpoint directory, a forced recheck, and mixed checkpoint hits and physical reads. In the baseline, `storage.nim:1063–1089` only ran a final validation after a cache hit or a fresh sparse shortcut. Even then, `fast_resume.nim:236–245` skipped physically rehashed files. A separate application editing files during an ordinary disk check could leave an incorrect verified map and allow damaged bytes to be read until another check. No real peer traffic or permanent data loss was demonstrated.

## Local correction

The [storage scan](../../src/cps/bittorrent/storage.nim) now compares temporary [file observations](../../src/cps/bittorrent/fast_resume.nim) before and after each pass, even with checkpoint reuse disabled. It also checks the remaining boundary fragments that supplied verified data. A verified promotion updates the expected identity from the handle that was flushed. Instability discards the result and permits one full retry without hints. Repeated changes stop the check with a storage error. Cancellation publishes no partial map or new checkpoint.

The same 627 traces passed in both orders after the change, with unchanged model and probe files. The [resume regressions](../../tests/bittorrent/test_fast_resume.nim) exercise cold and mixed scans, forced checks, read-only inspection, repeated edits, cancellation on retry and changed fragments. They and [the storage tests](../../tests/bittorrent/test_storage.nim) passed with atomic ARC, ARC and ORC.

The scan uses a temporary 56-byte observation per file and shares its initial metadata pass with checkpoint validation. Stable restarts still skip previously verified payload bytes and use the existing checkpoint format. File identities, size and timestamps detect observable changes. A filesystem that reports identical metadata for two in-place writes can hide such a change, and no check prevents a later edit after it returns.
