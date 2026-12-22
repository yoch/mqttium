# Stored-message budget and read-only limit-change opening

`MStoredBudget` is a finite specification model for records 0032, 0034, 0048, 0055, and 0075. It models the single content-inclusive stored-message budget (`payload + topic + properties + overhead`), the retained and will sub-caps, the rule that a limit compares only what an operation raises, read-only `fit_check` under lowered explicit limits, changed `(M, E)` formula constants, secured client-owner counts, and lowered calculated budgets, plus append-only log recovery with half-done `.mlog.next` rotation, valid trailing unreceipted frames, SQLite WAL checkpointing before sidecar removal, `R_lim = R2 + 1`, and crashes at every step.

```bash
# Repository root, with the pinned tools:
python tools/formal/run_tlc.py --models-dir mqttiumd/models/budget --list
python tools/formal/run_tlc.py --models-dir mqttiumd/models/budget
cd mqttiumd
MQTTIUM_MODELS_ALLOW_PENDING=1 python models/check_models.py
```

## Expected outcomes

| Configuration | Expected result |
| - | - |
| `repaired-budget-ops` | Exact telescoping identity (`BudgetExact`), sub-caps (`SubCapsHold`), net-zero will fire while over budget, smaller retained replacement, and reference finishes pass. |
| `repaired-open-raise` | Half-done `.mlog.next` rotation with accepted and capacity-refused commands survives crashes at every opening step and opens under raised limits or changed `(M, E)`. |
| `repaired-open-noreceipt` | Valid trailing unreceipted frame at `R2 = C` stays rejected across crashes at every opening step when limits are raised because `R_lim = R2 + 1`. |
| `repaired-open-lower` | Lowered explicit limits, changed `(M, E)` budget checks, and secured client-owner checks refuse without changing disk content (`RefusedOpenWritesNothing`), and a subsequent valid open succeeds. |
| `repaired-open-calculated` | Lowered calculated budget opens without refusal, preserves every acknowledged message, and drains strictly downward (`CalculatedDrainsDown`). |
| `repaired-open-sqlite-wal` | Crashed SQLite database with uncheckpointed `-wal` opened in log mode under a limit change checkpoints `-wal` before sidecar removal, preserving every acknowledged message across crashes. |
| `mut-replay-under-new-limits` | Replaying `.mlog` under raised limits instead of `meta` limits violates `NoRefusedAccepted`. |
| `mut-rotation-after-image` | Finishing `.mlog.next` rotation after writing the new limit image violates `NeverCorrupt` on crash. |
| `mut-rlim-equals-r2` | Stamping the limit-change image at `R_lim = R2` instead of `R2 + 1` violates `NoRefusedAccepted` when a crash precedes fresh `.mlog` creation. |
| `mut-refused-open-writes` | Modifying disk content before `fit_check` refuses violates `RefusedOpenWritesNothing`. |
| `mut-skip-wal-checkpoint` | Skipping the SQLite WAL checkpoint before sidecar removal violates `AckedSurvivesCrash`. |

## Correspondence

The sidecar stays `specification` and `tests: []` pending implementation.

| Model action | Implementation predicate | Replay |
| - | - | - |
| `AdmitCmd1` | Live QoS 1 admission charges payload, topic, properties, overhead, and reference and logs a frame. | to be written with the stored budget |
| `AttemptRefusedCmd2` | Over-limit admission is refused under active `meta` limits and logged (receipted or valid trailing unreceipted frame). | to be written with the stored budget |
| `CheckpointClean` | Clean checkpoint image stamped with active limits and fresh empty `.mlog` at current revision. | to be written with the stored budget |
| `AdmitRetainedV1` | Retained admission charges stored budget, retained sub-cap, and references. | to be written with the stored budget |
| `EmergencyReplayOverBudget` | Single-copy emergency replay page shares retained payload, charges `E + H` and +1 reference on a full store. | to be written with the stored budget |
| `ReplaceRetainedSmaller` | Retained replacement credits old retained reference first (preserving payload while replay holds a ref) before charging the new value. | to be written with the stored budget |
| `ArmWill` | Armed will charges `topic + payload + M` against the will sub-cap and stored budget. | to be written with the stored budget |
| `FireWill` | Firing an armed will transfers net zero from wills to payloads and publications, succeeding even while over budget. | to be written with the stored budget |
| `FinishOneRef` | Finishing a delivery credits `E` (or `L + M` on last ref) and exact publication header bytes `H`. | to be written with the stored budget |
| `StartRotation` | Log rotation seals `.mlog` and creates unsealed `.mlog.next` at `R1` before image rewrite. | to be written with the stored budget |
| `AdmitPostRotCmd5` | Post-rotation admission appends to `.mlog.next` and acknowledges to the client. | to be written with the stored budget |
| `PersistStateForOpen` | Clean snapshot persistence of current state before reopening under changed limits or constants. | to be written with the stored budget |
| `Crash` | Process loss discards volatile state at any point in live operation or the opening commit pass. | to be written with the stored budget |
| `OpenReadOnlyPass` | Read-only pass reads image, replays logs under `meta` limits and constants, and runs `fit_check` without changing store content. | to be written with the stored budget |
| `RetryAfterRefusal` | Following a refused opening, retrying with fitting limits succeeds against the unchanged store. | to be written with the stored budget |
| `Step2_0_WalCheckpoint` | Commit pass checkpoints any SQLite `-wal` into the checkpoint file before sidecar removal. | to be written with the stored budget |
| `Step2a_WriteImgR1` | Completes old rotation by writing `state_at_R1` under old limits when `C == R0` before renaming `.mlog.next`. | to be written with the stored budget |
| `Step2a_RenameNext` | Renames `.mlog.next` over `.mlog` before any limit-change checkpoint. | to be written with the stored budget |
| `Step2b_CleanLog` | Completes unrotated log housekeeping or creates a fresh empty `.mlog` at `C` when limits are unchanged. | to be written with the stored budget |
| `Step2c_RemoveSidecars` | Removes SQLite sidecars before renaming the new limit-change image. | to be written with the stored budget |
| `Step2c_WriteImgRlim` | Stamps new limit-change image at `R_lim = R2 + 1` so prior frames under old limits can never replay under new limits. | to be written with the stored budget |
| `Step2d_FreshMlog` | Writes fresh empty `.mlog` at `base_revision = R_lim`. | to be written with the stored budget |
| `Step2e_OpenEpoch` | Installs new limits and constants in memory and opens the new epoch. | to be written with the stored budget |
| `Idle` | Terminal idle step once modeled obligations complete. | to be written with the stored budget |
