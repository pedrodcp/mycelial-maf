# Ticket 50 Standards and Spec review

Independent review of all code of ticket 50 at the head of PR 144, on 2026-12-30. The reviewer was
another Claude that did not write the code. It checked the exit criteria, each rule of the
[matrix](../50-reenablement-matrix.md), the guide and the tests. It ran the cases without a
database, and it did not run the cases with real services.

## Verdict

No P1. Four P2 and five P3 findings. The author corrected or decided each one. The reviewer did
not see the corrections again.

| ID | Severity | Location | Finding | Result |
| --- | --- | --- | --- | --- |
| F1 | P2 | `enable_restored_class` | An `enable` at the same time as a `disable` could open the class again, or keep a class ready to open without its checks. | Corrected: both lock the rows in one order, and the write compares the revision. The watcher closes in two transactions. |
| F2 | P2 | `decisions.py` | A decision worker did not stop when `execute` closed. | Corrected: its guard and the admission of its result read the gate. |
| F3 | P2 | `restore_successor.py` | The place of an unproven decision job, and of a held open goal, is free after the restore. The matrix said the opposite. | Decided: the matrix has this exception (D5) and its reason. |
| F4 | P2 | `enable_restored_principal` | Nothing asked for new credentials. The matrix said that the code requires them. | Corrected: `principal` needs `--credentials-replaced`. The database never has the secret, so this is the confirmation of the operator and no proof. `prepare` shows who was enabled before the loss. |
| F5 | P3 | `restore_successor.py` | A request that only custody knows was held with a part of its key, and the gate compares the whole key. | Corrected: the whole key is held, also for a disclosure offer. |
| F6 | P3 | `disable_restored_class` | A close failed when a transaction kept the row longer than 1 s. | Corrected: it waits 10 s. |
| F7 | P3 | trigger of `outbox` | A stop message in the outbox needs `exchange`. | Accepted: the service sends its stops directly and writes no such row. Only embedded code can. |
| F8 | P3 | `RestoredClassWatcher` | The watcher did not check that an owner can still sign in. | Corrected. Each write checks the storage itself. |
| F9 | P3 | documents | Old text, and no word about the places that held jobs keep. | Corrected. |

## Accepted limits

- The answers for a withdrawn membership, a missing launcher and a lost scope come from a test
  object. The custodian, the policy, the owner and the other server are real.
- On a busy agent, the watcher can miss a turn. The limit of 60 s can then be 75 s or more.
- The proof used one computer for all services. It is no reference-host result.
- The network service stays denied after a restore.
