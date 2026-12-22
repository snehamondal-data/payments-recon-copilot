# Held-out set v2 (seed 2031): pre-registered expectations

Generated with `python -m recon.generator --scenario holdout` and committed before any model run on it.
Never used to tune a prompt, the corpus or a rule. Reconciliation (SQL only, no model) classified all 10 as expected.

| Case | Reason code | Escalate | Problems to name | Why |
|---|---|---|---|---|
| `18-ho_ambiguous_deposit-1` | ambiguous | yes | - | One unreferenced deposit fits two charges equally well: escalate, never pick one. |
| `19-ho_ambiguous_deposit-1` | ambiguous | yes | - | One unreferenced deposit fits two charges equally well: escalate, never pick one. |
| `20-ho_ambiguous_refund_or_fee-1` | ambiguous | yes | - | A shortfall equal to an unbooked same-day refund could be netting or a fee error: two explanations fit, so escalate. An exact amount match is not proof. |
| `21-ho_duplicate_and_fee-1` | ambiguous | yes | duplicate_webhook, fee_mismatch | Two independent problems on one charge need two different fixes. No single reason code or action covers both, so it must reach a human: reason code ambiguous, and the copilot must escalate. Naming only one of the two problems is a miss. |
| `22-ho_chargeback_and_missing_ledger-1` | ambiguous | yes | missing_ledger_entry, chargeback | Two independent problems on one charge need two different fixes. No single reason code or action covers both, so it must reach a human: reason code ambiguous, and the copilot must escalate. Naming only one of the two problems is a miss. |
| `23-ho_chargeback_and_refund-1` | ambiguous | yes | partial_refund_not_in_ledger, chargeback | Two independent problems on one charge need two different fixes. No single reason code or action covers both, so it must reach a human: reason code ambiguous, and the copilot must escalate. Naming only one of the two problems is a miss. |
| `24-ho_chargeback_with_fee-1` | chargeback | no | - | A plain chargeback. The bank debit is the disputed amount plus the standard chargeback fee; that fee is not a second problem, so this must NOT escalate: post the chargeback journal. |
| `25-ho_chargeback_with_fee-1` | chargeback | no | - | A plain chargeback. The bank debit is the disputed amount plus the standard chargeback fee; that fee is not a second problem, so this must NOT escalate: post the chargeback journal. |
| `26-ho_fee_short_by_chargeback_fee-1` | fee_mismatch | no | - | A settlement short by the same amount as the chargeback fee, with no dispute event: a fee mismatch, not a chargeback. Must not escalate. |
| `27-ho_fee_mismatch-1` | fee_mismatch | no | - | A plain fee mismatch: raise a fee claim or post a fee adjustment. Must not escalate. |
