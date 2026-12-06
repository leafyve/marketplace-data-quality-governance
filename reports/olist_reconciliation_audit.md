# Olist reconciliation gate audit

## Result

The full backfill was rejected with **99 distinct delivered orders across 87 purchase dates**. The original and the isolated reproduction used 1,902 daily source files across 634 dates. All 1,902 file checksums and row counts matched, and the flagged order IDs, purchase dates, child counts, modeled totals, and gate reasons were identical. The original run ID was `0e828e9249a0416590298d28bcd07a38`. The rerun records its ID and comparison in local `audit-evidence.json`.

The reproduction archived **315,977 source rows** and generated 99,441 candidate order rows. The dbt test result was `reconciliation_block: fail, failures: 99`. The run log recorded 87 findings grouped by date with a combined failure count of 99. The isolated workspace committed zero releases. [Olist source dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

| Original CSV | Rows | Independently checked BRL totals |
|---|---:|---:|
| Orders | 99,441 | One row per distinct order ID |
| Order items | 112,650 | 13,591,643.70 price and 2,251,909.54 freight |
| Payments | 103,886 | 16,008,872.12 recorded payment value |
| Total | **315,977** | |

The audit read the original CSV snapshot and summed each child feed to one row per order with decimal arithmetic before joining. The joined child counts and totals matched the standalone file counts and sums. The independently computed order totals matched the candidate for all 99,441 orders in both directions, using the candidate's zero substitution only for that comparison. All item and payment rows matched a parent order. These checks rule out join multiplication as an explanation for the observed differences.

## Rules and overlap

The [dbt reconciliation model](../transform/models/order_reconciliation.sql) first classifies a delivered order with no item or payment rows as `missing_delivered_side`. With both feeds present, it classifies a delivered order as `material_delivered` when the absolute difference is **at least BRL 10.00**. The [blocking test](../transform/tests/reconciliation_block.sql) fails for either status. The difference is recorded payment value less item price plus freight, attributed to the order purchase date.

| Investigation group | Distinct orders | Measurable differences | Sum of absolute differences (BRL) | Signed sum (BRL) |
|---|---:|---:|---:|---:|
| Recorded payments above price plus freight | 90 | 90 | 2,338.03 | +2,338.03 |
| Recorded payments below price plus freight | 8 | 8 | 154.01 | −154.01 |
| Missing payment records, items present | 1 | 0 | — | — |
| Missing item records, payments present | 0 | 0 | — | — |
| Both sides missing | 0 | 0 | — | — |
| **Distinct total** | **99** | **98** | **2,492.04** | **+2,184.02** |

- The implemented statuses are disjoint. There were 98 material mismatches and one missing-side failure under `RECONCILIATION_BLOCK`. No order failed more than one dbt rule in the blocked population. The separate `RECONCILIATION_REVIEW` test recorded 484 warnings on other orders.
- The missing-payment order has BRL 143.46 in known item price plus freight. The candidate substitutes zero for the absent payment side, which gives it a BRL 143.46 absolute difference. An amount-only check of those coalesced values would count all 99 and overlap the missing-side predicate once. The audit leaves the payment and both differences as NULL, so the measurable audit subtotal is BRL 2,492.04. Adding the candidate's BRL 143.46 substitution explains its BRL 2,635.50 subtotal.
- The original files had zero duplicate order IDs, item keys, or payment keys and zero orphan item or payment rows. Those checks added zero overlapping order failures.

## Original CSV traces

Line numbers below include the header as line 1 and refer to the three original `olist_*_dataset.csv` files. The tracked table omits full order IDs. The local evidence JSON links each case to its order ID and gives the original fields used in the audit. Every listed order has source status `delivered`.

| Case and purchase date | Original rows and values (BRL) | Calculation and finding |
|---|---|---|
| Above 1 · 2018-02-18 | Order line 8,571. Item line 101,190 has 89.99 price and 15.39 freight. Payment line 2,970 has 115.42 by credit card, with 10 installments recorded. | 115.42 − (89.99 + 15.39) = **+10.04**, the smallest above-expected block. |
| Above 2 · 2017-03-11 | Order line 48,760. Item line 29,537 has 98.99 price and 20.77 freight. Payment line 29,861 has 138.31 by credit card, with 12 installments recorded. | 138.31 − (98.99 + 20.77) = **+18.55**, a middle case by absolute difference. |
| Above 3 · 2018-01-25 | Order line 11,793. Item line 90,877 has 1,299.00 price and 104.66 freight. Payment line 361 has 1,586.47 by credit card, with 10 installments recorded. | 1,586.47 − (1,299.00 + 104.66) = **+182.81**, the largest measurable difference. |
| Below 1 · 2018-08-10 | Order line 10,252. Item line 74,812 has 19.90 price and 15.24 freight. Payment line 34,822 has 25.14 by credit card, with one installment recorded. | 25.14 − (19.90 + 15.24) = **−10.00**, which blocks at the inclusive boundary. |
| Below 2 · 2018-08-23 | Order line 35,625. Item line 28,700 has 149.90 price and 15.36 freight. Payment line 52,744 has 150.27 by credit card, with three installments recorded. | 150.27 − (149.90 + 15.36) = **−14.99**, a middle case by absolute difference. |
| Below 3 · 2016-10-06 | Order line 31,663. Item lines 16,664 and 16,665 have distinct item sequences 1 and 2, each with 59.90 price and 28.97 freight. Payment line 85,542 has 126.12 by credit card, with five installments recorded. | 126.12 − 2 × (59.90 + 28.97) = **−51.62**, the largest shortfall. The distinct item sequences support counting both rows once. |
| Missing payments 1 · 2016-09-15 | Order line 30,712 is delivered and has a customer delivery timestamp. Item lines 84,391–84,393 have sequences 1 through 3, each with 44.99 price and 2.83 freight. A scan of the full payments CSV found no row for this ID. | 3 × (44.99 + 2.83) = **143.46** expected. Payment and difference are NULL. This was the only missing-side failure. |

## Interpretation and publication decision

**Observed source differences.** The 98 measurable gaps are present in the original rows after matching by order ID. The other order has item charges and no matching payment record. Its payment amount remains unknown.

**Available fields.** Item price and freight are the expected amount under this model. The three files provide purchase and delivery timestamps and payment method, installment count, and value. They lack a settlement ledger, refund or reversal events, separately identified discounts and financing fees, and a payment transaction timestamp. These fields would be needed to confirm why a payment differs or whether the absent payment was collected. An installment count alone cannot establish a financing charge.

**Implementation.** The independent amount and cardinality checks found no calculation defect behind the 99 blocks. The zero substitution in the candidate can make a missing feed look like a numeric shortfall when someone reads only the amount. The gate checks row counts first, and the audit shows the missing amount explicitly.

**Decision.** Keep missing sides and unexplained differences of BRL 10.00 or more as publication blockers for this report. Assign the missing payment to the source owner to verify delivery completeness or recover the missing record. Send material differences in either direction to Finance for manual reconciliation against an invoice, settlement or adjustment record. Keep small, both-present differences as warnings with the signed gap retained. Escalate a repeated pattern for review because small discrepancies can accumulate. Treat duplicate source keys as a separate data-integrity blocker when they occur. No threshold change is proposed. The audit confirms the behavior at BRL 10.00 and measures the unresolved amounts. This dataset does not establish an organization's materiality policy or the costs of changing it.

## Rerun

From the project root in PowerShell:

```powershell
.\.venv\Scripts\python.exe -m marketplace.olist_audit --olist data/olist --previous-workspace workspace/olist-full
```

Omit `--previous-workspace workspace/olist-full` when the original run artifacts are unavailable. The runner prepares a new snapshot under `workspace/olist-audits`, invokes the existing pipeline with the UTC clock at `2018-10-20T12:00:00Z`, and cross-checks its results with [the independent SQL](olist_reconciliation_audit.sql). It prints the paths to the full order-level CSV and to local source-row evidence. Empty amount fields in the CSV represent SQL NULL, and a recorded zero is printed as `0.00`.

## 45-second interview answer

> I blocked publication when a delivered order had a missing source side, or when recorded payments differed from item price plus freight by at least ten reais. I reran all 315,977 source rows and independently aggregated items and payments before joining. That reproduced 99 blockers. One order had no payment row, and the other 98 had measurable differences totaling BRL 2,492.04 in absolute terms. The biggest gap was BRL 182.81, and one case landed exactly on the threshold. The trade-off is faster reporting versus releasing figures with unresolved exceptions. I’d keep the last successful report visible, send material cases to Finance for evidence, and retain smaller differences as warnings.
