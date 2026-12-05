# Predict validation

Behavior is defined by the [execution contract](../predict-execution-adapter-design.md)
and [market-data guide](../how_to/predict-market-data.md). Runnable commands and
focused regression groups are in the [test guide](../../crates/nautilus-predict/tests/README.md).

## Dependency contract

Build against the fork revision pinned in [installation](../getting_started/installation.md).
It combines official develop with inventory-unit commissions, exact gross/order
scale alignment, opt-in unresolved cancel/modify retention and terminal quantity
normalization. Native owns Cache, reports, order/position application and events;
the adapter owns protocol and raw venue evidence. See
[quantity commissions](quantity-commission.md).

## Test selection

| Changed boundary | Required evidence |
| --- | --- |
| Public trades/depth | Atomic conversion, direction/match types, reconnect/ownership, Strategy callbacks and catalog rollover readback |
| Signing and command parameters | SDK vectors, exact signed amounts and local request assertions |
| Fills, fees and inventory | Recorded settlement replay, gross/net accounting, duplicate suppression and subscriber-visible state |
| Recovery | Pending commands, late fills, terminal normalization and replay controls |
| Session/transport | Loopback renewal, ACK, reconnect and cancellation tests |
| Documentation/fixtures | Offline manifest verification; no funded venue run |

Ordinary tests use local services and saved inputs. Named ignored probes require
their documented scope. An offline replay does not establish live venue latency,
partial-tail behavior, long outages or general FOK enforcement. SDK acceptance
alone does not establish venue matching semantics.

## Rolling-window regression coverage

The rolling-selector tests exercise both folds of the New York fall clock
change, nonexistent spring times, year rollover, and retry when a successor
has not been published. The loopback test checks subscription handover and
registry cleanup. See [rolling windows](../how_to/predict-market-data.md#rolling-windows-at-dst-boundaries)
for the maintained timing rules.

## Evidence integrity

Sanitized regression inputs are indexed by
[evidence_manifest.json](../../crates/nautilus-predict/tests/fixtures/evidence_manifest.json).
Keep original primary fixtures immutable. Synthetic schedules and locally rebound
identity/time are derived replay, even when economics come from real fills.
Historical captures apply to their recorded revision and do not validate a newer
binary. Local operational captures belong in ignored `data/` and can be removed
without deleting versioned regression fixtures.

## Measurement requirements

Record source revision, features, lockfile, logging and harness settings. Compare
venue timestamps, ingestion times and strategy callback times separately. Source
cadence is not transport latency; relays add forwarding overhead. Exclude
compilation, fixture setup and concurrent benchmarks from timed samples. Native
event logging is part of callback latency and must be held constant between runs.

## Comparing fill arrivals

Run the [read-only arrival probe](../../tests/probe_predict_fill_arrivals.py)
on the execution host during ordinary trading. Give it a new directory under
ignored `data/` for its private output. It listens to the authenticated wallet
and the public BSC feed on the same host and timestamps each arrival with a
monotonic clock.

Use REST settlement details to join the transaction hash and signed order hash
to the wallet settlement ID. The probe compares uniquely matched legs with the
same token and gross shares. Its summary reports wallet Submitted and Success
separately. A positive wallet-minus-chain value means BSC arrived first.
Report the paired sample count alongside p50 and p95. A count of zero leaves
the ordering unknown. REST polling delay is a separate measurement.
