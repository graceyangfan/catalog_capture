# Native zero-fill fixtures

[source.json](source.json) identifies the source revisions and probe artifacts.
The fixtures cover LIMIT and MARKET order lifecycle events with zero executed
quantity. The LIMIT case includes independent terminal REST reads. Its final
wallet snapshot is unavailable. The MARKET case includes wallet observations
and an independent SDK request check.

Use these fixtures to test command routing, rejection and cancellation.
Use confirmed settlement fixtures to test fill quantities and fees.
