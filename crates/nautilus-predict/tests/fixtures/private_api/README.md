# Predict execution fixtures

Add only independently synthetic cases under a path containing `synthetic`.
Invent all identifiers, amounts and timing. Never transform a real session into
a test case. Keep operational output outside Git. The manifest checks integrity
and cannot establish anonymity.

Use the [evidence manifest](../evidence_manifest.json) to identify a fixture’s
origin and verify its contents. Each entry records the file size, SHA-256 digest
and evidence tier.

| Tier | What it supports |
| --- | --- |
| Primary capture | Protocol fields and events observed in the captured session |
| Derived | Replay assertions with transformed inputs, such as rebound order identities or adjusted timing |
| Synthetic | Controlled cases for ordering, precision, faults and retries |
| Review or reference | Analysis, schemas and SDK compatibility checks |

Run the integrity check from the repository root after changing fixtures.

```bash
python3 tests/predict_evidence.py
```

For scenario selection and replay commands, see the [adapter test guide](../../README.md).
