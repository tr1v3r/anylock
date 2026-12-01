# Lease and execution-window call chains

```mermaid
flowchart TD
  A["Lock / TryLock"] --> D["Driver.TryAcquire with key, owner and TTL"]
  B["Run / TryRun"] --> D
  D -->|lease acquired| L["Create Lease and observe context and expiry"]
  L --> N["Renew explicitly or with automatic renewal"]
  L --> R["Release closes the handle, then checks the remote owner"]
  L --> E["Expiry, cancellation or ownership loss closes Done"]
  D -->|execution window acquired| F["Call fn with the original context"]
  F --> T["Return callback result; marker expires on its original TTL"]
```

Both entry points reserve the same key namespace. A long-running callback can overlap its successor after the fixed window expires. For lease holders, owner-checked cleanup protects a successor's record. Protecting a business write also requires the target store to validate the fencing token atomically with that write. [Lease acquisition](../lock.go#L138) · [Callback entry](../run.go#L23) · [Cleanup](../lease.go#L295) · [Overlapping callbacks test](../run_lifecycle_test.go#L57) · [Successor cleanup test](../release_cleanup_test.go#L167)

## Open question for an integrating store

Does the business store reject a stale writer after row recreation or backup recovery? Driver tests establish increasing tokens for successive owners. The durable high-water mark belongs to the integrating store. [Successor token test](../driver/postgres/fencing_integration_test.go#L140) · [Downstream storage contract](fencing.md#downstream-storage-contract)

Pause owner A before its business write. After its lease expires, have B acquire a higher token and commit a distinct value. Resume A and record its token, the write result, the stored value and the highest accepted token. Repeat after deleting and recreating the business row and after the deployment's supported restore procedure. In each case, verify that the stale write is rejected and that the value and token high-water mark remain intact under the documented recovery policy.
