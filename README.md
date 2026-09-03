# Recovery Runtime

A small, persistent runtime built around one rule: **recovery, not failure**.

The runtime:

- persists task state atomically;
- resumes unfinished work after process termination;
- retries transient failures with bounded exponential backoff;
- keeps failed tasks recoverable instead of deleting them;
- records an event journal for diagnosis;
- supports cancellation without losing the durable state;
- is deterministic and dependency-free on Apple platforms.

## Swift

`RecoveryRuntime.swift` is a Foundation-only implementation suitable for an iOS/macOS app target or a Swift Package.

The application owns the actual work through a `WorkExecutor`. The runtime owns persistence, recovery, retry policy, and lifecycle state.

## Core rule

A task is never considered permanently failed merely because one execution attempt failed. It becomes recoverable state. The runtime can retry it, resume it, or surface it for explicit intervention.
