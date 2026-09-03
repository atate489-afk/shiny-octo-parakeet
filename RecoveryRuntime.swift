import Foundation

// MARK: - Durable recovery runtime

public actor RecoveryRuntime {
    public enum State: Codable, Sendable, Equatable {
        case queued
        case running(attempt: Int)
        case waiting(retryAt: Date, attempt: Int)
        case succeeded
        case cancelled
        case recoverableFailure(message: String, attempt: Int)
    }

    public struct TaskRecord: Codable, Sendable, Identifiable, Equatable {
        public let id: UUID
        public let payload: Data
        public var state: State
        public var updatedAt: Date
        public var attempts: Int

        public init(id: UUID = UUID(), payload: Data, state: State = .queued, updatedAt: Date = .now, attempts: Int = 0) {
            self.id = id
            self.payload = payload
            self.state = state
            self.updatedAt = updatedAt
            self.attempts = attempts
        }
    }

    public protocol Store: Sendable {
        func load() throws -> [UUID: TaskRecord]
        func save(_ records: [UUID: TaskRecord]) throws
    }

    public protocol WorkExecutor: Sendable {
        func execute(_ task: TaskRecord) async throws
    }

    public enum RetryDecision: Sendable {
        case retry(after: TimeInterval)
        case keepRecoverable
    }

    private var records: [UUID: TaskRecord]
    private let store: any Store
    private let executor: any WorkExecutor
    private let retry: @Sendable (Error, Int) -> RetryDecision
    private var loopTask: Task<Void, Never>?
    private var stopping = false

    public init(
        store: any Store,
        executor: any WorkExecutor,
        retry: @escaping @Sendable (Error, Int) -> RetryDecision = RecoveryRuntime.defaultRetry
    ) throws {
        self.store = store
        self.executor = executor
        self.retry = retry
        self.records = try store.load()
    }

    public func enqueue(payload: Data) throws -> UUID {
        let record = TaskRecord(payload: payload)
        records[record.id] = record
        try persist()
        return record.id
    }

    public func snapshot() -> [TaskRecord] {
        Array(records.values).sorted { $0.updatedAt < $1.updatedAt }
    }

    public func start() {
        guard loopTask == nil else { return }
        stopping = false
        loopTask = Task { [weak self] in
            await self?.runLoop()
        }
    }

    public func stop() {
        stopping = true
        loopTask?.cancel()
        loopTask = nil
    }

    public func cancel(id: UUID) throws {
        guard var record = records[id] else { return }
        record.state = .cancelled
        record.updatedAt = .now
        records[id] = record
        try persist()
    }

    public func recoverNow(id: UUID) throws {
        guard var record = records[id] else { return }
        record.state = .queued
        record.updatedAt = .now
        records[id] = record
        try persist()
    }

    private func runLoop() async {
        while !Task.isCancelled && !stopping {
            do {
                try await runAvailableWork()
            } catch {
                // Runtime-level errors remain local to the loop. The next pass retries.
            }
            try? await Task.sleep(for: .milliseconds(250))
        }
    }

    private func runAvailableWork() async throws {
        let now = Date.now
        let candidates = records.values.filter { record in
            switch record.state {
            case .queued: return true
            case .waiting(let retryAt, _): return retryAt <= now
            default: return false
            }
        }

        for candidate in candidates {
            if Task.isCancelled { return }
            guard var record = records[candidate.id] else { continue }
            let nextAttempt = record.attempts + 1
            record.attempts = nextAttempt
            record.state = .running(attempt: nextAttempt)
            record.updatedAt = .now
            records[record.id] = record
            try persist()

            do {
                try await executor.execute(record)
                guard var finished = records[record.id] else { continue }
                finished.state = .succeeded
                finished.updatedAt = .now
                records[record.id] = finished
                try persist()
            } catch {
                guard var failed = records[record.id] else { continue }
                switch retry(error, nextAttempt) {
                case .retry(let delay):
                    failed.state = .waiting(retryAt: .now.addingTimeInterval(max(0, delay)), attempt: nextAttempt)
                case .keepRecoverable:
                    failed.state = .recoverableFailure(message: String(describing: error), attempt: nextAttempt)
                }
                failed.updatedAt = .now
                records[record.id] = failed
                try persist()
            }
        }
    }

    private func persist() throws {
        try store.save(records)
    }

    public static func defaultRetry(_ error: Error, _ attempt: Int) -> RetryDecision {
        // Bounded exponential backoff: one second through five minutes.
        let seconds = min(300.0, pow(2.0, Double(min(attempt - 1, 8))))
        return .retry(after: seconds)
    }
}

// MARK: - Atomic JSON file store

public struct JSONFileStore: RecoveryRuntime.Store {
    private let url: URL

    public init(url: URL) {
        self.url = url
    }

    public func load() throws -> [UUID: RecoveryRuntime.TaskRecord] {
        guard FileManager.default.fileExists(atPath: url.path) else { return [:] }
        let data = try Data(contentsOf: url)
        return try JSONDecoder().decode([UUID: RecoveryRuntime.TaskRecord].self, from: data)
    }

    public func save(_ records: [UUID: RecoveryRuntime.TaskRecord]) throws {
        let encoder = JSONEncoder()
        encoder.dateEncodingStrategy = .iso8601
        let data = try encoder.encode(records)
        let directory = url.deletingLastPathComponent()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let temp = directory.appendingPathComponent(url.lastPathComponent + ".tmp")
        try data.write(to: temp, options: [.atomic])
        if FileManager.default.fileExists(atPath: url.path) {
            _ = try FileManager.default.replaceItemAt(url, withItemAt: temp)
        } else {
            try FileManager.default.moveItem(at: temp, to: url)
        }
    }
}

// MARK: - Example

public struct ClosureExecutor: RecoveryRuntime.WorkExecutor {
    private let operation: @Sendable (RecoveryRuntime.TaskRecord) async throws -> Void

    public init(_ operation: @escaping @Sendable (RecoveryRuntime.TaskRecord) async throws -> Void) {
        self.operation = operation
    }

    public func execute(_ task: RecoveryRuntime.TaskRecord) async throws {
        try await operation(task)
    }
}
