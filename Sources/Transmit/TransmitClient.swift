import Foundation

/// Configures reconnection backoff, optional jitter, and optional attempt limit.
public struct RetryPolicy: Sendable, Equatable {
    /// Initial delay between reconnection attempts, in seconds.
    public var baseDelay: TimeInterval
    /// Maximum delay between reconnection attempts, in seconds.
    public var maxDelay: TimeInterval
    /// Symmetric jitter fraction in `0...1` applied around the computed delay.
    public var jitter: Double
    /// Maximum consecutive failed open attempts before stopping; `nil` retries indefinitely.
    public var maxAttempts: Int?

    public static let `default` = RetryPolicy(baseDelay: 1, maxDelay: 30, jitter: 0, maxAttempts: nil)

    public init(
        baseDelay: TimeInterval = 1,
        maxDelay: TimeInterval = 30,
        jitter: Double = 0,
        maxAttempts: Int? = nil
    ) {
        self.baseDelay = max(0, baseDelay)
        self.maxDelay = max(self.baseDelay, maxDelay)
        self.jitter = min(max(0, jitter), 1)
        self.maxAttempts = maxAttempts
    }

    var baseDelayNanoseconds: UInt64 { UInt64(baseDelay * 1_000_000_000) }
    var maxDelayNanoseconds: UInt64 { UInt64(maxDelay * 1_000_000_000) }

    func delayNanoseconds(
        for base: UInt64,
        random: @Sendable (ClosedRange<Double>) -> Double = { Double.random(in: $0) }
    ) -> UInt64 {
        let baseSeconds = Double(base) / 1_000_000_000
        let jittered = jitter == 0 ? baseSeconds : baseSeconds * random((1 - jitter)...(1 + jitter))
        return UInt64(max(0, jittered) * 1_000_000_000)
    }
}

/// A native AdonisJS Transmit client. Explicitly close for deterministic cleanup.
/// Releasing the last client reference also schedules cancellation of its connection.
public actor TransmitClient {
    public typealias TokenProvider = @Sendable () async throws -> String?
    /// Receives `forceRefresh: true` once after an HTTP 401 before the failure is counted.
    public typealias RefreshingTokenProvider = @Sendable (_ forceRefresh: Bool) async throws -> String?
    /// Called before every GET and POST request after standard headers, body, and timeout are set.
    public typealias RequestDecorator = @Sendable (inout URLRequest) async throws -> Void

    public enum State: Sendable, Equatable {
        case idle, connecting, connected, reconnecting, authenticationFailed, closed
    }

    /// Identifies the current connection attempt; changes on reconnect and authentication refresh.
    /// Do not use this as a persistent client or user identity.
    public nonisolated var uid: String { connection.uid }
    let connection: TransmitConnection

    public var state: State { get async { await connection.state } }
    /// Emits the current state immediately and each subsequent distinct transition until closed.
    public var stateUpdates: AsyncStream<State> { get async { await connection.stateUpdates() } }
    /// The latest SSE opening failure; cleared when a stream opens successfully.
    public var lastError: (any Error)? { get async { await connection.lastError } }

    private static func defaultSleep(_ nanoseconds: UInt64) async throws {
        try await Task.sleep(nanoseconds: nanoseconds)
    }

    /// The provider runs before every HTTP request. Inject a URLSession to configure
    /// SSE idle/read timeouts (90 seconds is a useful starting point) and networking.
    public init(
        baseURL: URL,
        tokenQueryParameter: String? = nil,
        session: URLSession = .shared,
        requestTimeout: TimeInterval? = nil,
        requestDecorator: RequestDecorator? = nil,
        retryPolicy: RetryPolicy = .default,
        tokenProvider: @escaping TokenProvider = { nil }
    ) throws {
        try self.init(
            baseURL: baseURL,
            tokenQueryParameter: tokenQueryParameter,
            requestTimeout: requestTimeout,
            requestDecorator: requestDecorator,
            retryPolicy: retryPolicy,
            refreshingTokenProvider: { _ in try await tokenProvider() },
            supportsForcedRefresh: false,
            transport: .live(session: session),
            sleep: Self.defaultSleep
        )
    }

    /// Uses a token provider that supports forced refresh on HTTP 401 (one forced retry per request).
    public init(
        baseURL: URL,
        tokenQueryParameter: String? = nil,
        session: URLSession = .shared,
        requestTimeout: TimeInterval? = nil,
        requestDecorator: RequestDecorator? = nil,
        retryPolicy: RetryPolicy = .default,
        refreshingTokenProvider: @escaping RefreshingTokenProvider
    ) throws {
        try self.init(
            baseURL: baseURL,
            tokenQueryParameter: tokenQueryParameter,
            requestTimeout: requestTimeout,
            requestDecorator: requestDecorator,
            retryPolicy: retryPolicy,
            refreshingTokenProvider: refreshingTokenProvider,
            supportsForcedRefresh: true,
            transport: .live(session: session),
            sleep: Self.defaultSleep
        )
    }

    init(
        baseURL: URL,
        tokenQueryParameter: String? = nil,
        requestTimeout: TimeInterval? = nil,
        requestDecorator: RequestDecorator? = nil,
        retryPolicy: RetryPolicy = .default,
        tokenProvider: @escaping TokenProvider = { nil },
        transport: Transport,
        sleep: @escaping @Sendable (UInt64) async throws -> Void
    ) throws {
        try self.init(
            baseURL: baseURL,
            tokenQueryParameter: tokenQueryParameter,
            requestTimeout: requestTimeout,
            requestDecorator: requestDecorator,
            retryPolicy: retryPolicy,
            refreshingTokenProvider: { _ in try await tokenProvider() },
            supportsForcedRefresh: false,
            transport: transport,
            sleep: sleep
        )
    }

    init(
        baseURL: URL,
        tokenQueryParameter: String? = nil,
        requestTimeout: TimeInterval? = nil,
        requestDecorator: RequestDecorator? = nil,
        retryPolicy: RetryPolicy = .default,
        refreshingTokenProvider: @escaping RefreshingTokenProvider,
        supportsForcedRefresh: Bool = true,
        transport: Transport,
        sleep: @escaping @Sendable (UInt64) async throws -> Void
    ) throws {
        connection = try TransmitConnection(
            baseURL: baseURL,
            tokenQueryParameter: tokenQueryParameter,
            requestTimeout: requestTimeout,
            requestDecorator: requestDecorator,
            retryPolicy: retryPolicy,
            tokenProvider: refreshingTokenProvider,
            supportsForcedRefresh: supportsForcedRefresh,
            transport: transport,
            sleep: sleep
        )
    }

    deinit {
        // The loop owns the connection, never this public lifetime owner.
        let connection = connection
        Task { await connection.close() }
    }

    /// Starts connecting without subscribing to a channel; inspect `state` for readiness.
    public func connect() async { await connection.start() }

    private func subscribe<Element: Sendable>(
        on channel: String,
        bufferingPolicy: AsyncThrowingStream<Element, Error>.Continuation.BufferingPolicy,
        receive: @escaping @Sendable (Data, AsyncThrowingStream<Element, Error>.Continuation) -> Void
    ) async -> AsyncThrowingStream<Element, Error> {
        let id = UUID()
        var continuation: AsyncThrowingStream<Element, Error>.Continuation!
        let stream = AsyncThrowingStream<Element, Error>(bufferingPolicy: bufferingPolicy) { continuation = $0 }
        let sink = continuation!
        sink.onTermination = { [weak connection] _ in
            Task { await connection?.remove(channel: channel, id: id) }
        }
        await connection.add(channel: channel, id: id, sink: TransmitConnection.Sink(
            receive: { data in receive(data, sink) },
            finish: { error in sink.finish(throwing: error) }
        ))
        return stream
    }

    /// Each call creates an independent consumer; a channel shares one server subscription.
    /// When `skipUndecodable` is `true`, payload decoding errors are ignored instead of finishing the stream.
    public func messages<Payload: Decodable & Sendable>(
        on channel: String,
        as type: Payload.Type = Payload.self,
        bufferingPolicy: AsyncThrowingStream<Payload, Error>.Continuation.BufferingPolicy = .unbounded,
        skipUndecodable: Bool = false
    ) async -> AsyncThrowingStream<Payload, Error> {
        await subscribe(on: channel, bufferingPolicy: bufferingPolicy) { data, sink in
            do {
                sink.yield(try JSONDecoder().decode(type, from: data))
            } catch {
                if !skipUndecodable { sink.finish(throwing: error) }
            }
        }
    }

    /// Delivers raw JSON-encoded payload bytes without decoding them into a Swift type.
    public func rawMessages(
        on channel: String,
        bufferingPolicy: AsyncThrowingStream<Data, Error>.Continuation.BufferingPolicy = .unbounded
    ) async -> AsyncThrowingStream<Data, Error> {
        await subscribe(on: channel, bufferingPolicy: bufferingPolicy) { data, sink in
            sink.yield(data)
        }
    }

    /// Waits for a consumer and the current stream's successful subscribe POST.
    /// Cancelling this wait leaves the message consumer and other waiters active.
    public func awaitSubscribed(_ channel: String) async throws {
        try await connection.awaitSubscribed(channel)
    }

    /// Reopens with fresh credentials. After authenticationFailed, register new consumers.
    public func refreshAuthentication() async { await connection.refreshAuthentication() }

    /// Ends every consumer of a channel and sends an unsubscribe once the stream is open.
    public func unsubscribe(from channel: String) async { await connection.unsubscribe(from: channel) }

    /// Permanently closes the client. Unsubscription is best effort when offline.
    public func close() async { await connection.close() }
}

/// A lock preserves synchronous UID reads outside the connection actor.
private final class StreamIdentity: @unchecked Sendable {
    private let lock = NSLock()
    private var value = UUID().uuidString

    var uid: String {
        lock.lock()
        defer { lock.unlock() }
        return value
    }

    func rotate() {
        lock.lock()
        defer { lock.unlock() }
        value = UUID().uuidString
    }
}

/// Separate ownership lets TransmitClient.deinit cancel a loop that is awaiting network I/O.
actor TransmitConnection {
    private(set) var state: TransmitClient.State = .idle
    private(set) var lastError: (any Error)?
    private nonisolated let identity = StreamIdentity()
    nonisolated var uid: String { identity.uid }
    private let baseURL: URL
    private let tokenProvider: TransmitClient.RefreshingTokenProvider
    private let supportsForcedRefresh: Bool
    private let tokenQueryParameter: String?
    private let requestTimeout: TimeInterval?
    private let requestDecorator: TransmitClient.RequestDecorator?
    private let retryPolicy: RetryPolicy
    private let transport: Transport
    private let sleep: @Sendable (UInt64) async throws -> Void
    private let commands: AsyncStream<Command>
    private let commandSink: AsyncStream<Command>.Continuation
    private var worker: Task<Void, Never>?
    private var sleepTask: Task<Void, Error>?
    private var subscriptionRequest: Task<Void, Error>?
    private var channels: [String: [UUID: Sink]] = [:]
    private var subscribed: Set<String> = []
    private var streamGeneration = UUID()
    private var reconnectGeneration: UInt64 = 0
    private var handledReconnectGeneration: UInt64 = 0
    private var subscriptionErrors: [String: Error] = [:]
    private(set) var stateContinuations: [UUID: AsyncStream<TransmitClient.State>.Continuation] = [:]
    private(set) var subscriptionWaiters: [String: [UUID: CheckedContinuation<Void, Error>]] = [:]

    private enum Command: Sendable {
        case reconcile(String), line(UUID, String), ended(UUID), reconnect(UInt64)
    }

    struct Sink: Sendable {
        let receive: @Sendable (Data) -> Void
        let finish: @Sendable (Error?) -> Void
    }

    init(
        baseURL: URL,
        tokenQueryParameter: String?,
        requestTimeout: TimeInterval?,
        requestDecorator: TransmitClient.RequestDecorator?,
        retryPolicy: RetryPolicy,
        tokenProvider: @escaping TransmitClient.RefreshingTokenProvider,
        supportsForcedRefresh: Bool,
        transport: Transport,
        sleep: @escaping @Sendable (UInt64) async throws -> Void
    ) throws {
        guard ["http", "https"].contains(baseURL.scheme), baseURL.host != nil,
              baseURL.query == nil, baseURL.fragment == nil,
              baseURL.user == nil, baseURL.password == nil else {
            throw TransmitError.invalidBaseURL
        }
        self.baseURL = baseURL
        self.tokenQueryParameter = tokenQueryParameter
        self.requestTimeout = requestTimeout
        self.requestDecorator = requestDecorator
        self.retryPolicy = retryPolicy
        self.tokenProvider = tokenProvider
        self.supportsForcedRefresh = supportsForcedRefresh
        self.transport = transport
        self.sleep = sleep
        var continuation: AsyncStream<Command>.Continuation!
        self.commands = AsyncStream { continuation = $0 }
        self.commandSink = continuation
    }

    private func setState(_ newState: TransmitClient.State) {
        guard state != newState else { return }
        state = newState
        for continuation in stateContinuations.values {
            continuation.yield(newState)
        }
    }

    func stateUpdates() -> AsyncStream<TransmitClient.State> {
        let id = UUID()
        var continuation: AsyncStream<TransmitClient.State>.Continuation!
        let stream = AsyncStream<TransmitClient.State> { continuation = $0 }
        let sink = continuation!
        sink.onTermination = { [weak self] _ in
            Task { await self?.removeStateListener(id) }
        }
        sink.yield(state)
        if state == .closed {
            sink.finish()
        } else {
            stateContinuations[id] = sink
        }
        return stream
    }

    private func removeStateListener(_ id: UUID) {
        stateContinuations.removeValue(forKey: id)
    }

    func start() {
        guard worker == nil, state != .closed, state != .authenticationFailed else { return }
        worker = Task { await self.run() }
    }

    func add(channel: String, id: UUID, sink: Sink) {
        guard state != .closed else {
            sink.finish(TransmitError.closed)
            return
        }
        guard state != .authenticationFailed else {
            sink.finish(lastError)
            return
        }
        subscriptionErrors[channel] = nil
        channels[channel, default: [:]][id] = sink
        if state == .connected && subscribed.contains(channel) {
            resolveSubscriptionWaiters(channel: channel, error: nil)
        }
        commandSink.yield(.reconcile(channel))
        start()
    }

    func awaitSubscribed(_ channel: String) async throws {
        let id = UUID()
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (waiter: CheckedContinuation<Void, Error>) in
                if Task.isCancelled {
                    waiter.resume(throwing: CancellationError())
                } else if state == .closed {
                    waiter.resume(throwing: TransmitError.closed)
                } else if state == .authenticationFailed, let error = lastError {
                    waiter.resume(throwing: error)
                } else if let error = subscriptionErrors[channel] {
                    waiter.resume(throwing: error)
                } else if channels[channel] != nil && state == .connected && subscribed.contains(channel) {
                    waiter.resume()
                } else {
                    subscriptionWaiters[channel, default: [:]][id] = waiter
                }
            }
        } onCancel: {
            Task { await self.cancelSubscriptionWaiter(channel: channel, id: id) }
        }
    }

    private func cancelSubscriptionWaiter(channel: String, id: UUID) {
        let waiter = subscriptionWaiters[channel]?.removeValue(forKey: id)
        if subscriptionWaiters[channel]?.isEmpty == true { subscriptionWaiters[channel] = nil }
        waiter?.resume(throwing: CancellationError())
    }

    private func resolveSubscriptionWaiters(channel: String, error: Error?) {
        let waiters = subscriptionWaiters.removeValue(forKey: channel)
        for waiter in waiters?.values ?? [:].values {
            if let error = error { waiter.resume(throwing: error) }
            else { waiter.resume() }
        }
    }

    private func resolveAllSubscriptionWaiters(error: Error) {
        for channel in Array(subscriptionWaiters.keys) {
            resolveSubscriptionWaiters(channel: channel, error: error)
        }
    }

    func refreshAuthentication() {
        if state == .authenticationFailed {
            setState(.idle)
            lastError = nil
            start()
        } else {
            if state == .connected {
                setState(.reconnecting)
                subscribed.removeAll()
                streamGeneration = UUID()
                subscriptionRequest?.cancel()
            }
            reconnectGeneration += 1
            sleepTask?.cancel()
            commandSink.yield(.reconnect(reconnectGeneration))
        }
    }

    func unsubscribe(from channel: String) {
        finish(channel: channel, error: nil)
        commandSink.yield(.reconcile(channel))
    }

    func close() async {
        guard state != .closed else { return }
        setState(.closed)
        let listeners = Array(stateContinuations.values)
        stateContinuations.removeAll()
        for listener in listeners { listener.finish() }
        streamGeneration = UUID()
        subscribed.removeAll()
        let active = Array(channels.keys)
        for channel in active { finish(channel: channel, error: nil) }
        subscriptionErrors.removeAll()
        resolveAllSubscriptionWaiters(error: TransmitError.closed)
        worker?.cancel()
        sleepTask?.cancel()
        subscriptionRequest?.cancel()
        commandSink.finish()
        await worker?.value
        for channel in active { try? await post("unsubscribe", channel: channel) }
        worker = nil
    }

    func remove(channel: String, id: UUID) {
        channels[channel]?[id] = nil
        if channels[channel]?.isEmpty == true {
            channels[channel] = nil
            subscriptionErrors[channel] = nil
            resolveSubscriptionWaiters(channel: channel, error: TransmitError.notSubscribed(channel))
            commandSink.yield(.reconcile(channel))
        }
    }

    private func finish(channel: String, error: Error?) {
        let sinks = channels.removeValue(forKey: channel)
        subscriptionErrors[channel] = error
        let waiterError = error ?? (state == .closed ? TransmitError.closed : TransmitError.notSubscribed(channel))
        resolveSubscriptionWaiters(channel: channel, error: waiterError)
        for sink in sinks?.values ?? [:].values { sink.finish(error) }
    }

    private func request(_ action: String, channel: String? = nil, forceRefresh: Bool = false) async throws -> URLRequest {
        let uid = self.uid
        let token = try await tokenProvider(forceRefresh)
        var components = URLComponents(url: baseURL.appendingPathComponent("__transmit/\(action)"),
                                       resolvingAgainstBaseURL: false)!
        var query: [URLQueryItem] = []
        if channel == nil { query.append(URLQueryItem(name: "uid", value: uid)) }
        if let key = tokenQueryParameter, let token = token {
            query.append(URLQueryItem(name: key, value: token))
        }
        components.queryItems = query.isEmpty ? nil : query
        var request = URLRequest(url: components.url!)
        if let token = token { request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization") }
        if let channel = channel {
            request.httpMethod = "POST"
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
            request.httpBody = try JSONEncoder().encode(["uid": uid, "channel": channel])
            if let requestTimeout = requestTimeout { request.timeoutInterval = requestTimeout }
        } else {
            request.setValue("text/event-stream", forHTTPHeaderField: "Accept")
        }
        if let requestDecorator = requestDecorator {
            try await requestDecorator(&request)
        }
        return request
    }

    private func post(_ action: String, channel: String) async throws {
        do {
            try await transport.send(request(action, channel: channel))
        } catch TransmitError.httpStatus(401) where supportsForcedRefresh {
            try await transport.send(request(action, channel: channel, forceRefresh: true))
        }
    }

    private func openStream() async throws -> EventConnection {
        do {
            return try await transport.open(request("events"))
        } catch TransmitError.httpStatus(401) where supportsForcedRefresh {
            return try await transport.open(request("events", forceRefresh: true))
        }
    }

    private func reconcilePost(_ action: String, channel: String) async throws {
        let request = Task { try await post(action, channel: channel) }
        subscriptionRequest = request
        defer { subscriptionRequest = nil }
        try await request.value
    }

    private func reconcile(_ channel: String) async {
        guard state == .connected else { return }
        if channels[channel] != nil && !subscribed.contains(channel) {
            let generation = streamGeneration
            do {
                try await reconcilePost("subscribe", channel: channel)
                guard generation == streamGeneration else { return }
                subscribed.insert(channel)
                if channels[channel] != nil { resolveSubscriptionWaiters(channel: channel, error: nil) }
            } catch {
                guard generation == streamGeneration else { return }
                finish(channel: channel, error: error)
            }
        } else if channels[channel] == nil && subscribed.remove(channel) != nil {
            try? await reconcilePost("unsubscribe", channel: channel)
        }
    }

    private func run() async {
        var delay = retryPolicy.baseDelayNanoseconds
        var authenticationFailures = 0
        var failedAttempts = 0
        var iterator = commands.makeAsyncIterator()
        while !Task.isCancelled {
            // Late cleanup of an old stream must never delete its replacement's UID mapping.
            identity.rotate()
            setState(state == .idle ? .connecting : .reconnecting)
            var reconnectImmediately = false
            do {
                let connection = try await openStream()
                let generation = UUID()
                streamGeneration = generation
                let reader = Task {
                    do {
                        for try await line in connection.lines { commandSink.yield(.line(generation, line)) }
                    } catch { /* EOF and network errors both reconnect. */ }
                    commandSink.yield(.ended(generation))
                }
                defer { reader.cancel(); connection.cancel(); subscribed.removeAll() }
                try Task.checkCancellation()
                delay = retryPolicy.baseDelayNanoseconds
                authenticationFailures = 0
                failedAttempts = 0
                lastError = nil
                setState(.connected)
                for channel in Array(channels.keys) { await reconcile(channel) }
                connectionLoop: while let command = await iterator.next() {
                    switch command {
                    case .reconcile(let channel):
                        await reconcile(channel)
                    case .line(let source, let line):
                        if source == streamGeneration, let event = SSEParser.parse(line) {
                            for sink in channels[event.channel]?.values ?? [:].values { sink.receive(event.payload) }
                        }
                    case .reconnect(let generation):
                        if generation > handledReconnectGeneration {
                            handledReconnectGeneration = generation
                            reconnectImmediately = true
                            break connectionLoop
                        }
                    case .ended(let source):
                        if source == streamGeneration { break connectionLoop }
                    }
                }
            } catch {
                if Task.isCancelled { break }
                lastError = error
                failedAttempts += 1
                switch error as? TransmitError {
                case .httpStatus(401), .httpStatus(403): authenticationFailures += 1
                default: authenticationFailures = 0
                }
                if authenticationFailures == 3 {
                    setState(.authenticationFailed)
                    for channel in Array(channels.keys) { finish(channel: channel, error: error) }
                    resolveAllSubscriptionWaiters(error: error)
                    break
                }
                if let maxAttempts = retryPolicy.maxAttempts, failedAttempts >= maxAttempts {
                    setState(.idle)
                    for channel in Array(channels.keys) { finish(channel: channel, error: error) }
                    resolveAllSubscriptionWaiters(error: error)
                    break
                }
            }
            if Task.isCancelled { break }
            setState(.reconnecting)
            if reconnectImmediately { continue }
            let currentGeneration = reconnectGeneration
            let sleepDuration = retryPolicy.delayNanoseconds(for: delay)
            let task = Task { try await sleep(sleepDuration) }
            sleepTask = task
            do {
                try await task.value
                sleepTask = nil
            } catch {
                sleepTask = nil
                if reconnectGeneration > currentGeneration && !Task.isCancelled {
                    handledReconnectGeneration = reconnectGeneration
                    continue
                }
                break
            }
            delay = min(delay * 2, retryPolicy.maxDelayNanoseconds)
        }
        worker = nil
    }
}
