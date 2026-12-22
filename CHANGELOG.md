# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `requestDecorator: RequestDecorator?` (`@Sendable (inout URLRequest) async throws -> Void`) invoked before every GET and POST request after standard headers, body, and timeout are configured.
- `requestTimeout: TimeInterval?` to apply a separate timeout to subscribe/unsubscribe POST requests without altering the SSE idle timeout.
- `skipUndecodable: Bool = false` parameter on `messages(on:as:bufferingPolicy:skipUndecodable:)` to ignore payload decoding errors without ending the consumer stream.
- `rawMessages(on:bufferingPolicy:) -> AsyncThrowingStream<Data, Error>` to consume raw JSON-encoded payload bytes.
- `refreshingTokenProvider: RefreshingTokenProvider` (`@Sendable (_ forceRefresh: Bool) async throws -> String?`) initializer performing one immediate forced retry on HTTP 401 for both GET and POST requests before counting a failure.
- `stateUpdates: AsyncStream<State>` emitting the current connection state immediately and each subsequent distinct transition until closed.
- Public `RetryPolicy` (`baseDelay`, `maxDelay`, `jitter`, `maxAttempts`) with defaults preserving the existing 1–30 second exponential backoff ladder without jitter or attempt limit.

### Fixed
- `refreshAuthentication()` during backoff now cancels the active backoff sleep immediately and tags queued `.reconnect` commands with a generation counter so stale reconnects are ignored after connecting.
- Updated `README.md` installation snippet from `0.1.2` to `0.1.4`.

## [0.1.4] - 2026-10-21

### Fixed
- Rotated stream UIDs on every connection attempt to prevent late-close subscription races on AdonisJS Transmit 3 (`#2`).

## [0.1.3] - 2026-10-21

### Changed
- Tested AdonisJS 7 and `@adonisjs/transmit` 3 compatibility alongside AdonisJS 6 in CI.

## [0.1.2] - 2026-10-16

### Changed
- Updated package documentation and examples to use chat and notification scenarios, including subscription replay and explicit start patterns.

## [0.1.1] - 2026-10-15

### Added
- Channel subscription confirmation (`awaitSubscribed`) and immediate connection refresh handling.

## [0.1.0] - 2026-10-15

### Added
- Initial native Swift client for AdonisJS Transmit with Swift 6 safety, bounded authentication retries, AdonisJS/SwiftUI end-to-end example, and integration tests.
