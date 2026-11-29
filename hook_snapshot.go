package resty

// Read-only hook discovery (M2-05; 13-obs §5.2, hook spec §6.1.2, appendix
// F Q5). The snapshot facility exists for test assertions and runtime
// diagnostics; it is built strictly on demand and never touches the dispatch
// path, so it costs zero on the hot path (13-obs §5.2).

// HookSnapshot is a read-only view of a Client's hook registration state
// (13-obs §5.2). Every slice is freshly allocated by Hooks and holds plain
// value entries: mutating a returned snapshot can never affect the
// registries the dispatch engine reads, and neither the internal slices nor
// any hook function pointer is exposed (§5.2, hook spec §6.1.2 deep-copy
// requirement).
type HookSnapshot struct {
	BeforeRequest  []HookInfo // HK-001
	RequestBuilt   []HookInfo // HK-010
	AfterResponse  []HookInfo // HK-002
	AfterDecode    []HookInfo // HK-011 (post-decode observation, reverse order; hook spec appendix F Q1)
	OnError        []HookInfo // HK-003
	RetryCondition []HookInfo // HK-004
	OnRetry        []HookInfo // HK-005
	OnPanic        []HookInfo // HK-006
	Transport      []HookInfo // HK-007
}

// HookInfo describes one registered hook instance without exposing the hook
// function itself (13-obs §5.2: a snapshot MUST NOT expose hook function
// pointers or internal implementation details).
type HookInfo struct {
	Index int    // position of the hook in its registration slice
	Level string // registration level: "client" or "request"
}

// Hooks returns a read-only snapshot of the Client-level hook registrations
// (11-api §2.3, hook spec §6.1.2, appendix F Q5). It is safe to call at any
// time: the snapshot is constructed on demand, so the dispatch path stays
// free of any snapshot overhead (13-obs §5.2), and every returned slice is
// an independent copy of value entries — modifying the snapshot cannot
// influence the engine (hook spec §6.1.2: deep copy, no internal slices
// exposed).
//
// The snapshot covers the Client-level registries only: Request-level hooks
// live on each *Request and are not reachable from the Client. Consequently
// every HookInfo.Level in the result is "client" and HookInfo.Index is the
// position in the corresponding Client-level slice. Registries without any
// hook are reported as nil slices (len == 0).
func (c *Client) Hooks() HookSnapshot {
	return HookSnapshot{
		BeforeRequest:  clientHookInfos(len(c.onBeforeRequest)),
		RequestBuilt:   clientHookInfos(len(c.onRequestBuilt)),
		AfterResponse:  clientHookInfos(len(c.onAfterResponse)),
		AfterDecode:    clientHookInfos(len(c.onAfterDecode)),
		OnError:        clientHookInfos(len(c.onError)),
		RetryCondition: clientHookInfos(len(c.retryConditions)),
		OnRetry:        clientHookInfos(len(c.onRetry)),
		OnPanic:        clientHookInfos(len(c.onPanic)),
		Transport:      clientHookInfos(len(c.transportWrappers)),
	}
}

// clientHookInfos builds the snapshot entries of one Client-level registry:
// n value entries with ascending Index and Level "client". It allocates
// exactly one slice and performs no formatting (G-08: snapshot construction
// is fmt-free); an empty registry yields nil.
func clientHookInfos(n int) []HookInfo {
	if n == 0 {
		return nil
	}
	infos := make([]HookInfo, n)
	for i := range infos {
		infos[i] = HookInfo{Index: i, Level: "client"}
	}
	return infos
}
