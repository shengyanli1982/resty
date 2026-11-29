package resty

// Request-level hook registration API (M2-05; 11-api §3.5/§3.6, hook spec
// §6.1, appendix C, decision D-24).
//
// Request-level hooks extend the Client-level registries for this request
// only. The engine never merges or copies the two levels: it walks the
// Client-level and the Request-level slice as two read-only segments in one
// pass (12-perf §4.2, segmented iteration). For pre-hooks and event hooks
// (HK-001/003/004/005/010) the Client-level segment runs first, then the
// Request-level one; the post-hooks (HK-002/011) run in reverse, so the
// Request-level hooks exit first and the onion closes symmetrically
// (10-arch §8.3, hook spec §6.3.2).
//
// A *Request is built by a single goroutine (hook spec §6.1.3): these
// registration methods perform no synchronization and MUST NOT be called
// concurrently. Registration semantics otherwise match the Client level
// (§6.1.1): append-only, a nil hook is ignored with a V(1) log line and
// never panics, and every method returns the receiver for chaining. The
// slices are lazily initialized by the first registration (12-perf §2.1).
//
// HK-006 OnPanic deliberately has no Request-level registration (11-api
// §3.6, appendix B.6): panics are an exceptional path and are observed
// uniformly at the Client level.

// OnBeforeRequest appends h to the Request-level HK-001 registry and returns
// r for chaining (11-api §3.6). h runs on every attempt, after all
// Client-level HK-001 hooks (hook spec §6.3.2), with the same short-circuit
// semantics as the Client-level registration. A nil h is ignored with a V(1)
// log line (§6.1.1).
func (r *Request) OnBeforeRequest(h RequestHook) *Request {
	if h == nil {
		r.logNilHook(HookIDOnBeforeRequest)
		return r
	}
	r.reqOnBeforeRequest = append(r.reqOnBeforeRequest, h)
	return r
}

// OnRequestBuilt appends h to the Request-level HK-010 registry and returns r
// for chaining (11-api §3.6): a wire rewrite effective for this request
// only. h runs on every attempt after the *http.Request is fully built and
// before RoundTrip, after all Client-level HK-010 hooks, and sees only the
// native *http.Request (hook spec §4.1.1 HK-010). Resource responsibility:
// the hook MUST NOT close httpReq.Body — body ownership (original or
// hook-installed) stays with the engine (RawRequestHook, hook spec §5.4.3).
// A nil h is ignored with a V(1) log line (§6.1.1).
func (r *Request) OnRequestBuilt(h RawRequestHook) *Request {
	if h == nil {
		r.logNilHook(HookIDOnRequestBuilt)
		return r
	}
	r.reqOnRequestBuilt = append(r.reqOnRequestBuilt, h)
	return r
}

// OnAfterResponse appends h to the Request-level HK-002 registry and returns
// r for chaining (11-api §3.6). Under the default reverse dispatch of the
// post-hooks, Request-level HK-002 hooks exit first, before the Client-level
// ones (hook spec §6.3.2, onion symmetry). A nil h is ignored with a V(1)
// log line (§6.1.1).
func (r *Request) OnAfterResponse(h ResponseHook) *Request {
	if h == nil {
		r.logNilHook(HookIDOnAfterResponse)
		return r
	}
	r.reqOnAfterResponse = append(r.reqOnAfterResponse, h)
	return r
}

// OnError appends h to the Request-level HK-003 registry and returns r for
// chaining (11-api §3.6). h runs exactly once when this request finally
// fails, after all Client-level HK-003 hooks (hook spec §6.3.2); it is
// event-style and void. A nil h is ignored with a V(1) log line (§6.1.1).
func (r *Request) OnError(h ErrorHook) *Request {
	if h == nil {
		r.logNilHook(HookIDOnError)
		return r
	}
	r.reqOnError = append(r.reqOnError, h)
	return r
}

// AddRetryCondition appends f to the Request-level HK-004 registry and
// returns r for chaining (decision D-24; 11-api §3.5, hook spec appendix C).
// Request-level predicates run after the Client-level ones and OR-reduce
// with them into the retry decision (hook spec §6.3.2); the same purity
// rules apply (no I/O, no argument mutation, no sleeping). A nil f is
// ignored with a V(1) log line (§6.1.1).
func (r *Request) AddRetryCondition(f RetryConditionFunc) *Request {
	if f == nil {
		r.logNilHook(HookIDRetryCondition)
		return r
	}
	r.reqRetryConditions = append(r.reqRetryConditions, f)
	return r
}

// OnRetry appends h to the Request-level HK-005 registry and returns r for
// chaining (11-api §3.6). h runs after a retry of this request has been
// decided and the backoff wait has completed, after all Client-level HK-005
// hooks, with the 1-based attempt argument (hook spec §4.1.1 HK-005, §6.3.2,
// appendix F Q2). A nil h is ignored with a V(1) log line (§6.1.1).
func (r *Request) OnRetry(h RetryHook) *Request {
	if h == nil {
		r.logNilHook(HookIDOnRetry)
		return r
	}
	r.reqOnRetry = append(r.reqOnRetry, h)
	return r
}

// OnAfterDecode appends h to the Request-level HK-011 registry and returns r
// for chaining (11-api §3.6, hook spec appendix B.16/C): a decode-outcome
// observer effective for this request only. h runs after the HK-009 decoder
// finished and before the response is returned; under the default reverse
// dispatch of the post-hooks the Request-level HK-011 hooks exit first
// (hook spec §6.3.2). The parameter type is AfterDecodeHook — the
// five-parameter void signature of appendix B.16 (see the Client-level
// OnAfterDecode note). A nil h is ignored with a V(1) log line (§6.1.1).
func (r *Request) OnAfterDecode(h AfterDecodeHook) *Request {
	if h == nil {
		r.logNilHook(HookIDOnAfterDecode)
		return r
	}
	r.reqOnAfterDecode = append(r.reqOnAfterDecode, h)
	return r
}

// logNilHook emits the V(1) notice required by hook spec §6.1.1 when a
// Request-level registration method receives a nil hook: the registration is
// ignored (defensive design for conditional registration) and never panics.
// Called on the cold registration path only; the message is a literal
// constant and the keys follow 13-obs §2.3 (hook_id, level). The logger is
// the one configured on the owning Client.
func (r *Request) logNilHook(hookID string) {
	if r.client.logger.V(1).Enabled() {
		r.client.logger.V(1).Info("resty: nil hook ignored",
			"hook_id", hookID, "level", "request")
	}
}
