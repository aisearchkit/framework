package transport

// NewAuto selects the best transport that is currently qualified for the
// framework's HTTP workload. The native Reactor remains opt-in until its
// isolated CI comparison meets the Standard throughput and tail-latency
// acceptance thresholds. io_uring is not selected until a complete backend is
// implemented and validated; platform support alone is not a performance test.
//
// Standard is therefore the current automatic choice. Keeping this policy at
// the transport composition boundary lets future qualified backends be added
// without changing application configuration.
func NewAuto() Transport {
	return Standard{}
}
