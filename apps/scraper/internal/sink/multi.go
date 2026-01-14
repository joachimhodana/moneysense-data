package sink

// MultiSink fans out events to multiple sinks
type MultiSink struct {
	sinks []Sink
}

func NewMultiSink(sinks ...Sink) *MultiSink {
	return &MultiSink{sinks: sinks}
}

func (m *MultiSink) RoundStart(ev RoundStartEvent) error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.RoundStart(ev); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (m *MultiSink) PriceChange(ev PriceChangeEvent) error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.PriceChange(ev); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (m *MultiSink) WSError(ev WSErrorEvent) error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.WSError(ev); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (m *MultiSink) Close() error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.Close(); err != nil {
			lastErr = err
		}
	}
	return lastErr
}
