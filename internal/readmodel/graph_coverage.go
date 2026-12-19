package readmodel

// GraphCoverage identifies the evidence behind one directed graph
// measurement. The owner supplies it with the count at the same read cut.
// Legacy readers that cannot attest a cut leave the field absent.
type GraphCoverage struct {
	Version               int    `json:"version"`
	ScopeID               string `json:"scope_id"`
	MeasurementGeneration uint64 `json:"measurement_generation"`
	Direction             string `json:"direction"`
	Coverage              string `json:"coverage"`
	Measurement           string `json:"measurement"`
	Continuity            string `json:"continuity"`
}
