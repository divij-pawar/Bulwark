package costsim

import "testing"

func TestSimulationIsSaneAndDeterministic(t *testing.T) {
	o := Defaults()
	o.CapacityPerReplica = 20_000
	o.PeakRate = 150_000
	a, b := Run(o), Run(o)
	if a.SavingsPct != b.SavingsPct {
		t.Fatal("simulation is not deterministic for a fixed seed")
	}
	if a.StaticReplicas < 10 || a.AutoAvgReplicas >= float64(a.StaticReplicas) {
		t.Fatalf("implausible result: %+v", a)
	}
	if a.SavingsPct <= 0 || a.SavingsPct >= 90 {
		t.Fatalf("savings %.1f%% out of range", a.SavingsPct)
	}
	// With no headroom and no trough there is nothing to save.
	o.TroughRatio, o.Bursts, o.StaticHeadroom = 1, 0, 1
	if flat := Run(o); flat.SavingsPct > 15 {
		t.Fatalf("flat traffic should save little, got %.1f%%", flat.SavingsPct)
	}
}
