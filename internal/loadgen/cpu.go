package loadgen

import "runtime"

func numCPU() int { return runtime.NumCPU() }
