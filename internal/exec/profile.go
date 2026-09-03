package exec

import "time"

type ProfileKind string

const (
	ProfileConstant ProfileKind = "constant"
	ProfileRampUp   ProfileKind = "ramp-up"
	ProfileRampDown ProfileKind = "ramp-down"
	ProfileStep     ProfileKind = "step"
	ProfileSpike    ProfileKind = "spike"
)

type ProfileStage struct {
	Kind      ProfileKind   `json:"kind"`
	StartRPS  int           `json:"start_rps"`
	TargetRPS int           `json:"target_rps"`
	Duration  time.Duration `json:"duration"`
}

type LoadProfile struct {
	Stages []ProfileStage `json:"stages"`
}

func NewConstantProfile(rps int, duration time.Duration) *LoadProfile {
	return &LoadProfile{
		Stages: []ProfileStage{
			{Kind: ProfileConstant, StartRPS: rps, TargetRPS: rps, Duration: duration},
		},
	}
}

func NewRampProfile(startRPS, targetRPS int, duration time.Duration) *LoadProfile {
	return &LoadProfile{
		Stages: []ProfileStage{
			{Kind: ProfileRampUp, StartRPS: startRPS, TargetRPS: targetRPS, Duration: duration},
		},
	}
}

func NewStepProfile(startRPS, stepRPS, maxRPS int, stepDur time.Duration) *LoadProfile {
	var stages []ProfileStage
	for current := startRPS; current <= maxRPS; current += stepRPS {
		stages = append(stages, ProfileStage{
			Kind:      ProfileStep,
			StartRPS:  current,
			TargetRPS: current,
			Duration:  stepDur,
		})
	}
	return &LoadProfile{Stages: stages}
}

func NewSpikeProfile(baseRPS, spikeRPS int, baseDur, spikeDur time.Duration) *LoadProfile {
	return &LoadProfile{
		Stages: []ProfileStage{
			{Kind: ProfileConstant, StartRPS: baseRPS, TargetRPS: baseRPS, Duration: baseDur},
			{Kind: ProfileSpike, StartRPS: spikeRPS, TargetRPS: spikeRPS, Duration: spikeDur},
			{Kind: ProfileConstant, StartRPS: baseRPS, TargetRPS: baseRPS, Duration: baseDur},
		},
	}
}

func (p *LoadProfile) TotalDuration() time.Duration {
	var total time.Duration
	for _, stage := range p.Stages {
		total += stage.Duration
	}
	return total
}

func (p *LoadProfile) GetTargetRPS(elapsed time.Duration) int {
	if len(p.Stages) == 0 {
		return 0
	}

	var accumulated time.Duration
	for _, stage := range p.Stages {
		stageEnd := accumulated + stage.Duration
		if elapsed < stageEnd || stage.Duration == 0 {
			if stage.StartRPS == stage.TargetRPS || stage.Duration == 0 {
				return stage.TargetRPS
			}
			// Linear interpolation for ramp
			fraction := float64(elapsed-accumulated) / float64(stage.Duration)
			if fraction > 1.0 {
				fraction = 1.0
			}
			return int(float64(stage.StartRPS) + fraction*float64(stage.TargetRPS-stage.StartRPS))
		}
		accumulated = stageEnd
	}

	// Beyond all stages, return last target
	return p.Stages[len(p.Stages)-1].TargetRPS
}
