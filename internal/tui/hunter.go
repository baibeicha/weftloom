package tui

import (
	"fmt"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/charmbracelet/lipgloss/table"

	"github.com/baibeicha/weftloom/internal/exec"
	"github.com/baibeicha/weftloom/pkg/metrics"
)

// HunterLiveMsg provides real-time state from the Capacity Hunter.
type HunterLiveMsg struct {
	CurrentStep     int
	TargetRPS       int
	SafeCapacityRPS int
	LiveSummary     metrics.Summary
	CompletedSteps  []exec.HunterStepResult
	IsDone          bool
	FinalReport     *exec.HunterReport
}

// HunterModel is a BubbleTea model for live interactive capacity hunting.
type HunterModel struct {
	updateCh   <-chan HunterLiveMsg
	currentMsg HunterLiveMsg
	service    string
	method     string
	target     string
	transport  string
	sloP99     time.Duration
	sloErrRate float64
	quitting   bool
}

func NewHunterModel(
	updateCh <-chan HunterLiveMsg,
	service, method, target, transport string,
	sloP99 time.Duration,
	sloErrRate float64,
) HunterModel {
	return HunterModel{
		updateCh:   updateCh,
		service:    service,
		method:     method,
		target:     target,
		transport:  transport,
		sloP99:     sloP99,
		sloErrRate: sloErrRate,
	}
}

func waitForHunterUpdate(ch <-chan HunterLiveMsg) tea.Cmd {
	return func() tea.Msg {
		msg, ok := <-ch
		if !ok {
			return nil
		}
		return msg
	}
}

func (m HunterModel) Init() tea.Cmd {
	return waitForHunterUpdate(m.updateCh)
}

func (m HunterModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		if msg.String() == "q" || msg.String() == "ctrl+c" {
			m.quitting = true
			return m, tea.Quit
		}
	case HunterLiveMsg:
		m.currentMsg = msg
		if msg.IsDone {
			m.quitting = true
			return m, tea.Quit
		}
		return m, waitForHunterUpdate(m.updateCh)
	}
	return m, nil
}

func (m HunterModel) View() string {
	if m.currentMsg.IsDone && m.currentMsg.FinalReport != nil {
		return RenderHunterReport(m.currentMsg.FinalReport, m.service, m.method, m.target, m.transport)
	}

	var b strings.Builder

	// Header
	headerTag := titleStyle.Render("WEFTLOOM CAPACITY HUNTER")
	statusTag := warnStyle.Render("HUNTING ACTIVE")
	b.WriteString(fmt.Sprintf("\n  %s  %s\n\n", headerTag, statusTag))

	meta := fmt.Sprintf(" Target: %s  |  Service: %s  |  Method: %s (%s)  |  SLO p99: %v",
		headerLabelStyle.Render(m.target),
		headerLabelStyle.Render(m.service),
		headerLabelStyle.Render(m.method),
		m.transport,
		valueStyle.Render(fmt.Sprintf("%v", m.sloP99)),
	)
	b.WriteString(meta + "\n\n")

	// Top Cards
	cardWidth := 24
	fixedCard := cardStyle.Copy().Width(cardWidth)

	currentStepVal := fmt.Sprintf("Step %d (%d RPS)", m.currentMsg.CurrentStep, m.currentMsg.TargetRPS)
	stepCard := fixedCard.Render(
		lipgloss.JoinVertical(
			lipgloss.Left,
			headerLabelStyle.Render("CURRENT STEP"),
			valueStyle.Render(currentStepVal),
			subTitleStyle.Render("Ramping load"),
		),
	)

	safeVal := fmt.Sprintf("%d RPS", m.currentMsg.SafeCapacityRPS)
	safeCard := fixedCard.Render(
		lipgloss.JoinVertical(
			lipgloss.Left,
			headerLabelStyle.Render("SAFE CAPACITY"),
			successStyle.Copy().Foreground(colorGreen).Render(safeVal),
			subTitleStyle.Render("Verified safe"),
		),
	)

	liveSum := m.currentMsg.LiveSummary
	liveRPSVal := fmt.Sprintf("%.1f RPS", liveSum.ActualRPS)
	liveCard := fixedCard.Render(
		lipgloss.JoinVertical(
			lipgloss.Left,
			headerLabelStyle.Render("LIVE RATE"),
			valueStyle.Render(liveRPSVal),
			subTitleStyle.Render(fmt.Sprintf("Sent: %d | Err: %d", liveSum.MessagesSent, liveSum.TotalErrors)),
		),
	)

	cardsRow := lipgloss.JoinHorizontal(lipgloss.Top, stepCard, safeCard, liveCard)
	b.WriteString(cardsRow + "\n\n")

	// Live Steps Table
	t := table.New().
		Border(lipgloss.RoundedBorder()).
		BorderStyle(lipgloss.NewStyle().Foreground(colorBlue)).
		Headers("STEP", "TARGET RPS", "STATUS", "ACTUAL RPS", "p50", "p95", "p99", "ERRORS").
		StyleFunc(func(row, col int) lipgloss.Style {
			if row == 0 {
				return lipgloss.NewStyle().Bold(true).Foreground(colorCyan).Padding(0, 1)
			}
			return lipgloss.NewStyle().Foreground(colorLight).Padding(0, 1)
		})

	for _, s := range m.currentMsg.CompletedSteps {
		statusText := successStyle.Render("PASS")
		if !s.Result.Passed {
			statusText = errorStyle.Render("FAIL")
		}
		sum := s.Result.Summary
		t.Row(
			fmt.Sprintf("Step %d", s.StepIndex),
			fmt.Sprintf("%d RPS", s.TargetRPS),
			statusText,
			fmt.Sprintf("%.1f RPS", sum.ActualRPS),
			fmt.Sprintf("%v", sum.MsgP50.Round(time.Microsecond)),
			fmt.Sprintf("%v", sum.MsgP95.Round(time.Microsecond)),
			fmt.Sprintf("%v", sum.MsgP99.Round(time.Microsecond)),
			fmt.Sprintf("%d", sum.TotalErrors),
		)
	}

	// Active row
	if m.currentMsg.CurrentStep > len(m.currentMsg.CompletedSteps) {
		t.Row(
			fmt.Sprintf("Step %d", m.currentMsg.CurrentStep),
			fmt.Sprintf("%d RPS", m.currentMsg.TargetRPS),
			warnStyle.Render("RUNNING"),
			fmt.Sprintf("%.1f RPS", liveSum.ActualRPS),
			fmt.Sprintf("%v", liveSum.MsgP50.Round(time.Microsecond)),
			fmt.Sprintf("%v", liveSum.MsgP95.Round(time.Microsecond)),
			fmt.Sprintf("%v", liveSum.MsgP99.Round(time.Microsecond)),
			fmt.Sprintf("%d", liveSum.TotalErrors),
		)
	}

	b.WriteString(" " + t.Render() + "\n\n")
	b.WriteString(subTitleStyle.Render(" Press 'q' or Ctrl+C to stop hunter early.") + "\n")

	return b.String()
}

// RenderHunterReport renders a clean, perfectly aligned final terminal report for the Capacity Hunter.
func RenderHunterReport(rep *exec.HunterReport, service, method, target, transport string) string {
	var b strings.Builder

	// Header
	headerTag := titleStyle.Render("WEFTLOOM CAPACITY HUNTER")
	statusTag := successStyle.Render("COMPLETED")
	if rep.SafeCapacityRPS == 0 {
		statusTag = errorStyle.Render("SLO FAILED")
	}
	b.WriteString(fmt.Sprintf("\n  %s  %s\n\n", headerTag, statusTag))

	meta := fmt.Sprintf(" Target: %s  |  Service: %s  |  Method: %s (%s)",
		headerLabelStyle.Render(target),
		headerLabelStyle.Render(service),
		headerLabelStyle.Render(method),
		transport,
	)
	b.WriteString(meta + "\n\n")

	// Top Summary Cards with clean fixed minimum width
	cardWidth := 25
	fixedCard := cardStyle.Copy().Width(cardWidth)

	safeCapVal := fmt.Sprintf("%d RPS", rep.SafeCapacityRPS)
	safeCard := fixedCard.Render(
		lipgloss.JoinVertical(
			lipgloss.Left,
			headerLabelStyle.Render("SAFE CAPACITY"),
			successStyle.Copy().Foreground(colorGreen).Render(safeCapVal),
			subTitleStyle.Render(fmt.Sprintf("Max Tested: %d RPS", rep.MaxAttemptedRPS)),
		),
	)

	passedSteps := 0
	for _, s := range rep.Steps {
		if s.Result.Passed {
			passedSteps++
		}
	}
	progressVal := fmt.Sprintf("%d / %d Passed", passedSteps, len(rep.Steps))
	progressCard := fixedCard.Render(
		lipgloss.JoinVertical(
			lipgloss.Left,
			headerLabelStyle.Render("STEP PROGRESS"),
			valueStyle.Render(progressVal),
			subTitleStyle.Render(fmt.Sprintf("Evaluated Steps: %d", len(rep.Steps))),
		),
	)

	// Keep stop reason neat and truncate or wrap safely
	stopReason := rep.StopReason
	if len(stopReason) > 40 {
		stopReason = stopReason[:37] + "..."
	}
	stopReasonCard := fixedCard.Copy().Width(cardWidth + 12).Render(
		lipgloss.JoinVertical(
			lipgloss.Left,
			headerLabelStyle.Render("STOP REASON"),
			warnStyle.Render(stopReason),
			subTitleStyle.Render("Termination Verdict"),
		),
	)

	cardsRow := lipgloss.JoinHorizontal(lipgloss.Top, safeCard, progressCard, stopReasonCard)
	b.WriteString(cardsRow + "\n\n")

	// Step Breakdown Table with consistent padding and styles
	t := table.New().
		Border(lipgloss.RoundedBorder()).
		BorderStyle(lipgloss.NewStyle().Foreground(colorBlue)).
		Headers("STEP", "TARGET RPS", "STATUS", "ACTUAL RPS", "p50", "p95", "p99", "ERRORS").
		StyleFunc(func(row, col int) lipgloss.Style {
			if row == 0 {
				return lipgloss.NewStyle().Bold(true).Foreground(colorCyan).Padding(0, 1)
			}
			return lipgloss.NewStyle().Foreground(colorLight).Padding(0, 1)
		})

	for _, s := range rep.Steps {
		statusText := successStyle.Render("PASS")
		if !s.Result.Passed {
			statusText = errorStyle.Render("FAIL")
		}

		sum := s.Result.Summary
		t.Row(
			fmt.Sprintf("Step %d", s.StepIndex),
			fmt.Sprintf("%d RPS", s.TargetRPS),
			statusText,
			fmt.Sprintf("%.1f RPS", sum.ActualRPS),
			fmt.Sprintf("%v", sum.MsgP50.Round(time.Microsecond)),
			fmt.Sprintf("%v", sum.MsgP95.Round(time.Microsecond)),
			fmt.Sprintf("%v", sum.MsgP99.Round(time.Microsecond)),
			fmt.Sprintf("%d", sum.TotalErrors),
		)
	}

	b.WriteString(" " + t.Render() + "\n")

	// If there are violations, render a detailed alert box
	var violations []string
	for _, s := range rep.Steps {
		if len(s.Result.Violations) > 0 {
			for _, v := range s.Result.Violations {
				violations = append(violations, fmt.Sprintf("- Step %d (%d RPS): %s", s.StepIndex, s.TargetRPS, v))
			}
		}
	}

	if len(violations) > 0 {
		vBox := lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(colorRed).
			Padding(0, 1).
			Margin(1, 0).
			Render(
				lipgloss.JoinVertical(
					lipgloss.Left,
					errorStyle.Render("SLO VIOLATIONS DETECTED:"),
					strings.Join(violations, "\n"),
				),
			)
		b.WriteString("\n " + vBox + "\n")
	}

	b.WriteString("\n")
	return b.String()
}