package tui

import (
	"fmt"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

var (
	// Colors
	colorCyan   = lipgloss.Color("#00f2fe")
	colorBlue   = lipgloss.Color("#4facfe")
	colorGreen  = lipgloss.Color("#10b981")
	colorYellow = lipgloss.Color("#f59e0b")
	colorRed    = lipgloss.Color("#ef4444")
	colorGray   = lipgloss.Color("#718096")
	colorDarkBg = lipgloss.Color("#121a2b")
	colorLight  = lipgloss.Color("#f7fafc")

	// Base Styles
	titleStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorDarkBg).
			Background(colorCyan).
			Padding(0, 2).
			MarginRight(1)

	subTitleStyle = lipgloss.NewStyle().
			Foreground(colorGray).
			Italic(true)

	cardStyle = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(colorBlue).
			Padding(0, 1).
			MarginRight(1)

	headerLabelStyle = lipgloss.NewStyle().
				Bold(true).
				Foreground(colorCyan)

	valueStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorLight)

	successStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorGreen)

	warnStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorYellow)

	errorStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorRed)

	barFilledStyle = lipgloss.NewStyle().Foreground(colorCyan)
	barEmptyStyle  = lipgloss.NewStyle().Foreground(colorGray)
)

type progressMsg metrics.Summary
type finalMsg metrics.Summary

// Model is the Bubble Tea model for the live load test TUI.
type Model struct {
	progressCh    <-chan metrics.Summary
	summary       metrics.Summary
	isFinal       bool
	isPaused      bool
	service       string
	method        string
	target        string
	transport     string
	concurrency   int
	targetRPS     int
	seed          int64
	quitting      bool
	OnTogglePause func() bool
	OnAdjustRPS   func(delta int)
}

func NewModel(progressCh <-chan metrics.Summary, service, method, target, transport string, concurrency, targetRPS int, seed int64) Model {
	return Model{
		progressCh:  progressCh,
		service:     service,
		method:      method,
		target:      target,
		transport:   transport,
		concurrency: concurrency,
		targetRPS:   targetRPS,
		seed:        seed,
	}
}

func waitForProgress(ch <-chan metrics.Summary) tea.Cmd {
	return func() tea.Msg {
		if ch == nil {
			return nil
		}
		sum, ok := <-ch
		if !ok {
			return finalMsg{}
		}
		return progressMsg(sum)
	}
}

func (m Model) Init() tea.Cmd {
	return waitForProgress(m.progressCh)
}

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.String() {
		case "q", "ctrl+c", "esc":
			m.quitting = true
			return m, tea.Quit
		case " ":
			if m.OnTogglePause != nil {
				m.isPaused = m.OnTogglePause()
			} else {
				m.isPaused = !m.isPaused
			}
			return m, nil
		case "+", "=", "up":
			delta := 10
			if m.targetRPS >= 100 {
				delta = m.targetRPS / 10
			}
			m.targetRPS += delta
			if m.OnAdjustRPS != nil {
				m.OnAdjustRPS(delta)
			}
			return m, nil
		case "-", "_", "down":
			delta := 10
			if m.targetRPS >= 100 {
				delta = m.targetRPS / 10
			}
			if m.targetRPS > delta {
				m.targetRPS -= delta
				if m.OnAdjustRPS != nil {
					m.OnAdjustRPS(-delta)
				}
			}
			return m, nil
		}
	case progressMsg:
		m.summary = metrics.Summary(msg)
		if m.summary.TargetRPS > 0 {
			m.targetRPS = m.summary.TargetRPS
		}
		return m, waitForProgress(m.progressCh)
	case finalMsg:
		m.isFinal = true
		return m, tea.Quit
	}
	return m, nil
}

func (m Model) View() string {
	return RenderLayout(m.summary, m.service, m.method, m.target, m.transport, m.concurrency, m.targetRPS, m.isFinal, m.isPaused)
}

func padRight(s string, width int) string {
	if len(s) >= width {
		return s
	}
	return s + strings.Repeat(" ", width-len(s))
}

func indentBlock(text string, spaces int) string {
	prefix := strings.Repeat(" ", spaces)
	lines := strings.Split(text, "\n")
	for i, l := range lines {
		if l != "" {
			lines[i] = prefix + l
		}
	}
	return strings.Join(lines, "\n")
}

// RenderLayout renders the complete stylized TUI dashboard for terminal display.
func RenderLayout(s metrics.Summary, service, method, target, transport string, concurrency, targetRPS int, isFinal, isPaused bool) string {
	statusTag := lipgloss.NewStyle().
		Bold(true).
		Foreground(colorDarkBg).
		Background(colorGreen).
		Padding(0, 1).
		Render(" RUNNING ")

	if isPaused {
		statusTag = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorDarkBg).
			Background(colorYellow).
			Padding(0, 1).
			Render(" PAUSED ")
	} else if isFinal {
		statusTag = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorDarkBg).
			Background(colorBlue).
			Padding(0, 1).
			Render(" COMPLETED ")
	}

	runIDShort := "starting"
	if len(s.RunID) >= 8 {
		runIDShort = s.RunID[:8]
	}

	header := lipgloss.JoinHorizontal(
		lipgloss.Center,
		titleStyle.Render("WEFTLOOM"),
		statusTag,
		"  ",
		subTitleStyle.Render(fmt.Sprintf("Run: %s", runIDShort)),
	)

	metaInfo := fmt.Sprintf(
		"Target: %s  |  Service: %s  |  Method: %s (%s)  |  Workers: %d",
		valueStyle.Render(target),
		valueStyle.Render(service),
		valueStyle.Render(method),
		headerLabelStyle.Render(transport),
		concurrency,
	)

	// Summary Cards
	displayRPS := s.CurrentRPS
	if displayRPS <= 0 && s.ActualRPS > 0 {
		displayRPS = s.ActualRPS
	}
	rpsStr := fmt.Sprintf("%.1f RPS", displayRPS)
	if isFinal {
		rpsStr = fmt.Sprintf("%.1f RPS (avg)", s.ActualRPS)
	}

	rpsLabel := "Unlimited"
	if targetRPS > 0 {
		dev := s.Deviation
		if !isFinal {
			dev = ((displayRPS - float64(targetRPS)) / float64(targetRPS)) * 100.0
		}
		rpsLabel = fmt.Sprintf("%d (dev: %+.1f%%)", targetRPS, dev)
	}

	successBadge := successStyle.Render(fmt.Sprintf("%.1f%%", s.SuccessRate))
	if s.SuccessRate < 95.0 && s.MessagesSent > 0 {
		successBadge = warnStyle.Render(fmt.Sprintf("%.1f%%", s.SuccessRate))
	}
	if s.SuccessRate < 80.0 && s.MessagesSent > 0 {
		successBadge = errorStyle.Render(fmt.Sprintf("%.1f%%", s.SuccessRate))
	}

	throughputCard := cardStyle.Render(
		fmt.Sprintf(
			"%s\nActual:  %s\nTarget:  %s\nElapsed: %s",
			headerLabelStyle.Render("THROUGHPUT"),
			valueStyle.Render(rpsStr),
			rpsLabel,
			s.Duration.Round(time.Millisecond),
		),
	)

	messagesCard := cardStyle.Render(
		fmt.Sprintf(
			"%s\nSent:    %s\nSuccess: %s\nErrors:  %s",
			headerLabelStyle.Render("MESSAGES"),
			valueStyle.Render(fmt.Sprintf("%d", s.MessagesSent)),
			successBadge,
			errorStyle.Render(fmt.Sprintf("%d", s.TotalErrors)),
		),
	)

	var thirdCard string
	if s.StreamsOpened > 0 {
		thirdCard = cardStyle.Render(
			fmt.Sprintf(
				"%s\nActive:  %d\nOpened:  %d\nClosed:  %d",
				headerLabelStyle.Render("STREAMS"),
				s.ActiveStreams,
				s.StreamsOpened,
				s.StreamsClosed,
			),
		)
	} else {
		thirdCard = cardStyle.Render(
			fmt.Sprintf(
				"%s\np50:     %s\np99:     %s\nMax:     %s",
				headerLabelStyle.Render("LATENCY"),
				valueStyle.Render(s.MsgP50.String()),
				warnStyle.Render(s.MsgP99.String()),
				errorStyle.Render(s.MsgMax.String()),
			),
		)
	}

	cardsRow := lipgloss.JoinHorizontal(lipgloss.Top, throughputCard, messagesCard, thirdCard)

	// Main Latency Box
	latencyBox := renderLatencyBox(s)

	var sections []string
	sections = append(sections, header)
	sections = append(sections, metaInfo)
	sections = append(sections, cardsRow)
	sections = append(sections, latencyBox)

	if epCard := renderEndpointCard(s); epCard != "" {
		sections = append(sections, epCard)
	}

	if errCard := renderErrorCard(s); errCard != "" {
		sections = append(sections, errCard)
	}

	if !isFinal {
		helpBar := subTitleStyle.Render("[Space] Pause/Resume  |  [+/-] Live RPS  |  [q] Quit")
		sections = append(sections, helpBar)
	}

	rawOutput := strings.Join(sections, "\n\n")
	return "\n" + indentBlock(rawOutput, 2) + "\n"
}

func renderLatencyBox(s metrics.Summary) string {
	maxVal := s.MsgMax.Microseconds()
	if maxVal <= 0 {
		maxVal = 1
	}

	renderRow := func(name string, corr, raw time.Duration) string {
		us := corr.Microseconds()
		width := int((float64(us) / float64(maxVal)) * 16.0)
		if width < 1 && us > 0 {
			width = 1
		}
		if width > 16 {
			width = 16
		}
		filled := strings.Repeat("█", width)
		empty := strings.Repeat("░", 16-width)
		bar := "[" + barFilledStyle.Render(filled) + barEmptyStyle.Render(empty) + "]"

		col1 := headerLabelStyle.Render(padRight(name, 15))
		col2 := valueStyle.Render(padRight(corr.String(), 24))
		col3 := subTitleStyle.Render(padRight(raw.String(), 23))

		return fmt.Sprintf("   %s %s %s %s", col1, col2, col3, bar)
	}

	colH1 := subTitleStyle.Render(padRight("PERCENTILE", 15))
	colH2 := subTitleStyle.Render(padRight("CORRECTED (WITH CO)", 24))
	colH3 := subTitleStyle.Render(padRight("RAW (WIRE/SERVER)", 23))
	colH4 := subTitleStyle.Render("DISTRIBUTION")
	headerRow := fmt.Sprintf("   %s %s %s %s", colH1, colH2, colH3, colH4)

	minMaxCorr := fmt.Sprintf("%v / %v", s.MsgMin, s.MsgMax)
	minMaxRaw := fmt.Sprintf("%v / %v", s.RawMsgMin, s.RawMsgMax)
	meanStr := fmt.Sprintf("Mean: %v", s.MsgMean)

	colS1 := headerLabelStyle.Render(padRight("Min/Max", 15))
	colS2 := valueStyle.Render(padRight(minMaxCorr, 24))
	colS3 := subTitleStyle.Render(padRight(minMaxRaw, 23))
	colS4 := warnStyle.Render(meanStr)
	summaryRow := fmt.Sprintf("   %s %s %s %s", colS1, colS2, colS3, colS4)

	title := headerLabelStyle.Render("LATENCY DISTRIBUTION (CO-CORRECTED VS RAW SERVER TIME)")

	content := fmt.Sprintf(
		"%s\n\n\n%s\n\n%s\n%s\n%s\n%s\n%s\n%s",
		title,
		headerRow,
		renderRow("p50", s.MsgP50, s.RawMsgP50),
		renderRow("p90", s.MsgP90, s.RawMsgP90),
		renderRow("p95", s.MsgP95, s.RawMsgP95),
		renderRow("p99", s.MsgP99, s.RawMsgP99),
		renderRow("p99.9", s.MsgP999, s.RawMsgP999),
		summaryRow,
	)

	return lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(colorBlue).
		Padding(0, 1).
		Render(content)
}

func renderEndpointCard(s metrics.Summary) string {
	if len(s.PerEndpoint) == 0 {
		return ""
	}

	var rows []string
	colH1 := subTitleStyle.Render(padRight("ENDPOINT", 28))
	colH2 := subTitleStyle.Render(padRight("SENT", 10))
	colH3 := subTitleStyle.Render(padRight("RCVD", 10))
	colH4 := subTitleStyle.Render(padRight("ERRS", 8))
	colH5 := subTitleStyle.Render(padRight("p50", 12))
	colH6 := subTitleStyle.Render("p99")
	rows = append(rows, fmt.Sprintf("   %s %s %s %s %s %s", colH1, colH2, colH3, colH4, colH5, colH6))

	for op, ep := range s.PerEndpoint {
		colR1 := headerLabelStyle.Render(padRight(op, 28))
		colR2 := valueStyle.Render(padRight(fmt.Sprintf("%d", ep.MessagesSent), 10))
		colR3 := valueStyle.Render(padRight(fmt.Sprintf("%d", ep.MessagesReceived), 10))
		colR4 := padRight(fmt.Sprintf("%d", ep.TotalErrors), 8)
		if ep.TotalErrors > 0 {
			colR4 = errorStyle.Render(colR4)
		} else {
			colR4 = valueStyle.Render(colR4)
		}
		colR5 := valueStyle.Render(padRight(ep.MsgP50.String(), 12))
		colR6 := warnStyle.Render(ep.MsgP99.String())
		rows = append(rows, fmt.Sprintf("   %s %s %s %s %s %s", colR1, colR2, colR3, colR4, colR5, colR6))
	}

	title := headerLabelStyle.Render("PER-ENDPOINT BREAKDOWN")
	content := fmt.Sprintf("%s\n\n%s", title, strings.Join(rows, "\n"))

	return lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(colorBlue).
		Padding(0, 1).
		Render(content)
}

func renderErrorCard(s metrics.Summary) string {
	if s.TotalErrors == 0 || len(s.Errors) == 0 {
		return ""
	}

	var rows []string
	count := 0
	for msg, cnt := range s.Errors {
		if count >= 4 {
			break
		}
		msgShort := msg
		if len(msgShort) > 70 {
			msgShort = msgShort[:67] + "..."
		}
		rows = append(rows, fmt.Sprintf("   %s %s", errorStyle.Render(fmt.Sprintf("[%d]", cnt)), msgShort))
		count++
	}

	title := errorStyle.Render(fmt.Sprintf("ERROR BREAKDOWN (%d total)", s.TotalErrors))
	content := fmt.Sprintf("%s\n\n%s", title, strings.Join(rows, "\n"))

	return lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(colorRed).
		Padding(0, 1).
		Render(content)
}
