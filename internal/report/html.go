package report

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/baibeicha/weftloom/pkg/metrics"
)

type HTMLReporter struct {
	writer io.Writer
	title  string
}

func NewHTMLReporter(w io.Writer, title string) *HTMLReporter {
	if w == nil {
		w = os.Stdout
	}
	if title == "" {
		title = "Weftloom Load Test Report"
	}
	return &HTMLReporter{
		writer: w,
		title:  title,
	}
}

func (r *HTMLReporter) Render(s metrics.Summary) error {
	jsonData, _ := json.Marshal(s)

	htmlContent := fmt.Sprintf(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>%s - %s</title>
  <style>
    :root {
      --bg-primary: #0a0e17;
      --bg-card: rgba(18, 26, 43, 0.75);
      --bg-card-hover: rgba(26, 38, 64, 0.9);
      --border-color: rgba(66, 153, 225, 0.18);
      --border-focus: #3182ce;
      --text-primary: #f7fafc;
      --text-secondary: #a0aec0;
      --text-muted: #718096;
      --accent-cyan: #00f2fe;
      --accent-blue: #4facfe;
      --accent-purple: #7928ca;
      --accent-green: #10b981;
      --accent-yellow: #f59e0b;
      --accent-red: #ef4444;
      --accent-gradient: linear-gradient(135deg, #00f2fe 0%%, #4facfe 100%%);
      --card-gradient: linear-gradient(145deg, rgba(23, 33, 56, 0.6) 0%%, rgba(13, 19, 33, 0.8) 100%%);
      --glow-cyan: 0 0 25px rgba(0, 242, 254, 0.25);
    }

    * {
      box-sizing: border-box;
      margin: 0;
      padding: 0;
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;
    }

    body {
      background-color: var(--bg-primary);
      background-image: 
        radial-gradient(at 0%% 0%%, rgba(0, 242, 254, 0.07) 0px, transparent 50%%),
        radial-gradient(at 100%% 100%%, rgba(121, 40, 202, 0.08) 0px, transparent 50%%);
      color: var(--text-primary);
      min-height: 100vh;
      padding: 2.5rem 1.5rem;
      line-height: 1.6;
    }

    .container {
      max-width: 1200px;
      margin: 0 auto;
    }

    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 1rem;
      margin-bottom: 2.5rem;
      padding-bottom: 1.5rem;
      border-bottom: 1px solid var(--border-color);
    }

    .brand {
      display: flex;
      align-items: center;
      gap: 0.75rem;
    }

    .logo-badge {
      width: 44px;
      height: 44px;
      border-radius: 12px;
      background: var(--accent-gradient);
      display: flex;
      align-items: center;
      justify-content: center;
      font-weight: 900;
      font-size: 1.4rem;
      color: #050a15;
      box-shadow: var(--glow-cyan);
    }

    .title-group h1 {
      font-size: 1.75rem;
      font-weight: 800;
      letter-spacing: -0.02em;
      background: var(--accent-gradient);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
    }

    .title-group p {
      color: var(--text-secondary);
      font-size: 0.875rem;
    }

    .header-actions {
      display: flex;
      gap: 0.75rem;
      align-items: center;
    }

    .btn {
      background: rgba(255, 255, 255, 0.05);
      border: 1px solid var(--border-color);
      color: var(--text-primary);
      padding: 0.5rem 1rem;
      border-radius: 8px;
      cursor: pointer;
      font-size: 0.875rem;
      font-weight: 600;
      transition: all 0.2s ease;
      display: inline-flex;
      align-items: center;
      gap: 0.5rem;
    }

    .btn:hover {
      background: rgba(255, 255, 255, 0.1);
      border-color: var(--accent-cyan);
      box-shadow: 0 0 15px rgba(0, 242, 254, 0.2);
    }

    .badge {
      padding: 0.25rem 0.6rem;
      border-radius: 20px;
      font-size: 0.75rem;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }

    .badge-success { background: rgba(16, 185, 129, 0.15); color: var(--accent-green); border: 1px solid rgba(16, 185, 129, 0.3); }
    .badge-danger { background: rgba(239, 68, 68, 0.15); color: var(--accent-red); border: 1px solid rgba(239, 68, 68, 0.3); }
    .badge-warning { background: rgba(245, 158, 11, 0.15); color: var(--accent-yellow); border: 1px solid rgba(245, 158, 11, 0.3); }

    .grid-4 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 1.25rem;
      margin-bottom: 2rem;
    }

    .grid-2 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(480px, 1fr));
      gap: 1.5rem;
      margin-bottom: 2rem;
    }

    .card {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 16px;
      padding: 1.5rem;
      backdrop-filter: blur(12px);
      box-shadow: 0 8px 32px 0 rgba(0, 0, 0, 0.37);
      transition: transform 0.2s ease, border-color 0.2s ease;
    }

    .card:hover {
      border-color: rgba(66, 153, 225, 0.4);
      background: var(--bg-card-hover);
    }

    .card-title {
      font-size: 0.9rem;
      font-weight: 700;
      color: var(--text-secondary);
      margin-bottom: 1rem;
      display: flex;
      justify-content: space-between;
      align-items: center;
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }

    .stat-value {
      font-size: 2rem;
      font-weight: 800;
      color: var(--text-primary);
      margin-bottom: 0.25rem;
    }

    .stat-label {
      color: var(--text-secondary);
      font-size: 0.85rem;
    }

    .stat-sub {
      font-size: 0.8rem;
      color: var(--text-muted);
      margin-top: 0.4rem;
      display: flex;
      align-items: center;
      gap: 0.4rem;
    }

    table {
      width: 100%%;
      border-collapse: collapse;
      margin-top: 0.5rem;
      font-size: 0.9rem;
    }

    th {
      text-align: left;
      padding: 0.75rem 0.5rem;
      color: var(--text-muted);
      font-weight: 600;
      border-bottom: 1px solid var(--border-color);
      font-size: 0.8rem;
      text-transform: uppercase;
    }

    td {
      padding: 0.75rem 0.5rem;
      border-bottom: 1px solid rgba(255, 255, 255, 0.03);
      color: var(--text-primary);
    }

    tr:last-child td {
      border-bottom: none;
    }

    .bar-container {
      background: rgba(255, 255, 255, 0.05);
      border-radius: 4px;
      height: 8px;
      width: 100%%;
      overflow: hidden;
    }

    .bar-fill {
      background: var(--accent-gradient);
      height: 100%%;
      border-radius: 4px;
    }

    .chart-container {
      position: relative;
      height: 220px;
      width: 100%%;
      margin-top: 1rem;
    }

    footer {
      text-align: center;
      margin-top: 3rem;
      padding-top: 1.5rem;
      border-top: 1px solid var(--border-color);
      color: var(--text-muted);
      font-size: 0.85rem;
    }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div class="brand">
        <div class="logo-badge">W</div>
        <div class="title-group">
          <h1>%s</h1>
          <p>Run ID: <code>%s</code> &bull; Generated on %s</p>
        </div>
      </div>
      <div class="header-actions">
        <button class="btn" onclick="window.print()">Print PDF</button>
        <button class="btn" onclick="copyJSON()">Copy JSON</button>
      </div>
    </header>

    <!-- Top KPI Cards -->
    <div class="grid-4">
      <div class="card">
        <div class="stat-label">Total Messages Sent</div>
        <div class="stat-value">%d</div>
        <div class="stat-sub">
          <span class="badge badge-success">Success: %.1f%%%%</span>
        </div>
      </div>

      <div class="card">
        <div class="stat-label">Total Errors</div>
        <div class="stat-value" style="color: %s;">%d</div>
        <div class="stat-sub">
          <span class="badge %s">%.2f%%%% Error Rate</span>
        </div>
      </div>

      <div class="card">
        <div class="stat-label">Actual Throughput (RPS)</div>
        <div class="stat-value">%.1f</div>
        <div class="stat-sub">
          <span>Target: %s</span>
          %s
        </div>
      </div>

      <div class="card">
        <div class="stat-label">Latency p95 (Coordinated Omission)</div>
        <div class="stat-value" style="color: var(--accent-cyan);">%v</div>
        <div class="stat-sub">
          <span>p50: %v &bull; p99: %v</span>
        </div>
      </div>
    </div>

    <!-- Latency Deep Dive & Visual Chart -->
    <div class="grid-2">
      <div class="card">
        <div class="card-title">
          <span>Latency Distribution Breakdown</span>
          <span class="badge badge-success">HDR Histogram</span>
        </div>
        <table>
          <thead>
            <tr>
              <th>Percentile</th>
              <th>Corrected (with CO)</th>
              <th>Raw (Server/Wire)</th>
              <th>Distribution</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td><strong>p50 (Median)</strong></td>
              <td>%v</td>
              <td>%v</td>
              <td><div class="bar-container"><div class="bar-fill" style="width: 50%%%%;"></div></div></td>
            </tr>
            <tr>
              <td><strong>p90</strong></td>
              <td>%v</td>
              <td>%v</td>
              <td><div class="bar-container"><div class="bar-fill" style="width: 75%%%%;"></div></div></td>
            </tr>
            <tr>
              <td><strong>p95</strong></td>
              <td>%v</td>
              <td>%v</td>
              <td><div class="bar-container"><div class="bar-fill" style="width: 85%%%%;"></div></div></td>
            </tr>
            <tr>
              <td><strong>p99</strong></td>
              <td>%v</td>
              <td>%v</td>
              <td><div class="bar-container"><div class="bar-fill" style="width: 95%%%%;"></div></div></td>
            </tr>
            <tr>
              <td><strong>p99.9</strong></td>
              <td>%v</td>
              <td>%v</td>
              <td><div class="bar-container"><div class="bar-fill" style="width: 99%%%%;"></div></div></td>
            </tr>
            <tr>
              <td><strong>Max Latency</strong></td>
              <td>%v</td>
              <td>%v</td>
              <td><div class="bar-container"><div class="bar-fill" style="width: 100%%%%;"></div></div></td>
            </tr>
          </tbody>
        </table>
      </div>

      <div class="card">
        <div class="card-title">
          <span>Percentile Latency Curve (CO vs Raw)</span>
          <span class="stat-sub">Microseconds</span>
        </div>
        <div class="chart-container" id="curveChart">
          <svg viewBox="0 0 500 200" preserveAspectRatio="none" id="latencySvg" style="width: 100%%; height: 100%%;">
            <defs>
              <linearGradient id="correctedGrad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%%" stop-color="#00f2fe" stop-opacity="0.3"/>
                <stop offset="100%%" stop-color="#00f2fe" stop-opacity="0.0"/>
              </linearGradient>
            </defs>
            <!-- Grid Lines -->
            <line x1="40" y1="20" x2="480" y2="20" stroke="rgba(255,255,255,0.05)" stroke-dasharray="3,3"/>
            <line x1="40" y1="70" x2="480" y2="70" stroke="rgba(255,255,255,0.05)" stroke-dasharray="3,3"/>
            <line x1="40" y1="120" x2="480" y2="120" stroke="rgba(255,255,255,0.05)" stroke-dasharray="3,3"/>
            <line x1="40" y1="170" x2="480" y2="170" stroke="rgba(255,255,255,0.15)"/>

            <!-- Percentile Labels -->
            <text x="50" y="190" fill="#718096" font-size="11">p50</text>
            <text x="150" y="190" fill="#718096" font-size="11">p90</text>
            <text x="250" y="190" fill="#718096" font-size="11">p95</text>
            <text x="350" y="190" fill="#718096" font-size="11">p99</text>
            <text x="440" y="190" fill="#718096" font-size="11">p99.9</text>

            <!-- Curve Paths -->
            <path id="correctedPath" d="M 50 %f L 150 %f L 250 %f L 350 %f L 450 %f" fill="none" stroke="#00f2fe" stroke-width="3"/>
            <path id="rawPath" d="M 50 %f L 150 %f L 250 %f L 350 %f L 450 %f" fill="none" stroke="#a855f7" stroke-width="2" stroke-dasharray="4,4"/>

            <!-- Points -->
            <circle cx="50" cy="%f" r="4" fill="#00f2fe"/>
            <circle cx="150" cy="%f" r="4" fill="#00f2fe"/>
            <circle cx="250" cy="%f" r="4" fill="#00f2fe"/>
            <circle cx="350" cy="%f" r="4" fill="#00f2fe"/>
            <circle cx="450" cy="%f" r="4" fill="#00f2fe"/>
          </svg>
        </div>
        <div style="display: flex; justify-content: center; gap: 2rem; margin-top: 1rem; font-size: 0.85rem;">
          <span style="color: #00f2fe; display: flex; align-items: center; gap: 0.4rem;">● Corrected (Coordinated Omission)</span>
          <span style="color: #a855f7; display: flex; align-items: center; gap: 0.4rem;">┄ Raw Wire Latency</span>
        </div>
      </div>
    </div>

    <!-- Per Endpoint Breakdown Section (if multi-endpoint) -->
    %s

    <!-- Error Summary Card (if errors occurred) -->
    %s

    <footer>
      Powered by <strong>Weftloom</strong> — Contract-Aware Dynamic Load Generator
    </footer>
  </div>

  <script>
    const reportData = %s;

    function copyJSON() {
      navigator.clipboard.writeText(JSON.stringify(reportData, null, 2)).then(() => {
        alert("Raw JSON report copied to clipboard!");
      });
    }
  </script>
</body>
</html>`,
		r.title,
		s.RunID,
		r.title,
		s.RunID,
		time.Now().Format("2006-01-02 15:04:05 MST"),
		s.MessagesSent,
		s.SuccessRate,
		errColor(s.TotalErrors),
		s.TotalErrors,
		errBadgeClass(s.TotalErrors),
		errRate(s.TotalErrors, s.MessagesSent),
		s.ActualRPS,
		targetRPSStr(s.TargetRPS),
		deviationBadge(s.Deviation, s.TargetRPS),
		s.MsgP95,
		s.MsgP50,
		s.MsgP99,
		// Table values
		s.MsgP50, s.RawMsgP50,
		s.MsgP90, s.RawMsgP90,
		s.MsgP95, s.RawMsgP95,
		s.MsgP99, s.RawMsgP99,
		s.MsgP999, s.RawMsgP999,
		s.MsgMax, s.RawMsgMax,
		// SVG Chart Y-Coordinates calculation
		getY(s.MsgP50, s.MsgMax), getY(s.MsgP90, s.MsgMax), getY(s.MsgP95, s.MsgMax), getY(s.MsgP99, s.MsgMax), getY(s.MsgP999, s.MsgMax),
		getY(s.RawMsgP50, s.MsgMax), getY(s.RawMsgP90, s.MsgMax), getY(s.RawMsgP95, s.MsgMax), getY(s.RawMsgP99, s.MsgMax), getY(s.RawMsgP999, s.MsgMax),
		getY(s.MsgP50, s.MsgMax), getY(s.MsgP90, s.MsgMax), getY(s.MsgP95, s.MsgMax), getY(s.MsgP99, s.MsgMax), getY(s.MsgP999, s.MsgMax),
		renderEndpointSection(s),
		renderErrorSection(s),
		string(jsonData),
	)

	_, err := fmt.Fprint(r.writer, htmlContent)
	return err
}

func errColor(errs int) string {
	if errs == 0 {
		return "var(--accent-green)"
	}
	return "var(--accent-red)"
}

func errRate(errs, sent int) float64 {
	if sent <= 0 {
		return 0.0
	}
	return (float64(errs) / float64(sent)) * 100.0
}

func errBadgeClass(errs int) string {
	if errs == 0 {
		return "badge-success"
	}
	return "badge-danger"
}

func targetRPSStr(target int) string {
	if target <= 0 {
		return "Unlimited"
	}
	return fmt.Sprintf("%d", target)
}

func deviationBadge(dev float64, target int) string {
	if target <= 0 {
		return ""
	}
	if dev > -5 && dev < 5 {
		return fmt.Sprintf(`<span class="badge badge-success">%+.1f%%%% dev</span>`, dev)
	}
	return fmt.Sprintf(`<span class="badge badge-warning">%+.1f%%%% dev</span>`, dev)
}

func getY(val time.Duration, maxVal time.Duration) float64 {
	if maxVal <= 0 || val <= 0 {
		return 165.0
	}
	fraction := float64(val) / float64(maxVal)
	if fraction > 1.0 {
		fraction = 1.0
	}
	// Chart Y bounds: top=25, bottom=165
	return 165.0 - (fraction * 140.0)
}

func renderEndpointSection(s metrics.Summary) string {
	if len(s.PerEndpoint) == 0 {
		return ""
	}

	rows := ""
	for op, ep := range s.PerEndpoint {
		rows += fmt.Sprintf(`
          <tr>
            <td><strong>%s</strong></td>
            <td>%d</td>
            <td>%d</td>
            <td style="color: %s;">%d</td>
            <td>%v</td>
            <td>%v</td>
            <td>%v</td>
            <td>%v</td>
          </tr>`,
			op, ep.MessagesSent, ep.MessagesReceived,
			errColor(ep.TotalErrors), ep.TotalErrors,
			ep.MsgP50, ep.MsgP95, ep.MsgP99, ep.MsgMax,
		)
	}

	return fmt.Sprintf(`
    <div class="card" style="margin-bottom: 2rem;">
      <div class="card-title">
        <span>Per-Endpoint Metrics Breakdown</span>
        <span class="badge badge-success">%d Operations</span>
      </div>
      <table>
        <thead>
          <tr>
            <th>Endpoint / Method</th>
            <th>Sent</th>
            <th>Received</th>
            <th>Errors</th>
            <th>p50</th>
            <th>p95</th>
            <th>p99</th>
            <th>Max</th>
          </tr>
        </thead>
        <tbody>
          %s
        </tbody>
      </table>
    </div>`, len(s.PerEndpoint), rows)
}

func renderErrorSection(s metrics.Summary) string {
	if s.TotalErrors == 0 {
		return ""
	}

	rows := ""
	for msg, count := range s.Errors {
		rows += fmt.Sprintf(`<tr><td><code>%s</code></td><td style="text-align: right; color: var(--accent-red); font-weight: 700;">%d</td></tr>`, msg, count)
	}

	classRows := ""
	for class, count := range s.ErrorClasses {
		classRows += fmt.Sprintf(`<span class="badge badge-danger" style="margin-right: 0.5rem;">%s: %d</span>`, class, count)
	}

	return fmt.Sprintf(`
    <div class="card" style="margin-bottom: 2rem;">
      <div class="card-title" style="color: var(--accent-red);">
        <span>Error Breakdown (%d Total Errors)</span>
        <div>%s</div>
      </div>
      <table>
        <thead>
          <tr>
            <th>Error Message</th>
            <th style="text-align: right;">Occurrences</th>
          </tr>
        </thead>
        <tbody>
          %s
        </tbody>
      </table>
    </div>`, s.TotalErrors, classRows, rows)
}
