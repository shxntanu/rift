package main

import (
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shxntanu/rift/internal/client"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/colorprofile"
	"github.com/charmbracelet/x/ansi"
)

// richProgress keeps terminal rendering in the foreground, including when an
// agent performs the transfer. Bubble Tea serializes logs and snapshots.
type richProgress struct {
	program *tea.Program
	done    chan error
	once    sync.Once
	err     error
}

func newRichProgress(out io.Writer) *richProgress {
	opts := []tea.ProgramOption{tea.WithOutput(out), tea.WithInput(nil), tea.WithoutSignalHandler()}
	if os.Getenv("NO_COLOR") != "" {
		opts = append(opts, tea.WithColorProfile(colorprofile.ASCII))
	}
	r := &richProgress{program: tea.NewProgram(newProgressModel(), opts...), done: make(chan error, 1)}
	go func() {
		_, err := r.program.Run()
		r.done <- err
	}()
	return r
}

func (r *richProgress) Update(p client.Progress) {
	r.program.Send(p)
}

func (r *richProgress) Write(p []byte) (int, error) {
	r.program.Println(strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

func (r *richProgress) Close() error {
	r.once.Do(func() {
		r.program.Send(progressDoneMsg{})
		r.err = <-r.done
	})
	return r.err
}

type progressDoneMsg struct{}

type progressModel struct {
	progress      client.Progress
	width, height int
	quitting      bool
}

func newProgressModel() progressModel {
	return progressModel{width: 80, height: 24, progress: client.Progress{Phase: "Starting sync"}}
}

var (
	accent    = lipgloss.Color("#ff7821")
	bold      = lipgloss.NewStyle().Bold(true)
	faint     = lipgloss.NewStyle().Faint(true)
	track     = lipgloss.NewStyle().Foreground(lipgloss.Color("#444444"))
	stateFill = map[string]lipgloss.Style{
		"sending":  lipgloss.NewStyle().Foreground(accent),
		"checking": lipgloss.NewStyle().Foreground(lipgloss.Color("#d7af5f")),
		"done":     lipgloss.NewStyle().Foreground(lipgloss.Color("#5faf5f")),
		"failed":   lipgloss.NewStyle().Foreground(lipgloss.Color("#d75f5f")),
		"queued":   lipgloss.NewStyle().Foreground(lipgloss.Color("#808080")),
	}
)

func (m progressModel) Init() tea.Cmd { return nil }

func (m progressModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
	case client.Progress:
		m.progress = msg
	case progressDoneMsg:
		m.quitting = true
		return m, tea.Quit
	}
	return m, nil
}

func (m progressModel) View() tea.View {
	if m.quitting {
		return tea.NewView("")
	}
	return tea.NewView(strings.Join(richLines(m.progress, m.width, m.height), "\n"))
}

func progressPercent(done, total int64, complete bool) float64 {
	if total == 0 {
		if complete {
			return 100
		}
		return 0
	}
	return max(0, min(100, 100*float64(done)/float64(total)))
}

// renderBar draws a solid bar; the unfilled track stays visible without color.
func renderBar(pct float64, width int, fill lipgloss.Style) string {
	filled := int(math.Round(pct / 100 * float64(width)))
	return fill.Render(strings.Repeat("━", filled)) + track.Render(strings.Repeat("─", width-filled))
}

func shortDuration(d time.Duration) string {
	d = d.Round(time.Second)
	if h := d / time.Hour; h > 0 {
		return fmt.Sprintf("%dh%02dm", h, d%time.Hour/time.Minute)
	}
	if m := d / time.Minute; m > 0 {
		return fmt.Sprintf("%dm%02ds", m, d%time.Minute/time.Second)
	}
	return fmt.Sprintf("%ds", d/time.Second)
}

// fitPath keeps the end of a path, where the file name is, when it is too wide.
func fitPath(path string, width int) string {
	// Escape terminal controls while preserving Unicode file names.
	name := strconv.Quote(path)
	name = name[1 : len(name)-1]
	if over := ansi.StringWidth(name) - width; over > 0 {
		return ansi.TruncateLeft(name, over+1, "…")
	}
	return name
}

func richLines(p client.Progress, width, height int) []string {
	width = max(1, width-1) // Leave the last column unused to avoid wrapping.
	pct := progressPercent(p.BytesDone, p.BytesTotal,
		p.FilesDone == p.FilesTotal && (p.Phase == "Transferring" || p.Phase == "Finishing"))
	sep := faint.Render(" · ")

	header := bold.Foreground(accent).Render("rift") + "  " + bold.Render(p.Phase) +
		faint.Render("  "+shortDuration(p.Elapsed)+" elapsed")
	total := renderBar(pct, min(40, max(4, width-30)), stateFill["sending"]) +
		bold.Render(fmt.Sprintf(" %5.1f%%", pct)) +
		fmt.Sprintf("  %s / %s", client.HumanBytes(p.BytesDone), client.HumanBytes(p.BytesTotal))
	stats := []string{
		fmt.Sprintf("%d/%d files", p.FilesDone, p.FilesTotal),
		client.HumanBytes(int64(p.Rate)) + "/s",
	}
	if p.BytesTotal > p.BytesDone && p.Rate > 0 {
		eta := time.Duration(float64(p.BytesTotal-p.BytesDone) / p.Rate * float64(time.Second))
		stats = append(stats, "ETA "+shortDuration(eta))
	}
	if p.Failed > 0 {
		stats = append(stats, stateFill["failed"].Render(fmt.Sprintf("%d failed", p.Failed)))
	}
	stats = append(stats, faint.Render(client.HumanBytes(p.WireOut)+" on wire"),
		faint.Render(fmt.Sprintf("%d conns", p.Conns)))
	lines := []string{header, total, strings.Join(stats, sep), ""}

	rows := max(0, height-len(lines)-2)
	for _, f := range p.Files[:min(rows, len(p.Files))] {
		pct := progressPercent(f.BytesDone, f.Total, f.State == "done")
		style, ok := stateFill[f.State]
		if !ok {
			style = faint
		}
		row := style.Render(fmt.Sprintf("  %-8s", f.State))
		if width >= 60 {
			row += " " + renderBar(pct, 12, style)
		}
		row += fmt.Sprintf(" %5.1f%%", pct)
		if width >= 90 {
			row += faint.Render(fmt.Sprintf("  %9s / %-9s", client.HumanBytes(f.BytesDone), client.HumanBytes(f.Total)))
		}
		name := fitPath(f.Path, max(1, width-ansi.StringWidth(row)-2))
		if f.State == "done" {
			name = faint.Render(name)
		}
		lines = append(lines, row+"  "+name)
	}
	if hidden := p.FilesTotal - min(rows, len(p.Files)) - p.FilesDone; hidden > 0 {
		lines = append(lines, faint.Render(fmt.Sprintf("  … %d more unfinished files", hidden)))
	}
	lines = lines[:min(len(lines), max(1, height-1))]
	for i := range lines {
		lines[i] = ansi.Truncate(lines[i], width, "…")
	}
	return lines
}
