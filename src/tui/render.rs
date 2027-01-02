use std::fmt::Write as _;

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, CellDiffOption};
use ratatui::layout::{Alignment, Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::symbols::Marker;
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Axis, Block, BorderType, Borders, Cell, Chart, Clear, Dataset, GraphType, Paragraph, Row,
    Table, Wrap,
};

use crate::metrics::HealthState;
use crate::router::RequestPriority;
use crate::tui::model::{
    ActivityStyle, BackendStatus, GRAPH_WINDOW_SECS, HISTORY_LEN, NoticeKind, PendingConfirm,
    StatusSnapshot, TopApp, TopTheme, format_latency_ms, format_tok_rate, format_tokens,
    format_uptime, format_weight, ordered_backends, render_sparkline,
};

#[derive(Debug, Clone, Copy)]
enum PillStyle {
    Plain,
    Tinted { bg: Color },
    Solid { fg: Color },
}

/// Themeable RGB palette (automatically degrades to `Color::Reset` when `--no-color`).
#[derive(Debug, Clone, Copy)]
struct Palette {
    color: bool,
    theme: TopTheme,
    cyan: Color,
    blue: Color,
    violet: Color,
    magenta: Color,
    amber: Color,
    orange: Color,
    emerald: Color,
    rose: Color,
    text: Color,
    dim: Color,
    border: Color,
    pill_style: PillStyle,
    select_bg: Color,
}

impl Palette {
    fn new(no_color: bool, theme: TopTheme) -> Self {
        if no_color {
            return Self {
                color: false,
                theme,
                cyan: Color::Reset,
                blue: Color::Reset,
                violet: Color::Reset,
                magenta: Color::Reset,
                amber: Color::Reset,
                orange: Color::Reset,
                emerald: Color::Reset,
                rose: Color::Reset,
                text: Color::Reset,
                dim: Color::Reset,
                border: Color::Reset,
                pill_style: PillStyle::Plain,
                select_bg: Color::Reset,
            };
        }
        match theme {
            TopTheme::Slate => Self {
                color: true,
                theme,
                cyan: Color::Rgb(125, 179, 214),    // calm steel sky
                blue: Color::Rgb(122, 162, 212),    // muted steel blue
                violet: Color::Rgb(158, 152, 204),  // soft slate lavender
                magenta: Color::Rgb(176, 148, 198), // muted plum
                amber: Color::Rgb(217, 177, 102),   // muted warm ochre
                orange: Color::Rgb(214, 144, 96),   // muted terracotta
                emerald: Color::Rgb(110, 189, 148), // calm sage green
                rose: Color::Rgb(214, 118, 128),    // muted coral red
                text: Color::Rgb(226, 232, 240),    // crisp slate-200
                dim: Color::Rgb(130, 144, 164),     // calm slate-400
                border: Color::Rgb(68, 80, 98),     // understated slate border
                pill_style: PillStyle::Tinted {
                    bg: Color::Rgb(35, 45, 62),
                },
                select_bg: Color::Rgb(30, 41, 59),
            },
            TopTheme::Nord => Self {
                color: true,
                theme,
                cyan: Color::Rgb(136, 192, 208),    // nord8 frost
                blue: Color::Rgb(129, 161, 193),    // nord9 frost
                violet: Color::Rgb(180, 142, 173),  // nord15 aurora
                magenta: Color::Rgb(180, 142, 173), // nord15 aurora
                amber: Color::Rgb(235, 203, 139),   // nord13 yellow
                orange: Color::Rgb(208, 135, 112),  // nord12 orange
                emerald: Color::Rgb(163, 190, 140), // nord14 green
                rose: Color::Rgb(218, 120, 128),    // lifted nord11 red (>= 4.5:1 on select_bg)
                text: Color::Rgb(236, 239, 244),    // nord6 snow
                dim: Color::Rgb(148, 160, 180),     // muted polar (>= 4.5:1 on select_bg)
                border: Color::Rgb(76, 86, 106),    // nord3 polar night
                pill_style: PillStyle::Tinted {
                    bg: Color::Rgb(36, 42, 54),
                },
                select_bg: Color::Rgb(40, 46, 58),
            },
            TopTheme::Amber => Self {
                color: true,
                theme,
                cyan: Color::Rgb(240, 185, 86),   // warm phosphor gold
                blue: Color::Rgb(214, 162, 86),   // muted brass
                violet: Color::Rgb(204, 150, 94), // warm bronze
                magenta: Color::Rgb(224, 146, 88), // copper
                amber: Color::Rgb(251, 191, 36),  // bright amber
                orange: Color::Rgb(234, 134, 68), // deep orange
                emerald: Color::Rgb(164, 196, 126), // olive sage
                rose: Color::Rgb(218, 104, 92),   // warm rust red
                text: Color::Rgb(245, 235, 214),  // warm cream
                dim: Color::Rgb(154, 136, 110),   // warm taupe
                border: Color::Rgb(92, 76, 56),   // dark bronze
                pill_style: PillStyle::Tinted {
                    bg: Color::Rgb(52, 40, 24),
                },
                select_bg: Color::Rgb(48, 37, 22),
            },
            TopTheme::Mono => Self {
                color: true,
                theme,
                cyan: Color::Rgb(222, 222, 222),
                blue: Color::Rgb(194, 194, 194),
                violet: Color::Rgb(194, 194, 194),
                magenta: Color::Rgb(208, 208, 208),
                amber: Color::Rgb(212, 212, 212),
                orange: Color::Rgb(226, 226, 226),
                emerald: Color::Rgb(234, 234, 234),
                rose: Color::Rgb(245, 245, 245),
                text: Color::Rgb(234, 234, 234),
                dim: Color::Rgb(138, 138, 138),
                border: Color::Rgb(82, 82, 82),
                pill_style: PillStyle::Tinted {
                    bg: Color::Rgb(44, 44, 44),
                },
                select_bg: Color::Rgb(40, 40, 40),
            },
            TopTheme::Prism => Self {
                color: true,
                theme,
                cyan: Color::Rgb(56, 189, 248),     // #38bdf8
                blue: Color::Rgb(96, 165, 250),     // #60a5fa
                violet: Color::Rgb(192, 132, 252),  // #c084fc
                magenta: Color::Rgb(232, 121, 249), // #e879f9
                amber: Color::Rgb(251, 191, 36),    // #fbbf24
                orange: Color::Rgb(251, 146, 60),   // #fb923c
                emerald: Color::Rgb(52, 211, 153),  // #34d399
                rose: Color::Rgb(251, 113, 133),    // #fb7185
                text: Color::Rgb(241, 245, 249),    // #f1f5f9
                dim: Color::Rgb(148, 163, 184),     // #94a3b8
                border: Color::Rgb(71, 85, 105),    // #475569
                pill_style: PillStyle::Solid {
                    fg: Color::Rgb(15, 23, 42),
                },
                select_bg: Color::Rgb(26, 36, 56),
            },
        }
    }

    fn is_prism(&self) -> bool {
        self.theme == TopTheme::Prism
    }

    fn card_border(&self, prism_accent: Color) -> Color {
        if self.is_prism() {
            prism_accent
        } else {
            self.border
        }
    }

    fn card_title(&self, prism_accent: Color) -> Color {
        if self.is_prism() {
            prism_accent
        } else {
            self.text
        }
    }

    fn key_color(&self, prism_accent: Color) -> Color {
        if self.is_prism() {
            prism_accent
        } else {
            self.cyan
        }
    }

    fn backend_accent(&self, idx: usize) -> Color {
        if !self.color {
            return Color::Reset;
        }
        if !self.is_prism() {
            return self.text;
        }
        const ACCENTS: [Color; 6] = [
            Color::Rgb(56, 189, 248),  // cyan
            Color::Rgb(192, 132, 252), // violet
            Color::Rgb(52, 211, 153),  // emerald
            Color::Rgb(251, 191, 36),  // amber
            Color::Rgb(96, 165, 250),  // blue
            Color::Rgb(251, 113, 133), // rose
        ];
        ACCENTS[idx % ACCENTS.len()]
    }

    fn bar_accent(&self, idx: usize) -> Color {
        if !self.color {
            return Color::Reset;
        }
        if self.is_prism() {
            self.backend_accent(idx)
        } else {
            self.cyan
        }
    }

    fn prism_stop(&self, t: f64) -> Color {
        if !self.color {
            return Color::Reset;
        }
        if !self.is_prism() {
            return self.border;
        }
        const STOPS: [(u8, u8, u8); 5] = [
            (56, 189, 248),  // cyan #38bdf8
            (96, 165, 250),  // blue #60a5fa
            (232, 121, 249), // magenta #e879f9
            (251, 191, 36),  // amber #fbbf24
            (52, 211, 153),  // emerald #34d399
        ];
        let clamped = t.clamp(0.0, 1.0);
        let scaled = clamped * (STOPS.len() - 1) as f64;
        let idx = (scaled.floor() as usize).min(STOPS.len() - 2);
        let frac = scaled - idx as f64;
        let (r0, g0, b0) = STOPS[idx];
        let (r1, g1, b1) = STOPS[idx + 1];
        let lerp = |a: u8, b: u8| -> u8 { (a as f64 + (b as f64 - a as f64) * frac).round() as u8 };
        Color::Rgb(lerp(r0, r1), lerp(g0, g1), lerp(b0, b1))
    }

    fn pill(&self, text: String, accent: Color) -> Span<'static> {
        match self.pill_style {
            PillStyle::Plain => Span::raw(format!("[{text}]")),
            PillStyle::Solid { fg } => Span::styled(
                format!(" {text} "),
                Style::default()
                    .fg(fg)
                    .bg(accent)
                    .add_modifier(Modifier::BOLD),
            ),
            PillStyle::Tinted { bg } => Span::styled(
                format!(" {text} "),
                Style::default()
                    .fg(accent)
                    .bg(bg)
                    .add_modifier(Modifier::BOLD),
            ),
        }
    }

    fn bold(&self, fg: Color) -> Style {
        if self.color {
            Style::default().fg(fg).add_modifier(Modifier::BOLD)
        } else {
            Style::default().add_modifier(Modifier::BOLD)
        }
    }

    fn fg(&self, fg: Color) -> Style {
        if self.color {
            Style::default().fg(fg)
        } else {
            Style::default()
        }
    }

    fn dim_style(&self) -> Style {
        if self.color {
            Style::default().fg(self.dim)
        } else {
            Style::default()
        }
    }
}

/// Render the `iris top` dashboard into a ratatui `Frame`.
pub fn draw(frame: &mut ratatui::Frame<'_>, app: &TopApp) {
    let area = frame.area();
    if area.width < 20 || area.height < 8 {
        let text = if !app.once_mode && matches!(app.pending_confirm, Some(PendingConfirm::Quit)) {
            "Quit iris top? [y/n]"
        } else if !app.once_mode && app.pending_confirm.is_some() {
            "Confirm action? [y/n]"
        } else {
            "iris top: terminal too small"
        };
        let msg = Paragraph::new(text)
            .alignment(Alignment::Center)
            .wrap(Wrap { trim: true });
        frame.render_widget(msg, area);
        return;
    }

    let pal = Palette::new(app.no_color, app.theme);

    let header_height: u16 = if app.targets.len() > 1 { 4 } else { 3 };
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(header_height), Constraint::Min(5)])
        .split(area);

    render_header(frame, root[0], app, &pal);

    let Some(snap) = app.snapshot.as_ref() else {
        render_connecting(frame, root[1], app, &pal);
        if !app.once_mode
            && let Some(ref confirm) = app.pending_confirm
        {
            render_confirm_modal(frame, area, confirm, app.targets.len() > 1, &pal);
        }
        return;
    };

    let body = root[1];
    let kpi_height: u16 = if body.height >= 18 { 5 } else { 4 };
    let backend_rows = snap.backends.len().clamp(1, 10) as u16;
    let ideal_table_height = backend_rows.saturating_add(3);
    let min_bottom_height: u16 = if body.height >= 20 { 8 } else { 6 };
    let max_table_height = body
        .height
        .saturating_sub(kpi_height)
        .saturating_sub(min_bottom_height)
        .max(4);
    let table_height = ideal_table_height.min(max_table_height).max(4);

    let sections = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(kpi_height),
            Constraint::Length(table_height),
            Constraint::Min(4),
        ])
        .split(body);

    render_kpi_cards(frame, sections[0], snap, app, &pal);
    render_backends_table(frame, sections[1], snap, app, &pal);
    render_bottom_panels(frame, sections[2], snap, app, &pal);

    if !app.once_mode
        && let Some(ref confirm) = app.pending_confirm
    {
        render_confirm_modal(frame, area, confirm, app.targets.len() > 1, &pal);
    }
}

fn render_header(frame: &mut ratatui::Frame<'_>, area: Rect, app: &TopApp, pal: &Palette) {
    let multi = app.targets.len() > 1;
    let constraints: Vec<Constraint> = if multi {
        vec![
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ]
    } else {
        vec![
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ]
    };
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(area);

    // Line 1: Logo, URL, policy/selene pills, uptime, live status badge.
    let mut left_spans: Vec<Span<'static>> = Vec::new();
    if pal.is_prism() {
        let logo_chars = ['✦', ' ', 'I', 'R', 'I', 'S'];
        for (i, ch) in logo_chars.iter().enumerate() {
            let t = i as f64 / (logo_chars.len() - 1) as f64;
            left_spans.push(Span::styled(ch.to_string(), pal.bold(pal.prism_stop(t))));
        }
    } else {
        left_spans.push(Span::styled("✦ ", pal.bold(pal.cyan)));
        left_spans.push(Span::styled("IRIS", pal.bold(pal.text)));
    }
    left_spans.push(Span::styled(
        format!(" v{} ", env!("CARGO_PKG_VERSION")),
        pal.dim_style(),
    ));
    left_spans.push(Span::styled(
        format!(" {} ", app.target_url),
        pal.bold(pal.text),
    ));

    if let Some(snap) = app.snapshot.as_ref() {
        let policy_name = if snap.policy.is_empty() {
            "unknown"
        } else {
            snap.policy.as_str()
        };
        let policy_color = match policy_name {
            "soft-pd" => pal.magenta,
            "prefix" => pal.cyan,
            "least-loaded" => pal.blue,
            _ => pal.violet,
        };
        left_spans.push(Span::raw(" "));
        left_spans.push(pal.pill(policy_name.to_owned(), policy_color));

        if snap.shared_selene {
            left_spans.push(Span::raw(" "));
            left_spans.push(pal.pill("shared-selene".to_owned(), pal.emerald));
        }

        if area.width >= 92 {
            left_spans.push(Span::styled(
                format!("  up {}", format_uptime(snap.uptime_s)),
                pal.fg(pal.dim),
            ));
        }
    }

    let status_span = if !app.connected {
        let err_hint = app
            .last_error
            .as_deref()
            .map(|e| format!(" ({})", truncate_chars(e, 26)))
            .unwrap_or_default();
        Span::styled(format!("● RECONNECTING{err_hint}"), pal.bold(pal.rose))
    } else if app.paused {
        Span::styled(
            format!("⏸ PAUSED {}ms", app.interval_ms),
            pal.bold(pal.amber),
        )
    } else {
        Span::styled(
            format!("● LIVE {}ms", app.interval_ms),
            pal.bold(pal.emerald),
        )
    };

    let line1_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Min(20),
            Constraint::Length(status_span.width() as u16 + 1),
        ])
        .split(rows[0]);
    frame.render_widget(Paragraph::new(Line::from(left_spans)), line1_cols[0]);
    frame.render_widget(
        Paragraph::new(Line::from(status_span)).alignment(Alignment::Right),
        line1_cols[1],
    );

    // Optional multi-cluster tab bar when polling >1 iris URL.
    let (keys_row, rule_row) = if multi {
        let mut tab_spans: Vec<Span<'static>> = vec![Span::styled(" Clusters: ", pal.dim_style())];
        for (i, t) in app.targets.iter().enumerate() {
            let (dot, dot_color, summary) = if !t.connected {
                let tag = if t.last_error.is_some() { "err" } else { "…" };
                ("✕", pal.rose, tag.to_owned())
            } else if let Some(ref s) = t.snapshot {
                let drn = s.effective_draining_backends();
                let color = if s.healthy_backends == 0 {
                    pal.rose
                } else if drn > 0 || s.healthy_backends < s.total_backends {
                    pal.amber
                } else {
                    pal.emerald
                };
                let glyph = if s.healthy_backends == 0 {
                    "✕"
                } else if drn > 0 {
                    "◌"
                } else {
                    "●"
                };
                (
                    glyph,
                    color,
                    format!("{}/{}", s.healthy_backends, s.total_backends),
                )
            } else {
                ("●", pal.dim, "…".to_owned())
            };
            let label = truncate_chars(&t.label, 18);
            if i == app.active_target {
                let pill_text = format!("{}:{} {}", i + 1, label, summary);
                tab_spans.push(pal.pill(pill_text, pal.cyan));
            } else {
                tab_spans.push(Span::styled(
                    format!(" {}:{}", i + 1, label),
                    pal.dim_style(),
                ));
                tab_spans.push(Span::styled(format!(" {dot}"), pal.bold(dot_color)));
                tab_spans.push(Span::styled(format!("{summary} "), pal.dim_style()));
            }
            if i + 1 < app.targets.len() {
                tab_spans.push(Span::raw(" "));
            }
        }
        frame.render_widget(Paragraph::new(Line::from(tab_spans)), rows[1]);
        (rows[2], rows[3])
    } else {
        (rows[1], rows[2])
    };

    // Compact hotkey legend + view/sort/activity/theme pills (tightened on narrow terminals to avoid clipping).
    let view_label = if app.compact_mode { "compact" } else { "wide" };
    let theme_label = app.theme.label();
    let activity_label = app.activity_style.label();
    let narrow_keys = (multi && area.width < 110) || (!multi && area.width < 94);
    let mut keys_spans = if narrow_keys {
        let mut spans = vec![
            Span::styled(" [q]", pal.bold(pal.key_color(pal.cyan))),
            Span::styled("quit ", pal.dim_style()),
            Span::styled("[p]", pal.bold(pal.key_color(pal.amber))),
            Span::styled("pause ", pal.dim_style()),
            Span::styled("[r]", pal.bold(pal.key_color(pal.violet))),
            Span::styled("rst ", pal.dim_style()),
            Span::styled("[+/-]", pal.bold(pal.key_color(pal.emerald))),
            Span::styled("rate ", pal.dim_style()),
            Span::styled("[f]", pal.bold(pal.key_color(pal.magenta))),
            Span::styled(format!("{view_label} "), pal.dim_style()),
            Span::styled("[s]", pal.bold(pal.key_color(pal.blue))),
            Span::styled(format!("{} ", app.sort_mode.label()), pal.dim_style()),
        ];
        if !multi {
            let short_act = match app.activity_style {
                ActivityStyle::Bars => "bars",
                ActivityStyle::Graphs => "grph",
            };
            spans.push(Span::styled("[g]", pal.bold(pal.key_color(pal.magenta))));
            spans.push(Span::styled(format!("{short_act} "), pal.dim_style()));
        }
        spans.push(Span::styled("[t]", pal.bold(pal.key_color(pal.cyan))));
        spans.push(Span::styled(theme_label.to_owned(), pal.dim_style()));
        if multi {
            spans.push(Span::styled(
                " [Tab/1-9]",
                pal.bold(pal.key_color(pal.cyan)),
            ));
            spans.push(Span::styled("sw", pal.dim_style()));
        }
        spans
    } else {
        let mut spans = vec![
            Span::styled(" [q]", pal.bold(pal.key_color(pal.cyan))),
            Span::styled(" quit ", pal.dim_style()),
            Span::styled("[p/spc]", pal.bold(pal.key_color(pal.amber))),
            Span::styled(" pause ", pal.dim_style()),
            Span::styled("[r]", pal.bold(pal.key_color(pal.violet))),
            Span::styled(" reset ", pal.dim_style()),
            Span::styled("[+/-]", pal.bold(pal.key_color(pal.emerald))),
            Span::styled(" rate ", pal.dim_style()),
            Span::styled("[f]", pal.bold(pal.key_color(pal.magenta))),
            Span::styled(format!(" {view_label} "), pal.dim_style()),
            Span::styled("[s]", pal.bold(pal.key_color(pal.blue))),
            Span::styled(format!(" sort:{} ", app.sort_mode.label()), pal.dim_style()),
            Span::styled("[g]", pal.bold(pal.key_color(pal.magenta))),
            Span::styled(format!(" {activity_label} "), pal.dim_style()),
            Span::styled("[t]", pal.bold(pal.key_color(pal.cyan))),
            Span::styled(format!(" {theme_label}"), pal.dim_style()),
        ];
        if multi {
            spans.push(Span::styled(
                " [Tab/1-9]",
                pal.bold(pal.key_color(pal.cyan)),
            ));
            spans.push(Span::styled(" switch", pal.dim_style()));
        }
        spans
    };
    if let Some(err) = app.last_error.as_deref()
        && !app.connected
        && area.width >= 100
    {
        keys_spans.push(Span::styled(
            format!("  │ err: {}", truncate_chars(err, 42)),
            pal.fg(pal.rose),
        ));
    }
    frame.render_widget(Paragraph::new(Line::from(keys_spans)), keys_row);

    // Header divider rule: rainbow bar in Prism theme, calm thin slate rule otherwise.
    let w = area.width as usize;
    if pal.is_prism() {
        let mut rule_spans = Vec::with_capacity(w);
        for i in 0..w {
            let t = if w <= 1 {
                0.0
            } else {
                i as f64 / (w - 1) as f64
            };
            rule_spans.push(Span::styled("━", pal.fg(pal.prism_stop(t))));
        }
        frame.render_widget(Paragraph::new(Line::from(rule_spans)), rule_row);
    } else {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled("─".repeat(w), pal.fg(pal.border)))),
            rule_row,
        );
    }
}

fn render_connecting(frame: &mut ratatui::Frame<'_>, area: Rect, app: &TopApp, pal: &Palette) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.card_border(pal.cyan)))
        .title(Span::styled(
            " ✦ Connecting to Iris ",
            pal.bold(pal.card_title(pal.cyan)),
        ));
    let mut lines = vec![
        Line::from(""),
        Line::from(vec![
            Span::styled("Polling ", pal.dim_style()),
            Span::styled(format!("{}/status", app.target_url), pal.bold(pal.text)),
            Span::styled(format!(" every {} ms...", app.interval_ms), pal.dim_style()),
        ]),
    ];
    if let Some(err) = app.last_error.as_deref() {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            format!("Last error: {err}"),
            pal.bold(pal.rose),
        )));
    }
    if !app.once_mode {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            "Press q (confirm) or Ctrl-C to exit.",
            pal.dim_style(),
        )));
    }
    let p = Paragraph::new(lines)
        .block(block)
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true });
    frame.render_widget(p, area);
}

fn render_kpi_cards(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .split(area);

    // Card 1: Fleet & Load
    let health_color = if snap.total_backends == 0 || snap.healthy_backends == 0 {
        pal.rose
    } else if snap.healthy_backends < snap.total_backends {
        pal.amber
    } else {
        pal.emerald
    };
    let active = snap.total_effective_active();
    let total_slots = snap.total_slots();
    let slot_ratio = if total_slots > 0 {
        (active as f64 / total_slots as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let slot_color = load_color(slot_ratio, pal);
    let bar_w = cols[0].width.saturating_sub(10).clamp(6, 20) as usize;
    let draining = snap.effective_draining_backends();
    let q_depth = snap.backfill_queue.depth;
    let q_color =
        if snap.backfill_queue.max_depth > 0 && q_depth * 2 >= snap.backfill_queue.max_depth {
            pal.amber
        } else {
            pal.cyan
        };
    let card_w = cols[0].width;
    let narrow_fleet = card_w < 28;
    let fleet_line3 = if q_depth > 0 {
        if card_w < 28 {
            let mut spans = vec![
                Span::styled("inf ", pal.dim_style()),
                Span::styled(
                    snap.total_inflight_requests.to_string(),
                    pal.bold(if snap.total_inflight_requests > 0 {
                        pal.cyan
                    } else {
                        pal.dim
                    }),
                ),
            ];
            if draining == 0 {
                spans.push(Span::styled("·p ", pal.dim_style()));
                spans.push(Span::styled(
                    snap.total_pending().to_string(),
                    pal.bold(if snap.total_pending() > 0 {
                        pal.amber
                    } else {
                        pal.dim
                    }),
                ));
            }
            spans.push(Span::styled("·q ", pal.dim_style()));
            spans.push(Span::styled(q_depth.to_string(), pal.bold(q_color)));
            if draining > 0 {
                spans.push(Span::styled("·d ", pal.dim_style()));
                spans.push(Span::styled(draining.to_string(), pal.bold(pal.amber)));
            }
            spans
        } else if card_w < 34 {
            if draining > 0 {
                vec![
                    Span::styled("inf ", pal.dim_style()),
                    Span::styled(
                        snap.total_inflight_requests.to_string(),
                        pal.bold(if snap.total_inflight_requests > 0 {
                            pal.cyan
                        } else {
                            pal.dim
                        }),
                    ),
                    Span::styled("·p ", pal.dim_style()),
                    Span::styled(
                        snap.total_pending().to_string(),
                        pal.bold(if snap.total_pending() > 0 {
                            pal.amber
                        } else {
                            pal.dim
                        }),
                    ),
                    Span::styled("·q ", pal.dim_style()),
                    Span::styled(q_depth.to_string(), pal.bold(q_color)),
                    Span::styled("·d ", pal.dim_style()),
                    Span::styled(draining.to_string(), pal.bold(pal.amber)),
                ]
            } else {
                vec![
                    Span::styled("inf ", pal.dim_style()),
                    Span::styled(
                        snap.total_inflight_requests.to_string(),
                        pal.bold(if snap.total_inflight_requests > 0 {
                            pal.cyan
                        } else {
                            pal.dim
                        }),
                    ),
                    Span::styled(" · p ", pal.dim_style()),
                    Span::styled(
                        snap.total_pending().to_string(),
                        pal.bold(if snap.total_pending() > 0 {
                            pal.amber
                        } else {
                            pal.dim
                        }),
                    ),
                    Span::styled(" · q ", pal.dim_style()),
                    Span::styled(q_depth.to_string(), pal.bold(q_color)),
                ]
            }
        } else if draining > 0 && card_w < 42 {
            vec![
                Span::styled("inf ", pal.dim_style()),
                Span::styled(
                    snap.total_inflight_requests.to_string(),
                    pal.bold(if snap.total_inflight_requests > 0 {
                        pal.cyan
                    } else {
                        pal.dim
                    }),
                ),
                Span::styled(" · p ", pal.dim_style()),
                Span::styled(
                    snap.total_pending().to_string(),
                    pal.bold(if snap.total_pending() > 0 {
                        pal.amber
                    } else {
                        pal.dim
                    }),
                ),
                Span::styled(" · q ", pal.dim_style()),
                Span::styled(q_depth.to_string(), pal.bold(q_color)),
                Span::styled(" · drn ", pal.dim_style()),
                Span::styled(draining.to_string(), pal.bold(pal.amber)),
            ]
        } else {
            let mut spans = vec![
                Span::styled("inflight ", pal.dim_style()),
                Span::styled(
                    snap.total_inflight_requests.to_string(),
                    pal.bold(if snap.total_inflight_requests > 0 {
                        pal.cyan
                    } else {
                        pal.dim
                    }),
                ),
                Span::styled(" · pend ", pal.dim_style()),
                Span::styled(
                    snap.total_pending().to_string(),
                    pal.bold(if snap.total_pending() > 0 {
                        pal.amber
                    } else {
                        pal.dim
                    }),
                ),
                Span::styled(" · q ", pal.dim_style()),
                Span::styled(q_depth.to_string(), pal.bold(q_color)),
            ];
            if draining > 0 {
                spans.push(Span::styled(" · drn ", pal.dim_style()));
                spans.push(Span::styled(draining.to_string(), pal.bold(pal.amber)));
            }
            spans
        }
    } else if narrow_fleet && draining > 0 {
        vec![
            Span::styled("inf ", pal.dim_style()),
            Span::styled(
                snap.total_inflight_requests.to_string(),
                pal.bold(if snap.total_inflight_requests > 0 {
                    pal.cyan
                } else {
                    pal.dim
                }),
            ),
            Span::styled("·p ", pal.dim_style()),
            Span::styled(
                snap.total_pending().to_string(),
                pal.bold(if snap.total_pending() > 0 {
                    pal.amber
                } else {
                    pal.dim
                }),
            ),
            Span::styled("·drn ", pal.dim_style()),
            Span::styled(draining.to_string(), pal.bold(pal.amber)),
        ]
    } else {
        let mut spans = vec![
            Span::styled("inflight ", pal.dim_style()),
            Span::styled(
                snap.total_inflight_requests.to_string(),
                pal.bold(if snap.total_inflight_requests > 0 {
                    pal.cyan
                } else {
                    pal.dim
                }),
            ),
            Span::styled(" · pend ", pal.dim_style()),
            Span::styled(
                snap.total_pending().to_string(),
                pal.bold(if snap.total_pending() > 0 {
                    pal.amber
                } else {
                    pal.dim
                }),
            ),
        ];
        if draining > 0 {
            spans.push(Span::styled(" · drn ", pal.dim_style()));
            spans.push(Span::styled(draining.to_string(), pal.bold(pal.amber)));
        }
        spans
    };
    let fleet_lines = vec![
        Line::from(vec![
            Span::styled(
                format!("{}/{}", snap.healthy_backends, snap.total_backends),
                pal.bold(health_color),
            ),
            Span::styled(" up  ", pal.dim_style()),
            Span::styled(format!("{active}/{total_slots}"), pal.bold(slot_color)),
            Span::styled(" slots", pal.dim_style()),
        ]),
        gauge_line(slot_ratio, bar_w, slot_color, pal),
        Line::from(fleet_line3),
    ];
    let fleet_block = card_block("Fleet & Load", pal.emerald, pal);
    frame.render_widget(Paragraph::new(fleet_lines).block(fleet_block), cols[0]);

    // Card 2: Pure-VRAM KV Pool
    let kv_total = snap.total_kv_tokens();
    let kv_active = snap.total_active_kv_tokens();
    let kv_cached = snap.total_cached_kv_tokens();
    let kv_free = snap.total_free_kv_tokens();
    let kv_reused = snap.total_cache_reused_tokens();
    let kv_reused_tps = snap.total_reused_tok_per_sec();
    let kv_bar_w = cols[1].width.saturating_sub(4).clamp(8, 26) as usize;
    let kv_narrow = cols[1].width < 28;
    let kv_total_label = if kv_narrow {
        format_tokens(kv_total)
    } else {
        format!("{} tok", format_tokens(kv_total))
    };
    let reused_label = if kv_reused_tps >= 1.0 {
        if kv_narrow {
            format!("{}/s", format_tok_rate(kv_reused_tps))
        } else {
            format!("{}/s reuse", format_tok_rate(kv_reused_tps))
        }
    } else if kv_narrow {
        format!("{} r", format_tokens(kv_reused))
    } else {
        format!("{} reused", format_tokens(kv_reused))
    };
    let kv_lines = vec![
        Line::from(vec![
            Span::styled(kv_total_label, pal.bold(pal.violet)),
            Span::styled(" · ", pal.dim_style()),
            Span::styled(reused_label, pal.bold(pal.emerald)),
        ]),
        stacked_kv_bar(kv_active, kv_cached, kv_total, kv_bar_w, pal),
        Line::from(vec![
            Span::styled("■", pal.fg(pal.magenta)),
            Span::styled(format!("{} ", format_tokens(kv_active)), pal.dim_style()),
            Span::styled("▓", pal.fg(pal.blue)),
            Span::styled(format!("{} ", format_tokens(kv_cached)), pal.dim_style()),
            Span::styled("░", pal.fg(pal.emerald)),
            Span::styled(format_tokens(kv_free), pal.dim_style()),
        ]),
    ];
    let kv_block = card_block("Pure-VRAM KV Pool", pal.violet, pal);
    frame.render_widget(Paragraph::new(kv_lines).block(kv_block), cols[1]);

    // Card 3: Throughput & Prefill
    let tok_s = snap.total_tok_per_sec();
    let pf_tok_s = snap.total_prefill_tok_per_sec();
    let prefill = snap.total_inflight_prefill_tokens;
    let prefill_busy = snap.prefill_busy_threshold > 0 && prefill >= snap.prefill_busy_threshold;
    let prefill_span = if prefill_busy {
        Span::styled(
            format!("🔥 {} tok", format_tokens(prefill)),
            pal.bold(pal.orange),
        )
    } else if prefill > 0 {
        Span::styled(
            format!("{} tok", format_tokens(prefill)),
            pal.bold(pal.amber),
        )
    } else {
        Span::styled("0 tok", pal.dim_style())
    };
    let mut tp_line2 = vec![Span::styled("Prefill: ", pal.dim_style()), prefill_span];
    if pf_tok_s >= 1.0 {
        tp_line2.push(Span::styled(
            format!(" · {}/s", format_tok_rate(pf_tok_s)),
            pal.bold(pal.violet),
        ));
    }
    let tp_line3 = if let Some(ref ttft) = snap.ttft
        && ttft.window_samples > 0
    {
        let p50_color = if ttft.p50_ms < 250.0 {
            pal.emerald
        } else if ttft.p50_ms < 1000.0 {
            pal.amber
        } else {
            pal.rose
        };
        let p95_color = if ttft.p95_ms < 500.0 {
            pal.cyan
        } else if ttft.p95_ms < 2000.0 {
            pal.amber
        } else {
            pal.rose
        };
        if cols[2].width < 26 {
            Line::from(vec![
                Span::styled("TTFT ", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p50_ms), pal.bold(p50_color)),
                Span::styled("/", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p95_ms), pal.bold(p95_color)),
            ])
        } else {
            Line::from(vec![
                Span::styled("TTFT ", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p50_ms), pal.bold(p50_color)),
                Span::styled(" / p95 ", pal.dim_style()),
                Span::styled(format_latency_ms(ttft.p95_ms), pal.bold(p95_color)),
            ])
        }
    } else {
        Line::from(vec![
            Span::styled("gen/m ", pal.dim_style()),
            Span::styled(
                format_tokens(snap.total_generated_last_minute()),
                pal.fg(pal.text),
            ),
            Span::styled(" · thr ", pal.dim_style()),
            Span::styled(format_tokens(snap.prefill_busy_threshold), pal.dim_style()),
        ])
    };
    let tp_lines = vec![
        Line::from(vec![
            Span::styled(
                format!("{} tok/s", format_tok_rate(tok_s)),
                pal.bold(pal.cyan),
            ),
            Span::styled(
                format!("  pk {}", format_tok_rate(app.history.peak_tok_per_sec)),
                pal.dim_style(),
            ),
        ]),
        Line::from(tp_line2),
        tp_line3,
    ];
    let tp_block = card_block("Throughput & Prefill", pal.cyan, pal);
    frame.render_widget(Paragraph::new(tp_lines).block(tp_block), cols[2]);

    // Card 4: Prefix Brain
    let hit_rate = snap.prefix_hit_rate.clamp(0.0, 1.0);
    let hit_color = if hit_rate >= 0.5 {
        pal.emerald
    } else if hit_rate >= 0.2 {
        pal.cyan
    } else {
        pal.amber
    };
    let lru_ratio = if snap.prefix_lru_capacity > 0 {
        (snap.prefix_lru_entries as f64 / snap.prefix_lru_capacity as f64).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let pfx_bar_w = cols[3].width.saturating_sub(10).clamp(6, 20) as usize;
    let total_err = snap.total_errors();
    let mut mix_spans = vec![
        Span::styled(
            format!("H:{}", snap.total_prefix_hits),
            pal.bold(pal.emerald),
        ),
        Span::styled(" ", pal.dim_style()),
        Span::styled(
            format!("S:{}", snap.total_soft_pd_steers),
            pal.bold(pal.magenta),
        ),
        Span::styled(" ", pal.dim_style()),
        Span::styled(
            format!("L:{}", snap.total_least_loaded()),
            pal.bold(pal.blue),
        ),
    ];
    if total_err > 0 {
        mix_spans.push(Span::styled(" ", pal.dim_style()));
        mix_spans.push(Span::styled(format!("E:{total_err}"), pal.bold(pal.rose)));
    }
    let pfx_lines = vec![
        Line::from(vec![
            Span::styled(format!("{:.1}%", hit_rate * 100.0), pal.bold(hit_color)),
            Span::styled(" hit  ", pal.dim_style()),
            Span::styled(
                format!(
                    "LRU {}/{}",
                    format_tokens(snap.prefix_lru_entries as u64),
                    format_tokens(snap.prefix_lru_capacity as u64)
                ),
                pal.fg(if lru_ratio > 0.85 { pal.amber } else { pal.dim }),
            ),
        ]),
        gauge_line(hit_rate, pfx_bar_w, hit_color, pal),
        Line::from(mix_spans),
    ];
    let pfx_block = card_block("Prefix Brain", pal.amber, pal);
    frame.render_widget(Paragraph::new(pfx_lines).block(pfx_block), cols[3]);
}

fn card_block(title: &str, accent: Color, pal: &Palette) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.card_border(accent)))
        .title(Span::styled(
            format!(" {title} "),
            pal.bold(pal.card_title(accent)),
        ))
}

fn gauge_line(ratio: f64, width: usize, fill_color: Color, pal: &Palette) -> Line<'static> {
    let clamped = ratio.clamp(0.0, 1.0);
    let filled = (clamped * width as f64).round() as usize;
    let filled = filled.min(width);
    let empty = width.saturating_sub(filled);
    Line::from(vec![
        Span::styled("█".repeat(filled), pal.fg(fill_color)),
        Span::styled("░".repeat(empty), pal.fg(pal.border)),
        Span::styled(format!(" {:>4.0}%", clamped * 100.0), pal.fg(fill_color)),
    ])
}

fn stacked_kv_bar(
    active: u64,
    cached: u64,
    total: u64,
    width: usize,
    pal: &Palette,
) -> Line<'static> {
    if total == 0 || width == 0 {
        return Line::from(Span::styled("░".repeat(width), pal.fg(pal.border)));
    }
    let act_ratio = (active as f64 / total as f64).clamp(0.0, 1.0);
    let cch_ratio = (cached as f64 / total as f64).clamp(0.0, (1.0 - act_ratio).max(0.0));
    let mut act_w = (act_ratio * width as f64).round() as usize;
    if active > 0 && act_w == 0 {
        act_w = 1;
    }
    act_w = act_w.min(width);
    let mut cch_w = (cch_ratio * width as f64).round() as usize;
    if cached > 0 && cch_w == 0 && act_w < width {
        cch_w = 1;
    }
    cch_w = cch_w.min(width.saturating_sub(act_w));
    let free_w = width.saturating_sub(act_w + cch_w);

    Line::from(vec![
        Span::styled("█".repeat(act_w), pal.fg(pal.magenta)),
        Span::styled("▓".repeat(cch_w), pal.fg(pal.blue)),
        Span::styled("░".repeat(free_w), pal.fg(pal.emerald)),
    ])
}

fn load_color(ratio: f64, pal: &Palette) -> Color {
    if ratio > 0.85 {
        pal.rose
    } else if ratio > 0.60 {
        pal.amber
    } else {
        pal.emerald
    }
}

fn render_backends_table(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let wide = !app.compact_mode && area.width >= 112;
    let extra_wide = wide && area.width >= 124;
    let interactive = !app.once_mode;
    let ordered = ordered_backends(snap, app.sort_mode);
    let selected_id = if interactive {
        app.selected_backend().map(|b| b.id.as_str())
    } else {
        None
    };

    let header_cells: Vec<Cell<'static>> = if wide {
        vec![
            Cell::from("Backend"),
            Cell::from("Wt"),
            Cell::from("Slots"),
            Cell::from("Prefill"),
            Cell::from("KV Pool (act/tot · cch)"),
            Cell::from("Cache%"),
            Cell::from("tok/s"),
            Cell::from("Mix (H/L/S)"),
            Cell::from("Alarms"),
        ]
    } else {
        vec![
            Cell::from("Backend"),
            Cell::from("Wt"),
            Cell::from("Slots"),
            Cell::from("Prefill"),
            Cell::from("KV"),
            Cell::from("Hit%"),
            Cell::from("tok/s"),
            Cell::from("Mix"),
            Cell::from("Alm"),
        ]
    };
    let header = Row::new(header_cells)
        .style(pal.bold(pal.cyan))
        .bottom_margin(0);

    let rows: Vec<Row<'static>> = ordered
        .iter()
        .map(|&(orig_idx, b)| {
            let is_selected = selected_id == Some(b.id.as_str());
            let accent = pal.backend_accent(orig_idx);
            let (dot, dot_color) = if b.draining {
                ("◌", pal.amber)
            } else {
                match b.health {
                    HealthState::Healthy => ("●", pal.emerald),
                    HealthState::Sleeping => ("◐", pal.amber),
                    HealthState::Unhealthy => ("✕", pal.rose),
                }
            };
            let id_limit = if wide { 12 } else { 10 };
            let mut id_spans = Vec::with_capacity(3);
            if interactive {
                if is_selected {
                    id_spans.push(Span::styled("▸", pal.bold(pal.cyan)));
                } else {
                    id_spans.push(Span::raw(" "));
                }
            }
            id_spans.push(Span::styled(format!("{dot} "), pal.bold(dot_color)));
            id_spans.push(Span::styled(
                truncate_chars(&b.id, id_limit),
                pal.bold(accent),
            ));
            let id_cell = Cell::from(Line::from(id_spans));

            let wt_color = if b.weight > 1.0 + 1e-6 {
                pal.amber
            } else if (b.weight - 1.0).abs() <= 1e-6 {
                pal.cyan
            } else {
                pal.dim
            };
            let wt_cell = Cell::from(Span::styled(format_weight(b.weight), pal.bold(wt_color)));

            // Slots mini-bar
            let act = b.effective_active();
            let cap = b.slot_capacity();
            let slot_ratio = if cap > 0 {
                (act as f64 / cap as f64).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let s_color = load_color(slot_ratio, pal);
            let slots_cell = if wide {
                let bw = if extra_wide { 5usize } else { 4usize };
                let filled = ((slot_ratio * bw as f64).round() as usize).min(bw);
                Cell::from(Line::from(vec![
                    Span::styled("█".repeat(filled), pal.fg(s_color)),
                    Span::styled("░".repeat(bw - filled), pal.fg(pal.border)),
                    Span::styled(format!(" {act:>2}/{cap:<2}"), pal.bold(s_color)),
                ]))
            } else {
                Cell::from(Span::styled(format!("{act}/{cap}"), pal.bold(s_color)))
            };

            // Prefill badge
            let pf = b.inflight_prefill_tokens;
            let pf_busy = snap.prefill_busy_threshold > 0 && pf >= snap.prefill_busy_threshold;
            let pf_cell = if pf_busy {
                Cell::from(Span::styled(
                    format!("🔥 {}", format_tokens(pf)),
                    pal.bold(pal.orange),
                ))
            } else if pf > 0 {
                Cell::from(Span::styled(format_tokens(pf), pal.bold(pal.amber)))
            } else {
                Cell::from(Span::styled("—", pal.dim_style()))
            };

            // KV proportion bar + used/total + cached
            let kv_tot = b.telemetry.total_kv_tokens;
            let kv_act = b.active_kv_tokens();
            let kv_cch = b.telemetry.cached_kv_tokens;
            let kv_cell = if kv_tot == 0 {
                Cell::from(Span::styled("—", pal.dim_style()))
            } else if wide {
                let kv_bw = if extra_wide { 5usize } else { 4usize };
                let mut bar = stacked_kv_bar(kv_act, kv_cch, kv_tot, kv_bw, pal);
                bar.spans.push(Span::styled(
                    format!(" {}/{} ", format_tokens(kv_act), format_tokens(kv_tot)),
                    pal.fg(pal.text),
                ));
                bar.spans.push(Span::styled(
                    format!("C:{}", format_tokens(kv_cch)),
                    pal.fg(pal.blue),
                ));
                Cell::from(bar)
            } else {
                let pct = (b.telemetry.kv_cache_usage_ratio.clamp(0.0, 1.0) * 100.0).round() as u64;
                let mut bar = stacked_kv_bar(kv_act, kv_cch, kv_tot, 4, pal);
                bar.spans
                    .push(Span::styled(format!(" {pct:>2}%"), pal.fg(pal.text)));
                Cell::from(bar)
            };

            // Cache hit %
            let cache_cell = match b.cache_hit_rate() {
                Some(r) => {
                    let c = if r >= 0.75 {
                        pal.emerald
                    } else if r >= 0.40 {
                        pal.cyan
                    } else {
                        pal.amber
                    };
                    Cell::from(Span::styled(format!("{:.0}%", r * 100.0), pal.bold(c)))
                }
                None => Cell::from(Span::styled("—", pal.dim_style())),
            };

            // tok/s
            let rate = b.tok_per_sec();
            let rate_cell = Cell::from(Span::styled(
                format_tok_rate(rate),
                if rate > 0.05 {
                    pal.bold(pal.cyan)
                } else {
                    pal.dim_style()
                },
            ));

            // Routing mix
            let mix_cell = if wide {
                Cell::from(Line::from(vec![
                    Span::styled(format!("H:{}", b.prefix_hits_total), pal.fg(pal.emerald)),
                    Span::raw(" "),
                    Span::styled(format!("L:{}", b.least_loaded_total), pal.fg(pal.blue)),
                    Span::raw(" "),
                    Span::styled(format!("S:{}", b.soft_pd_steers_total), pal.fg(pal.magenta)),
                ]))
            } else {
                Cell::from(Line::from(vec![
                    Span::styled(format!("{}", b.prefix_hits_total), pal.fg(pal.emerald)),
                    Span::styled("/", pal.dim_style()),
                    Span::styled(format!("{}", b.least_loaded_total), pal.fg(pal.blue)),
                    Span::styled("/", pal.dim_style()),
                    Span::styled(format!("{}", b.soft_pd_steers_total), pal.fg(pal.magenta)),
                ]))
            };

            // Pressure alarms
            let alarm_cell = format_alarm_cell(b, wide, pal);

            let row = Row::new(vec![
                id_cell, wt_cell, slots_cell, pf_cell, kv_cell, cache_cell, rate_cell, mix_cell,
                alarm_cell,
            ]);
            if is_selected && pal.color {
                row.style(Style::default().bg(pal.select_bg))
            } else {
                row
            }
        })
        .collect();

    let widths: Vec<Constraint> = if extra_wide {
        vec![
            Constraint::Length(15),
            Constraint::Length(4),
            Constraint::Length(11),
            Constraint::Length(8),
            Constraint::Length(24),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(16),
            Constraint::Min(23),
        ]
    } else if wide {
        vec![
            Constraint::Length(15),
            Constraint::Length(4),
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(23),
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Length(15),
            Constraint::Min(15),
        ]
    } else {
        vec![
            Constraint::Min(13),
            Constraint::Length(5),
            Constraint::Length(6),
            Constraint::Length(8),
            Constraint::Length(9),
            Constraint::Length(5),
            Constraint::Length(6),
            Constraint::Length(9),
            Constraint::Length(7),
        ]
    };

    let mode_tag = if wide { "wide" } else { "compact" };
    let title = format!(
        " Fleet Backends ({}) · {} · sort:{} ",
        snap.backends.len(),
        mode_tag,
        app.sort_mode.label()
    );
    let mut block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.card_border(pal.blue)))
        .title(Span::styled(title, pal.bold(pal.card_title(pal.blue))));

    if let Some(notice) = app.notice.as_ref() {
        let n_color = match notice.kind {
            NoticeKind::Info => pal.cyan,
            NoticeKind::Success => pal.emerald,
            NoticeKind::Warning => pal.amber,
            NoticeKind::Error => pal.rose,
        };
        let max_len = area.width.saturating_sub(6) as usize;
        block = block.title_bottom(Line::from(Span::styled(
            format!(" {} ", truncate_chars(&notice.text, max_len)),
            pal.bold(n_color),
        )));
    } else if interactive && let Some(sel) = app.selected_backend() {
        let sel_name = truncate_chars(&sel.id, 18);
        let (verb, verb_color) = if sel.draining {
            ("ON", pal.emerald)
        } else {
            ("OFF", pal.amber)
        };
        let bottom_line = if area.width < 88 {
            Line::from(vec![
                Span::styled(" [↑/↓] ", pal.dim_style()),
                Span::styled("[d] ", pal.bold(verb_color)),
                Span::styled(format!("{verb} {sel_name}"), pal.bold(pal.text)),
                Span::styled(" · ", pal.dim_style()),
                Span::styled("[D] ", pal.bold(pal.orange)),
                Span::styled("clr ", pal.dim_style()),
            ])
        } else {
            let d_upper = if sel.draining {
                "clear prefix"
            } else {
                "drain+clear"
            };
            Line::from(vec![
                Span::styled(" [↑/↓] ", pal.bold(pal.cyan)),
                Span::styled("select · ", pal.dim_style()),
                Span::styled("[d] ", pal.bold(verb_color)),
                Span::styled(format!("turn {sel_name} {verb}"), pal.bold(verb_color)),
                Span::styled(" · ", pal.dim_style()),
                Span::styled("[D] ", pal.bold(pal.orange)),
                Span::styled(format!("{d_upper} "), pal.dim_style()),
            ])
        };
        block = block.title_bottom(bottom_line);
    }

    let table = Table::new(rows, widths)
        .header(header)
        .column_spacing(1)
        .block(block);
    frame.render_widget(table, area);
}

fn format_alarm_cell(b: &BackendStatus, wide: bool, pal: &Palette) -> Cell<'static> {
    let is_down = b.health == HealthState::Unhealthy;
    if !is_down && !b.draining && !b.has_alarm() && b.restarts_total == 0 {
        if wide && b.disaggregated_decode {
            let label = if b.handoff_rpc_avg_ms.is_finite() && b.handoff_rpc_avg_ms > 0.0 {
                format!("✓ PD {}", format_latency_ms(b.handoff_rpc_avg_ms))
            } else {
                "✓ PD".to_owned()
            };
            return Cell::from(Span::styled(label, pal.fg(pal.cyan)));
        }
        if wide && b.active_adapters_count > 0 {
            return Cell::from(Span::styled(
                format!("✓ A:{}", b.active_adapters_count),
                pal.fg(pal.violet),
            ));
        }
        if wide && (b.reserve > 0 || b.soft_cap > 0) {
            return match (b.reserve, b.soft_cap) {
                (r, c) if r > 0 && c > 0 => {
                    Cell::from(Span::styled(format!("✓ rsv:{r} cap:{c}"), pal.fg(pal.cyan)))
                }
                (r, _) if r > 0 => Cell::from(Span::styled(format!("✓ rsv:{r}"), pal.fg(pal.cyan))),
                (_, c) => Cell::from(Span::styled(format!("✓ cap:{c}"), pal.dim_style())),
            };
        }
        return Cell::from(Span::styled(
            if wide { "✓ ok" } else { "✓" },
            pal.dim_style(),
        ));
    }
    let mut parts: Vec<Span<'static>> = Vec::new();
    let mut push_part = |label: String, color: Color| {
        if !parts.is_empty() {
            parts.push(Span::raw(" "));
        }
        parts.push(Span::styled(label, pal.bold(color)));
    };
    if is_down {
        push_part(
            if wide {
                "DOWN".to_owned()
            } else {
                "DN".to_owned()
            },
            pal.rose,
        );
    }
    if b.draining {
        push_part(
            if wide {
                "DRAIN".to_owned()
            } else {
                "DRN".to_owned()
            },
            pal.amber,
        );
    }
    if b.recent_handoff_strict_failures > 0 {
        push_part(
            if wide {
                "pd:err".to_owned()
            } else {
                "pd!".to_owned()
            },
            pal.rose,
        );
    } else if b.recent_handoff_fallbacks > 0 {
        push_part(
            if wide {
                "pd:fb".to_owned()
            } else {
                "pfb".to_owned()
            },
            pal.amber,
        );
    }
    if b.kv_eviction_pressure {
        push_part(
            if wide {
                "evict".to_owned()
            } else {
                "ev".to_owned()
            },
            pal.orange,
        );
    }
    if b.telemetry.parked_requests > 0 {
        push_part(format!("pk:{}", b.telemetry.parked_requests), pal.amber);
    }
    if b.telemetry.swapped_requests > 0 {
        push_part(format!("sw:{}", b.telemetry.swapped_requests), pal.orange);
    }
    if b.telemetry.preemptions_total > 0 {
        push_part(format!("pr:{}", b.telemetry.preemptions_total), pal.rose);
    }
    let sel = b.selene_pressure();
    if sel > 0 {
        push_part(format!("sl:{sel}"), pal.magenta);
    }
    if b.errors_total > 0 {
        push_part(format!("e:{}", b.errors_total), pal.rose);
    }
    if b.restarts_total > 0 {
        push_part(
            if wide {
                format!("rst:{}", b.restarts_total)
            } else {
                format!("r{}", b.restarts_total)
            },
            pal.cyan,
        );
    }
    if wide && !is_down && !b.draining {
        if b.reserve > 0 {
            if !parts.is_empty() {
                parts.push(Span::raw(" "));
            }
            parts.push(Span::styled(format!("rsv:{}", b.reserve), pal.fg(pal.cyan)));
        }
        if b.soft_cap > 0 {
            if !parts.is_empty() {
                parts.push(Span::raw(" "));
            }
            parts.push(Span::styled(format!("cap:{}", b.soft_cap), pal.dim_style()));
        }
    }
    Cell::from(Line::from(parts))
}

fn render_bottom_panels(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);

    render_sparklines_panel(frame, cols[0], snap, app, pal);
    render_traffic_and_aliases_panel(frame, cols[1], snap, pal);
}

fn render_sparklines_panel(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let title = match app.activity_style {
        ActivityStyle::Bars => {
            if area.width >= 48 {
                format!(
                    " Live Activity ({}/{} samples) · [g] graphs ",
                    app.history.len(),
                    HISTORY_LEN
                )
            } else {
                format!(
                    " Live Activity ({}/{}) [g] ",
                    app.history.len(),
                    HISTORY_LEN
                )
            }
        }
        ActivityStyle::Graphs => {
            if area.width >= 40 {
                " Live Activity (120s) · [g] bars ".to_owned()
            } else {
                " Live Activity · [g] bars ".to_owned()
            }
        }
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.card_border(pal.magenta)))
        .title(Span::styled(title, pal.bold(pal.card_title(pal.magenta))));
    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.width < 12 || inner.height < 3 {
        return;
    }

    if app.activity_style == ActivityStyle::Graphs && inner.width >= 22 && inner.height >= 6 {
        render_activity_graphs(frame, inner, snap, app, pal);
        return;
    }

    let tok_now = snap.total_tok_per_sec();
    let act_now = snap.total_effective_active();
    let pf_now = snap.total_inflight_prefill_tokens;

    let metrics = [
        (
            "tok/s",
            format_tok_rate(tok_now),
            format!("pk {}", format_tok_rate(app.history.peak_tok_per_sec)),
            &app.history.tok_per_sec_x10,
            pal.cyan,
        ),
        (
            "active reqs",
            act_now.to_string(),
            format!("pk {}", app.history.peak_active_reqs),
            &app.history.active_reqs,
            pal.magenta,
        ),
        (
            "prefill tok",
            format_tokens(pf_now),
            format!("pk {}", format_tokens(app.history.peak_inflight_prefill)),
            &app.history.inflight_prefill,
            pal.amber,
        ),
    ];

    let mut lines: Vec<Line<'static>> = Vec::new();
    let two_line_per_metric = inner.height >= 6;
    if two_line_per_metric {
        let spark_w = (inner.width as usize).min(HISTORY_LEN);
        for (label, now_s, peak_s, data, color) in metrics {
            lines.push(Line::from(vec![
                Span::styled(format!("{label:<12} "), pal.bold(color)),
                Span::styled(format!("{now_s:<8}"), pal.bold(pal.text)),
                Span::styled(peak_s, pal.dim_style()),
            ]));
            lines.push(Line::from(Span::styled(
                render_sparkline(data, spark_w),
                pal.fg(color),
            )));
        }
    } else {
        // Ultra-compact single-line per metric for tiny terminals.
        let spark_w = inner.width.saturating_sub(20).clamp(6, HISTORY_LEN as u16) as usize;
        for (label, now_s, _peak_s, data, color) in metrics {
            lines.push(Line::from(vec![
                Span::styled(format!("{label:<11} "), pal.bold(color)),
                Span::styled(render_sparkline(data, spark_w), pal.fg(color)),
                Span::styled(format!(" {now_s}"), pal.bold(pal.text)),
            ]));
        }
    }

    frame.render_widget(Paragraph::new(lines), inner);
}

fn format_count_peak(value: f64) -> String {
    if !value.is_finite() || value <= 0.0 {
        "0".to_owned()
    } else {
        format_tokens(value.round() as u64)
    }
}

fn render_activity_graphs(
    frame: &mut ratatui::Frame<'_>,
    inner: Rect,
    snap: &StatusSnapshot,
    app: &TopApp,
    pal: &Palette,
) {
    let now_t = app
        .history
        .graph_points
        .back()
        .map_or(0.0, |(time, _)| *time);
    let mut prefill_pts = Vec::with_capacity(app.history.graph_points.len());
    let mut decode_pts = Vec::with_capacity(app.history.graph_points.len());
    let mut active_pts = Vec::with_capacity(app.history.graph_points.len());
    let mut pf_q_pts = Vec::with_capacity(app.history.graph_points.len());
    for &(t, pt) in &app.history.graph_points {
        let x = (t - now_t).clamp(-GRAPH_WINDOW_SECS, 0.0);
        prefill_pts.push((x, pt.prefill_tok_s));
        decode_pts.push((x, pt.decode_tok_s));
        active_pts.push((x, pt.active_reqs));
        pf_q_pts.push((x, pt.inflight_prefill));
    }

    let tok_now = snap.total_tok_per_sec();
    let pf_tok_s = snap.total_prefill_tok_per_sec();
    let act_now = snap.total_effective_active();
    let pf_now = snap.total_inflight_prefill_tokens;

    if inner.width >= 44 && inner.height >= 12 {
        // Full 2x2 HyperFlare-style Braille chart grid.
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(inner);
        let top = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(rows[0]);
        let bottom = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(rows[1]);

        let pf_title = if top[0].width >= 28 {
            format!(" PREFILL {} tok/s ", format_tok_rate(pf_tok_s))
        } else {
            format!(" PREFILL {} ", format_tok_rate(pf_tok_s))
        };
        let gen_title = if top[1].width >= 30 {
            format!(" GENERATION {} tok/s ", format_tok_rate(tok_now))
        } else {
            format!(" GEN {} tok/s ", format_tok_rate(tok_now))
        };
        let act_title = if bottom[0].width >= 24 {
            format!(" ACTIVE {} reqs ", act_now)
        } else {
            format!(" ACTIVE {} ", act_now)
        };
        let pfq_title = if bottom[1].width >= 28 {
            format!(" PREFILL Q {} tok ", format_tokens(pf_now))
        } else {
            format!(" PF Q {} ", format_tokens(pf_now))
        };

        draw_braille_chart(
            frame,
            top[0],
            pf_title,
            &prefill_pts,
            pal.blue,
            format_tok_rate,
            pal,
        );
        draw_braille_chart(
            frame,
            top[1],
            gen_title,
            &decode_pts,
            pal.emerald,
            format_tok_rate,
            pal,
        );
        draw_braille_chart(
            frame,
            bottom[0],
            act_title,
            &active_pts,
            pal.magenta,
            format_count_peak,
            pal,
        );
        draw_braille_chart(
            frame,
            bottom[1],
            pfq_title,
            &pf_q_pts,
            pal.amber,
            format_count_peak,
            pal,
        );
    } else if inner.width >= 44 {
        // Wide but short pane: 1x2 PREFILL + GENERATION charts plus compact footer line.
        let (chart_area, footer_area) = if inner.height >= 7 {
            let split = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Min(6), Constraint::Length(1)])
                .split(inner);
            (split[0], Some(split[1]))
        } else {
            (inner, None)
        };
        let cols = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(chart_area);
        let pf_title = if cols[0].width >= 28 {
            format!(" PREFILL {} tok/s ", format_tok_rate(pf_tok_s))
        } else {
            format!(" PREFILL {} ", format_tok_rate(pf_tok_s))
        };
        let gen_title = if cols[1].width >= 30 {
            format!(" GENERATION {} tok/s ", format_tok_rate(tok_now))
        } else {
            format!(" GEN {} tok/s ", format_tok_rate(tok_now))
        };
        draw_braille_chart(
            frame,
            cols[0],
            pf_title,
            &prefill_pts,
            pal.blue,
            format_tok_rate,
            pal,
        );
        draw_braille_chart(
            frame,
            cols[1],
            gen_title,
            &decode_pts,
            pal.emerald,
            format_tok_rate,
            pal,
        );
        if let Some(footer) = footer_area {
            let line = Line::from(vec![
                Span::styled(" active ", pal.dim_style()),
                Span::styled(act_now.to_string(), pal.bold(pal.magenta)),
                Span::styled(" · prefill Q ", pal.dim_style()),
                Span::styled(
                    format!("{} tok", format_tokens(pf_now)),
                    pal.bold(pal.amber),
                ),
            ]);
            frame.render_widget(Paragraph::new(line), footer);
        }
    } else {
        // Compact 80x24 pane: hero GENERATION Braille chart plus 1-line summary.
        let (chart_area, footer_area) = if inner.height >= 7 {
            let split = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Min(6), Constraint::Length(1)])
                .split(inner);
            (split[0], Some(split[1]))
        } else {
            (inner, None)
        };
        let gen_title = if chart_area.width >= 30 {
            format!(" GENERATION {} tok/s ", format_tok_rate(tok_now))
        } else {
            format!(" GEN {} tok/s ", format_tok_rate(tok_now))
        };
        draw_braille_chart(
            frame,
            chart_area,
            gen_title,
            &decode_pts,
            pal.emerald,
            format_tok_rate,
            pal,
        );
        if let Some(footer) = footer_area {
            let line = Line::from(vec![
                Span::styled(" pf ", pal.dim_style()),
                Span::styled(
                    format!("{}/s", format_tok_rate(pf_tok_s)),
                    pal.bold(pal.blue),
                ),
                Span::styled(" · act ", pal.dim_style()),
                Span::styled(act_now.to_string(), pal.bold(pal.magenta)),
                Span::styled(" · q ", pal.dim_style()),
                Span::styled(format_tokens(pf_now), pal.bold(pal.amber)),
            ]);
            frame.render_widget(Paragraph::new(line), footer);
        }
    }
}

fn draw_braille_chart(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    title: String,
    points: &[(f64, f64)],
    color: Color,
    format_peak: fn(f64) -> String,
    pal: &Palette,
) {
    if area.width < 12 || area.height < 5 {
        return;
    }
    let peak = points
        .iter()
        .map(|&(_, y)| if y.is_finite() { y.max(0.0) } else { 0.0 })
        .fold(0.0_f64, f64::max);
    // Borders (2), x-axis line (1), and x-axis labels (1) occupy 4 rows outside the plot area.
    let label_rows = area.height.saturating_sub(4).max(2) as usize;
    let mut y_labels: Vec<Line<'static>> = vec![Line::default(); label_rows];
    y_labels[label_rows - 1] = Line::from(format_peak(peak));
    y_labels[label_rows - 2] = Line::from("max");

    let graph_type = if points.len() == 1 {
        GraphType::Scatter
    } else {
        GraphType::Line
    };
    let dataset = Dataset::default()
        .marker(Marker::Braille)
        .graph_type(graph_type)
        .style(pal.fg(color))
        .data(points);

    let title_color = if pal.is_prism() { color } else { pal.text };
    let border_color = if pal.is_prism() { color } else { pal.border };

    let chart = Chart::new(vec![dataset])
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(pal.fg(border_color))
                .title(Span::styled(title, pal.bold(title_color))),
        )
        .x_axis(
            Axis::default()
                .bounds([-GRAPH_WINDOW_SECS, 0.0])
                .labels([Span::raw("-120s"), Span::raw("now")])
                .style(pal.dim_style()),
        )
        .y_axis(
            Axis::default()
                .bounds([0.0, peak.max(1.0) * 1.15])
                .labels(y_labels)
                .style(pal.dim_style()),
        );
    frame.render_widget(chart, area);
}

fn render_traffic_and_aliases_panel(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &StatusSnapshot,
    pal: &Palette,
) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.fg(pal.card_border(pal.cyan)))
        .title(Span::styled(
            format!(" Traffic Share ({} reqs) & Aliases ", snap.total_routed),
            pal.bold(pal.card_title(pal.cyan)),
        ));
    let inner = block.inner(area);
    frame.render_widget(block, area);

    if inner.width < 12 || inner.height < 2 {
        return;
    }

    let mut lines: Vec<Line<'static>> = Vec::new();
    let total = snap.total_routed;
    let label_w = (inner.width as usize / 3).clamp(8, 16);
    let stats_w = 14usize;
    let bar_w = (inner.width as usize)
        .saturating_sub(label_w + stats_w + 2)
        .clamp(4, 28);

    let max_backend_lines = inner
        .height
        .saturating_sub(if snap.aliases.is_empty() { 0 } else { 2 })
        .max(1) as usize;

    for (idx, b) in snap.backends.iter().take(max_backend_lines).enumerate() {
        let accent = pal.backend_accent(idx);
        let bar_color = pal.bar_accent(idx);
        let share = if total > 0 {
            (b.routed_total as f64 / total as f64).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let mut filled = ((share * bar_w as f64).round() as usize).min(bar_w);
        if b.routed_total > 0 && filled == 0 && bar_w > 0 {
            filled = 1;
        }
        let empty = bar_w.saturating_sub(filled);
        let name = truncate_chars(&b.id, label_w);
        lines.push(Line::from(vec![
            Span::styled(format!("{name:<label_w$} "), pal.bold(accent)),
            Span::styled("█".repeat(filled), pal.fg(bar_color)),
            Span::styled("░".repeat(empty), pal.fg(pal.border)),
            Span::styled(
                format!(" {:>4} ({:>4.1}%)", b.routed_total, share * 100.0),
                pal.fg(pal.text),
            ),
        ]));
    }

    // Alias pills section
    if lines.len() < inner.height as usize {
        if snap.aliases.is_empty() {
            lines.push(Line::from(Span::styled(
                "Aliases: (none configured)",
                pal.dim_style(),
            )));
        } else {
            for (i, a) in snap.aliases.iter().enumerate() {
                if lines.len() >= inner.height as usize {
                    break;
                }
                let pill_color = pal.backend_accent(i + 1);
                let targets = a.effective_targets();
                let target_str = if targets.is_empty() {
                    "*".to_owned()
                } else {
                    format!("[{}]", targets.join(", "))
                };
                let mut spans = vec![pal.pill(a.alias.clone(), pill_color)];
                if let Some(prio) = a.default_priority {
                    let prio_style = match prio {
                        RequestPriority::High => pal.bold(pal.amber),
                        RequestPriority::Normal => pal.fg(pal.cyan),
                        RequestPriority::Low => pal.dim_style(),
                    };
                    spans.push(Span::raw(" "));
                    spans.push(Span::styled(format!("[{}]", prio.as_str()), prio_style));
                }
                spans.push(Span::styled(" → ", pal.bold(pal.amber)));
                spans.push(Span::styled(target_str, pal.fg(pal.text)));
                if !a.core_parameters.is_empty() {
                    let mut keys: Vec<&String> = a.core_parameters.keys().collect();
                    keys.sort();
                    let params: Vec<String> = keys
                        .into_iter()
                        .map(|k| format!("{k}={}", a.core_parameters[k]))
                        .collect();
                    spans.push(Span::styled(
                        format!(" {{{}}}", params.join(", ")),
                        pal.fg(pal.violet),
                    ));
                }
                lines.push(Line::from(spans));
            }
        }
    }

    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), inner);
}

fn render_confirm_modal(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    confirm: &PendingConfirm,
    multi_cluster: bool,
    pal: &Palette,
) {
    if area.width < 20 || area.height < 6 {
        return;
    }

    let (title_raw, accent, headline, detail, warning): (
        &str,
        Color,
        String,
        String,
        Option<String>,
    ) = match confirm {
        PendingConfirm::ToggleBackendDrain {
            target_label,
            backend_id,
            drain,
            clear_prefix,
            already_draining,
            is_last_active,
            ..
        } => {
            let scope = if multi_cluster {
                format!("[{}] ", truncate_chars(target_label, 16))
            } else {
                String::new()
            };
            let bid = truncate_chars(backend_id, 24);
            if *drain && *clear_prefix && *already_draining {
                (
                    "⚠ Confirm Clear Prefix",
                    pal.orange,
                    format!("Clear prefix/pin LRU on {scope}{bid}?"),
                    "Prefix, response & gRPC pins for this draining node are cleared.".to_owned(),
                    None,
                )
            } else if *drain && *clear_prefix {
                (
                    if *is_last_active {
                        "⚠ Confirm Last-Active Drain + Clear"
                    } else {
                        "⚠ Confirm Drain + Clear Prefix"
                    },
                    if *is_last_active {
                        pal.rose
                    } else {
                        pal.orange
                    },
                    format!("Drain {scope}{bid} and clear prefix/pin LRU?"),
                    "Active requests finish; prefix, response & gRPC pins are cleared.".to_owned(),
                    is_last_active.then(|| "⚠ WARNING: 0 active backends will remain!".to_owned()),
                )
            } else if *drain {
                (
                    if *is_last_active {
                        "⚠ Confirm Last-Active Drain"
                    } else {
                        "⚠ Confirm Drain Node"
                    },
                    if *is_last_active { pal.rose } else { pal.amber },
                    format!("Turn {scope}{bid} OFF (drain)?"),
                    "In-flight requests finish; new traffic routes to peers.".to_owned(),
                    is_last_active.then(|| "⚠ WARNING: 0 active backends will remain!".to_owned()),
                )
            } else {
                (
                    "Confirm Enable Node",
                    pal.emerald,
                    format!("Turn {scope}{bid} ON (undrain)?"),
                    "Backend will immediately accept new routed traffic.".to_owned(),
                    None,
                )
            }
        }
        PendingConfirm::ResetHistory { target_label, .. } => {
            let scope = if multi_cluster {
                format!(" for [{}]", truncate_chars(target_label, 18))
            } else {
                String::new()
            };
            (
                "⚠ Confirm Reset Stats",
                pal.amber,
                format!("Reset live activity history & peaks{scope}?"),
                "Clears sparklines, 120s Braille graphs, and observed peaks.".to_owned(),
                None,
            )
        }
        PendingConfirm::Quit => (
            "Confirm Quit",
            pal.cyan,
            "Quit iris top?".to_owned(),
            "Routers keep running; closes local graphs & history.".to_owned(),
            None,
        ),
    };

    let desired_h: u16 = if warning.is_some() { 8 } else { 7 };
    let modal_h = desired_h.min(area.height.saturating_sub(2)).max(5);
    let modal_w = area.width.saturating_sub(4).clamp(20, 66).min(area.width);
    let x = area.x + (area.width.saturating_sub(modal_w)) / 2;
    let y = area.y + (area.height.saturating_sub(modal_h)) / 2;
    let popup = Rect::new(x, y, modal_w, modal_h);

    let inner_w = modal_w.saturating_sub(2) as usize;
    let max_text = inner_w.saturating_sub(2).max(1);
    let title = format!(
        " {} ",
        truncate_chars(title_raw, inner_w.saturating_sub(2).max(1))
    );

    let mut lines: Vec<Line<'static>> = Vec::with_capacity(6);
    lines.push(Line::from(Span::styled(
        truncate_chars(&headline, max_text),
        pal.bold(pal.text),
    )));
    if modal_h >= 7 {
        lines.push(Line::from(Span::styled(
            truncate_chars(&detail, max_text),
            pal.dim_style(),
        )));
    }
    if let Some(warn) = warning {
        lines.push(Line::from(Span::styled(
            truncate_chars(&warn, max_text),
            pal.bold(pal.rose),
        )));
    }
    if modal_h >= 6 {
        lines.push(Line::from(""));
    }
    let btn_line = if inner_w >= 38 {
        Line::from(vec![
            Span::styled("[y / Enter]", pal.bold(accent)),
            Span::styled(" Confirm   ", pal.fg(pal.text)),
            Span::styled("[n / Esc]", pal.bold(pal.cyan)),
            Span::styled(" Cancel", pal.dim_style()),
        ])
    } else if inner_w >= 20 {
        Line::from(vec![
            Span::styled("[y/↵]", pal.bold(accent)),
            Span::styled(" OK  ", pal.fg(pal.text)),
            Span::styled("[n/Esc]", pal.bold(pal.cyan)),
            Span::styled(" No", pal.dim_style()),
        ])
    } else {
        Line::from(vec![
            Span::styled("[y]", pal.bold(accent)),
            Span::styled(" OK ", pal.fg(pal.text)),
            Span::styled("[n]", pal.bold(pal.cyan)),
            Span::styled(" No", pal.dim_style()),
        ])
    };
    lines.push(btn_line);

    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(pal.bold(accent))
        .title(Span::styled(title, pal.bold(accent)));

    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(lines)
            .block(block)
            .alignment(Alignment::Center),
        popup,
    );
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    if max_chars <= 1 {
        return "…".to_owned();
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

/// Render a single frame into a string (with 24-bit ANSI escapes when `!app.no_color`,
/// or pure plain UTF-8 text when `app.no_color`).
pub fn render_once_frame(app: &TopApp, width: u16, height: u16) -> String {
    let backend = TestBackend::new(width, height);
    let mut terminal = match Terminal::new(backend) {
        Ok(t) => t,
        Err(never) => match never {},
    };
    match terminal.draw(|f| draw(f, app)) {
        Ok(_) => {}
        Err(never) => match never {},
    }
    render_buffer_to_string(terminal.backend().buffer(), !app.no_color)
}

/// Convert a ratatui `Buffer` to an ANSI-colored or plain UTF-8 string.
pub fn render_buffer_to_string(buf: &Buffer, color: bool) -> String {
    let area = buf.area;
    let mut out = String::with_capacity(area.width as usize * area.height as usize * 4);

    for y in area.top()..area.bottom() {
        let mut last_non_space = area.left();
        for x in area.left()..area.right() {
            let cell = &buf[(x, y)];
            if cell.symbol() != " " || (color && cell.bg != Color::Reset) {
                last_non_space = x + 1;
            }
        }

        let mut cur_fg = Color::Reset;
        let mut cur_bg = Color::Reset;
        let mut cur_mod = Modifier::empty();
        let mut styled_open = false;

        for x in area.left()..last_non_space {
            let cell = &buf[(x, y)];
            if cell.diff_option == CellDiffOption::Skip {
                continue;
            }
            if color && (cell.fg != cur_fg || cell.bg != cur_bg || cell.modifier != cur_mod) {
                write_sgr(&mut out, cell.fg, cell.bg, cell.modifier);
                cur_fg = cell.fg;
                cur_bg = cell.bg;
                cur_mod = cell.modifier;
                styled_open =
                    cur_fg != Color::Reset || cur_bg != Color::Reset || !cur_mod.is_empty();
            }
            out.push_str(cell.symbol());
        }

        if color && styled_open {
            out.push_str("\x1b[0m");
        }
        out.push('\n');
    }

    out
}

fn write_sgr(out: &mut String, fg: Color, bg: Color, modifier: Modifier) {
    out.push_str("\x1b[0");
    if modifier.contains(Modifier::BOLD) {
        out.push_str(";1");
    }
    if modifier.contains(Modifier::DIM) {
        out.push_str(";2");
    }
    if modifier.contains(Modifier::ITALIC) {
        out.push_str(";3");
    }
    if modifier.contains(Modifier::UNDERLINED) {
        out.push_str(";4");
    }
    match fg {
        Color::Rgb(r, g, b) => {
            let _ = write!(out, ";38;2;{r};{g};{b}");
        }
        Color::Indexed(i) => {
            let _ = write!(out, ";38;5;{i}");
        }
        Color::Reset => {}
        other => {
            if let Some(code) = basic_fg_code(other) {
                let _ = write!(out, ";{code}");
            }
        }
    }
    match bg {
        Color::Rgb(r, g, b) => {
            let _ = write!(out, ";48;2;{r};{g};{b}");
        }
        Color::Indexed(i) => {
            let _ = write!(out, ";48;5;{i}");
        }
        Color::Reset => {}
        other => {
            if let Some(code) = basic_bg_code(other) {
                let _ = write!(out, ";{code}");
            }
        }
    }
    out.push('m');
}

fn basic_fg_code(c: Color) -> Option<u8> {
    match c {
        Color::Black => Some(30),
        Color::Red => Some(31),
        Color::Green => Some(32),
        Color::Yellow => Some(33),
        Color::Blue => Some(34),
        Color::Magenta => Some(35),
        Color::Cyan => Some(36),
        Color::Gray => Some(37),
        Color::DarkGray => Some(90),
        Color::LightRed => Some(91),
        Color::LightGreen => Some(92),
        Color::LightYellow => Some(93),
        Color::LightBlue => Some(94),
        Color::LightMagenta => Some(95),
        Color::LightCyan => Some(96),
        Color::White => Some(97),
        _ => None,
    }
}

fn basic_bg_code(c: Color) -> Option<u8> {
    basic_fg_code(c).map(|fg| fg + 10)
}
