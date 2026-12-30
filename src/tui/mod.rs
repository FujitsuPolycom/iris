pub mod model;
pub mod render;

pub use model::*;
pub use render::*;

use std::io::{self, Write as _};
use std::time::Duration;

use crossterm::cursor::{Hide, Show};
use crossterm::event::{self, Event};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;

use crate::metrics::HttpClient;

/// RAII guard guaranteeing raw mode and alternate screen are unconditionally restored.
struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        if let Err(e) = execute!(io::stdout(), EnterAlternateScreen, Hide) {
            let _ = disable_raw_mode();
            return Err(e);
        }
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), Show, LeaveAlternateScreen);
        let _ = disable_raw_mode();
    }
}

fn install_panic_restore_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = execute!(io::stdout(), Show, LeaveAlternateScreen);
        let _ = disable_raw_mode();
        prev(info);
    }));
}

async fn poll_urls_parallel(
    client: HttpClient,
    urls: Vec<String>,
    timeout: Duration,
) -> Vec<Result<StatusSnapshot, String>> {
    let mut handles = Vec::with_capacity(urls.len());
    for url in urls {
        let client = client.clone();
        handles.push(tokio::spawn(async move {
            fetch_status(&client, &url, timeout).await
        }));
    }
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        match h.await {
            Ok(res) => out.push(res),
            Err(e) => out.push(Err(format!("poll task error: {e}"))),
        }
    }
    out
}

/// Entry point for `iris top`.
pub async fn run_top(cfg: TopConfig) -> Result<(), Box<dyn std::error::Error>> {
    let raw_urls = if cfg.urls.is_empty() {
        vec![DEFAULT_TOP_URL.to_owned()]
    } else {
        cfg.urls
    };
    let mut specs = Vec::with_capacity(raw_urls.len());
    for raw in &raw_urls {
        specs.push(parse_target_spec(raw)?);
    }

    let interval_ms = clamp_interval_ms(cfg.interval_ms);
    let no_color = resolve_no_color(cfg.no_color);
    let timeout = Duration::from_secs(3);
    let client = build_http_client(timeout);
    let mut app = TopApp::new_multi(specs, interval_ms, no_color);
    let target_urls: Vec<String> = app.targets.iter().map(|t| t.url.clone()).collect();

    if cfg.once {
        app.once_mode = true;
        let results = poll_urls_parallel(client.clone(), target_urls, timeout).await;
        let mut any_ok = false;
        let mut first_err: Option<String> = None;
        for (i, res) in results.into_iter().enumerate() {
            match res {
                Ok(snap) => {
                    any_ok = true;
                    app.apply_snapshot_for(i, snap);
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(format!(
                            "failed to fetch {}/status: {err}",
                            app.targets[i].url
                        ));
                    }
                    app.apply_error_for(i, err);
                }
            }
        }
        if !any_ok {
            return Err(first_err
                .unwrap_or_else(|| "failed to fetch status from target".to_owned())
                .into());
        }

        let mut stdout = io::stdout().lock();
        let multi = app.targets.len() > 1;
        for idx in 0..app.targets.len() {
            app.select_target(idx);
            let extra_rows = app
                .snapshot
                .as_ref()
                .map(|s| s.backends.len().clamp(1, 10) as u16)
                .unwrap_or(2);
            let header_extra = u16::from(multi);
            let ideal_height = (20 + extra_rows + header_extra).clamp(23, 34);
            let (width, height) = match crossterm::terminal::size() {
                Ok((w, h)) if w >= 80 && h >= 24 => (w.min(160), h.min(ideal_height)),
                _ => (124, ideal_height),
            };
            let rendered = render_once_frame(&app, width, height);
            if idx > 0 {
                stdout.write_all(b"\n")?;
            }
            stdout.write_all(rendered.as_bytes())?;
        }
        stdout.flush()?;
        return Ok(());
    }

    install_panic_restore_hook();
    let _guard = TerminalGuard::enter()?;
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let mut ui_tick = tokio::time::interval(Duration::from_millis(33));
    ui_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // Kick off the initial poll asynchronously so an unreachable target never blocks input/exit.
    let mut inflight_poll: Option<tokio::task::JoinHandle<Vec<Result<StatusSnapshot, String>>>> =
        Some(tokio::spawn(poll_urls_parallel(
            client.clone(),
            target_urls.clone(),
            timeout,
        )));
    let mut next_poll_at = tokio::time::Instant::now() + Duration::from_millis(app.interval_ms);

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        terminal.draw(|f| draw(f, &app))?;

        tokio::select! {
            _ = &mut ctrl_c => {
                break;
            }
            res = async {
                match inflight_poll.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            } => {
                inflight_poll = None;
                if let Ok(results) = res {
                    for (i, r) in results.into_iter().enumerate() {
                        match r {
                            Ok(snap) => app.apply_snapshot_for(i, snap),
                            Err(err) => app.apply_error_for(i, err),
                        }
                    }
                }
                next_poll_at = tokio::time::Instant::now() + Duration::from_millis(app.interval_ms);
            }
            _ = tokio::time::sleep_until(next_poll_at), if !app.paused && inflight_poll.is_none() => {
                inflight_poll = Some(tokio::spawn(poll_urls_parallel(
                    client.clone(),
                    target_urls.clone(),
                    timeout,
                )));
            }
            _ = ui_tick.tick() => {
                let mut should_quit = false;
                while event::poll(Duration::ZERO)? {
                    match event::read()? {
                        Event::Key(key) => {
                            let prev_interval = app.interval_ms;
                            let was_paused = app.paused;
                            if app.handle_key(key) {
                                should_quit = true;
                                break;
                            }
                            if app.interval_ms != prev_interval || (was_paused && !app.paused) {
                                next_poll_at = tokio::time::Instant::now()
                                    + Duration::from_millis(app.interval_ms.min(50));
                            }
                        }
                        Event::Resize(_, _) => {}
                        _ => {}
                    }
                }
                if should_quit {
                    break;
                }
            }
        }
    }

    if let Some(handle) = inflight_poll {
        handle.abort();
    }
    Ok(())
}
