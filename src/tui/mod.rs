pub mod model;
pub mod render;

pub use model::*;
pub use render::*;

use std::io::{self, Write as _};
use std::sync::{Arc, Mutex};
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
    let count = urls.len();
    let mut set = tokio::task::JoinSet::new();
    for (idx, url) in urls.into_iter().enumerate() {
        let client = client.clone();
        set.spawn(async move { (idx, fetch_status(&client, &url, timeout).await) });
    }
    let mut out: Vec<Option<Result<StatusSnapshot, String>>> = vec![None; count];
    while let Some(res) = set.join_next().await {
        if let Ok((idx, outcome)) = res
            && let Some(slot) = out.get_mut(idx)
        {
            *slot = Some(outcome);
        }
    }
    out.into_iter()
        .map(|slot| slot.unwrap_or_else(|| Err("poll task error".to_owned())))
        .collect()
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
    let admin_token = cfg.admin_token;
    let timeout = Duration::from_secs(3);
    let client = build_http_client(timeout);
    let mut app = TopApp::new_multi(specs, interval_ms, no_color);
    app.theme = cfg.theme;
    app.activity_style = cfg.activity_style;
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
    type ActionTaskResult = (usize, String, bool, Result<BackendToggleResult, String>);
    let mut inflight_action: Option<tokio::task::JoinHandle<ActionTaskResult>> = None;
    let prefs_path = default_top_prefs_path();
    let mut persisted_prefs = prefs_path
        .as_deref()
        .map(load_saved_prefs_from_path)
        .unwrap_or_default();
    let prefs_save_lock = Arc::new(Mutex::new(()));
    let mut pending_prefs_save: Option<TopPrefs> = None;
    let mut inflight_prefs_save: Option<tokio::task::JoinHandle<Result<(), String>>> = None;
    let mut next_poll_at = tokio::time::Instant::now() + Duration::from_millis(app.interval_ms);

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        app.clear_expired_notice();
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
            res = async {
                match inflight_prefs_save.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            } => {
                inflight_prefs_save = None;
                if let Ok(Err(err)) = res {
                    app.set_notice(
                        NoticeKind::Warning,
                        format!("⚠ Active view updated (could not save prefs: {err})"),
                        Some(Duration::from_secs(5)),
                    );
                }
                if let (Some(next_prefs), Some(path)) =
                    (pending_prefs_save.take(), prefs_path.clone())
                {
                    let lock = Arc::clone(&prefs_save_lock);
                    inflight_prefs_save = Some(tokio::task::spawn_blocking(move || {
                        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                        save_prefs_to_path(&path, &next_prefs)
                    }));
                }
            }
            res = async {
                match inflight_action.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            } => {
                inflight_action = None;
                match res {
                    Ok((target_idx, backend_id, clear_prefix, outcome)) => {
                        let ok = outcome.is_ok();
                        app.apply_toggle_result(target_idx, &backend_id, clear_prefix, outcome);
                        if ok {
                            // Abort any pre-toggle in-flight poll so stale pre-toggle state
                            // cannot overwrite the toggle, and refresh immediately (even if paused).
                            if let Some(stale) = inflight_poll.take() {
                                stale.abort();
                            }
                            inflight_poll = Some(tokio::spawn(poll_urls_parallel(
                                client.clone(),
                                target_urls.clone(),
                                timeout,
                            )));
                        }
                    }
                    Err(e) => {
                        app.set_notice(
                            NoticeKind::Error,
                            format!("✗ action task failed: {e}"),
                            Some(Duration::from_secs(7)),
                        );
                    }
                }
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
                            let prev_theme = app.theme;
                            let prev_activity_style = app.activity_style;
                            match app.handle_key_action(key) {
                                TopAction::Quit => {
                                    should_quit = true;
                                    break;
                                }
                                TopAction::ToggleBackendDrain {
                                    target_idx,
                                    admin_url,
                                    backend_id,
                                    drain,
                                    clear_prefix,
                                } => {
                                    if inflight_action.is_some() {
                                        app.set_notice(
                                            NoticeKind::Info,
                                            "⏳ Waiting for previous action to finish...".to_owned(),
                                            Some(Duration::from_secs(2)),
                                        );
                                    } else {
                                        let verb = if drain { "Draining" } else { "Enabling" };
                                        app.set_notice(
                                            NoticeKind::Info,
                                            format!("⏳ {verb} {backend_id}..."),
                                            None,
                                        );
                                        let client_c = client.clone();
                                        let token_c = admin_token.clone();
                                        let bid_c = backend_id.clone();
                                        inflight_action = Some(tokio::spawn(async move {
                                            let res = post_backend_drain(
                                                &client_c,
                                                &admin_url,
                                                &bid_c,
                                                drain,
                                                clear_prefix,
                                                token_c.as_deref(),
                                                timeout,
                                            )
                                            .await;
                                            (target_idx, bid_c, clear_prefix, res)
                                        }));
                                    }
                                }
                                TopAction::None => {}
                            }
                            let theme_changed = app.theme != prev_theme;
                            let style_changed = app.activity_style != prev_activity_style;
                            if (theme_changed || style_changed)
                                && let Some(path) = prefs_path.clone()
                            {
                                if theme_changed {
                                    persisted_prefs.theme = Some(app.theme.label().to_owned());
                                }
                                if style_changed {
                                    persisted_prefs.activity_style =
                                        Some(app.activity_style.label().to_owned());
                                }
                                let next_prefs = persisted_prefs.clone();
                                if inflight_prefs_save.is_none() {
                                    let lock = Arc::clone(&prefs_save_lock);
                                    inflight_prefs_save = Some(tokio::task::spawn_blocking(move || {
                                        let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                                        save_prefs_to_path(&path, &next_prefs)
                                    }));
                                } else {
                                    pending_prefs_save = Some(next_prefs);
                                }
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
    if let Some(handle) = inflight_action {
        handle.abort();
    }
    let inflight_finished = match inflight_prefs_save {
        Some(handle) => tokio::time::timeout(Duration::from_millis(250), handle)
            .await
            .is_ok(),
        None => true,
    };
    if inflight_finished
        && let (Some(final_prefs), Some(path)) = (pending_prefs_save.take(), prefs_path)
    {
        let lock = Arc::clone(&prefs_save_lock);
        let flush = tokio::task::spawn_blocking(move || {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            save_prefs_to_path(&path, &final_prefs)
        });
        let _ = tokio::time::timeout(Duration::from_millis(250), flush).await;
    }
    Ok(())
}
