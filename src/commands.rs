use anyhow::Result;
use chrono::Timelike as _;
use matrix_sdk::ruma::OwnedUserId;
use mxbot_common::clock::Tz;
use mxbot_common::{
    command::{Commands, Spec},
    format::Text,
    matrix_sdk,
};
use tracing::error;

use crate::{
    config::{QuestionSource, ScheduleConfig},
    fetcher,
    state::ScheduledOnce,
    triviaqa, BotContext,
};

/// The commands, flat (`!scores`, `!startquiz` …), ASCII letters in any case; a reply's quoted
/// fallback at the top makes a message no command. `!a` to `!d` answer the open question. The
/// help is written by hand ([`help_text`]); the table reads and says who may run what.
pub const COMMANDS: Commands = Commands::flat(&[
    Spec::new("startquiz", "", "").admin(),
    Spec::new("schedulequiz", "", "").admin(),
    Spec::new("cancelquiz", "", "").admin(),
    Spec::new("resetstats", "", "").admin(),
    Spec::new("triviaqa", "", "").admin(),
    Spec::new("prefetch", "", "").admin(),
    Spec::new("scores", "", "").aliases(&["leaderboard"]),
    Spec::new("mystats", "", ""),
    Spec::new("categories", "", ""),
    Spec::new("catconfig", "", ""),
    Spec::new("gameinfo", "", ""),
    Spec::new("fastest", "", ""),
    Spec::new("help", "", ""),
    Spec::new("a", "", "").hidden(),
    Spec::new("b", "", "").hidden(),
    Spec::new("c", "", "").hidden(),
    Spec::new("d", "", "").hidden(),
])
.raw_body();

/// The answer to the command named `name` in [`COMMANDS`] (not `!a`–`!d`), with the words
/// after it (`rest`, trimmed): the bot's own markup, with what a person typed or a question
/// source said as text. Raw MXIDs in it become pills (the caller labels them).
pub async fn handle(
    ctx: &BotContext,
    sender: &OwnedUserId,
    name: &str,
    rest: &str,
) -> Result<Option<Text>> {
    match name {
        "triviaqa" => cmd_triviaqa(ctx, rest).await,
        "prefetch" => cmd_prefetch(ctx).await,
        _ => Ok(bot_reply(ctx, sender, name, rest).await?.map(bot_text)),
    }
}

/// A reply made only of the bot's words and values it formed (counts, times, raw MXIDs).
fn bot_text(reply: String) -> Text {
    Text::new().trusted_markup(reply)
}

async fn bot_reply(
    ctx: &BotContext,
    sender: &OwnedUserId,
    name: &str,
    rest: &str,
) -> Result<Option<String>> {
    match name {
        "startquiz" => cmd_startquiz(ctx, rest).await,
        "schedulequiz" => cmd_schedulequiz(ctx, rest).await,
        "cancelquiz" => cmd_cancelquiz(ctx, rest).await,
        "resetstats" => cmd_resetstats(ctx, rest).await,
        "scores" => cmd_scores(ctx).await,
        "mystats" => cmd_mystats(ctx, sender).await,
        "categories" => cmd_categories(ctx).await,
        "catconfig" => cmd_catconfig(ctx).await,
        "gameinfo" => cmd_gameinfo(ctx).await,
        "fastest" => cmd_fastest(ctx).await,
        "help" => Ok(Some(help_text())),
        _ => Ok(None),
    }
}

// ── !startquiz ────────────────────────────────────────────────────────────────

async fn cmd_startquiz(ctx: &BotContext, rest: &str) -> Result<Option<String>> {
    // `!startquiz triviaqa`: one round from one source, to test it.
    let source = match rest.split_whitespace().next() {
        Some(arg) => match QuestionSource::parse(arg) {
            Some(source) => Some(source),
            None => {
                return Ok(Some(
                    "💡 Usage: !startquiz [triviaqa|opentdb|mixed]".to_owned(),
                ))
            }
        },
        None => None,
    };

    if ctx.quiz_run_lock.try_lock().is_err() {
        return Ok(Some("⚠️ A quiz is already in progress!".to_owned()));
    }

    let ctx2 = ctx.clone();
    let client = ctx.client.clone();
    tokio::spawn(async move {
        if let Err(e) = crate::quiz::start_quiz(ctx2, client, true, None, source).await {
            error!("Manual quiz error: {e}");
        }
    });

    let source = source.unwrap_or_else(|| ctx.settings.get().question_source);
    Ok(Some(format!(
        "🎯 Quiz starting · {} per question · questions: {}",
        format_duration(ctx.config.schedule.answer_timeout_secs),
        source.label(),
    )))
}

// ── !triviaqa ─────────────────────────────────────────────────────────────────
//
// Admin tools for the AI-prepared TriviaQA questions: stock overview, a
// preview of a ready question with its category/difficulty/answers, a manual
// classification run, and rejecting a bad question.

async fn cmd_triviaqa(ctx: &BotContext, rest: &str) -> Result<Option<Text>> {
    let args: Vec<&str> = rest.split_whitespace().collect();
    if args.first().map(|a| a.to_ascii_lowercase()).as_deref() == Some("sample") {
        return triviaqa_sample(ctx, &args).await;
    }
    Ok(cmd_triviaqa_admin(ctx, &args).await?.map(bot_text))
}

/// `!triviaqa sample [group]`: a ready question with its answers, as the source has them.
async fn triviaqa_sample(ctx: &BotContext, args: &[&str]) -> Result<Option<Text>> {
    let group = (args.len() > 1).then(|| args[1..].join(" "));
    let group = match group {
        Some(name) => match fetcher::CATEGORY_GROUPS
            .iter()
            .find(|(g, _)| fetcher::normalise(g) == fetcher::normalise(&name))
        {
            Some((g, _)) => Some(*g),
            None => {
                let text = Text::new()
                    .markup("🤔 Unknown category «")
                    .push(name)
                    .markup("».");
                return Ok(Some(text));
            }
        },
        None => None,
    };
    match triviaqa::preview(ctx, group).await? {
        None => Ok(Some(Text::new().markup(
            "⏳ No ready TriviaQA question yet.\n💡 Try !triviaqa classify.",
        ))),
        Some((id, q)) => {
            let mut text = Text::new()
                .push(format!(
                    "🔎 TriviaQA #{id} · {} · {}",
                    q.category, q.difficulty
                ))
                .line()
                .push(q.question.clone())
                .line()
                .push(format!("✅ {}", q.correct_answer));
            for a in &q.incorrect_answers {
                text = text.line().push(format!("❌ {a}"));
            }
            Ok(Some(
                text.line().push(format!("👎 Bad? !triviaqa reject {id}")),
            ))
        }
    }
}

async fn cmd_triviaqa_admin(ctx: &BotContext, args: &[&str]) -> Result<Option<String>> {
    let usage = "💡 Usage: !triviaqa [status] | sample [group] | classify [n] | reject <id>";
    match args.first().map(|a| a.to_ascii_lowercase()).as_deref() {
        None | Some("status") => {
            let stats = ctx.db.triviaqa_stats(triviaqa::GENERATION_VERSION).await?;
            let settings = ctx.settings.get();
            let mut lines = vec![
                "🤖 **TriviaQA**".to_owned(),
                format!(
                    "📚 Source: {}\n🔀 TriviaQA share in mixed: {:.0}%",
                    settings.question_source.label(),
                    settings.triviaqa_share * 100.0
                ),
                format!(
                    "🗃️ Pool: {} · ✅ ready: {} · 🗑️ unsuitable: {}\n🤖 Model: {}",
                    stats.total, stats.ready, stats.rejected, ctx.config.explainer.model
                ),
            ];
            if ctx.config.explainer.api_key.is_none() {
                lines.push("⚠️ No [explainer] api_key, so TriviaQA cannot be prepared.".to_owned());
            }
            let mut groups: Vec<(String, [i64; 3])> = Vec::new();
            for (group, difficulty, n) in &stats.by_group {
                let idx = match difficulty.as_str() {
                    "easy" => 0,
                    "medium" => 1,
                    _ => 2,
                };
                match groups.iter_mut().find(|(g, _)| g == group) {
                    Some((_, counts)) => counts[idx] += n,
                    None => {
                        let mut counts = [0; 3];
                        counts[idx] = *n;
                        groups.push((group.clone(), counts));
                    }
                }
            }
            if !groups.is_empty() {
                lines.push(String::new());
                lines.push("📂 Ready per category (🟢 easy · 🟡 medium · 🔴 hard):".to_owned());
                for (group, [e, m, h]) in groups {
                    lines.push(format!("{group}: 🟢{e} 🟡{m} 🔴{h}"));
                }
            }
            lines.push(String::new());
            lines.push(
                "🔀 Switch: !admin set question_source triviaqa|opentdb|mixed\n🧪 Test one round: !startquiz triviaqa"
                    .to_owned(),
            );
            Ok(Some(lines.join("\n")))
        }
        Some("classify") => {
            let n: usize = args
                .get(1)
                .and_then(|n| n.parse().ok())
                .unwrap_or(triviaqa::BATCH_SIZE)
                .clamp(1, 100);
            triviaqa::ensure_ingested(ctx.clone()).await;
            let mut total = triviaqa::BatchOutcome::default();
            for _ in 0..n.div_ceil(triviaqa::BATCH_SIZE) {
                let Some(outcome) = triviaqa::classify_batch(ctx).await else {
                    return Ok(Some(
                        "❌ The LLM is not reachable.\n🔧 Check [explainer] api_key/model and the logs."
                            .to_owned(),
                    ));
                };
                total.ready += outcome.ready;
                total.rejected += outcome.rejected;
                total.failed += outcome.failed;
            }
            Ok(Some(format!(
                "✅ Classified: {} ready · {} rejected as unsuitable · {} to retry",
                total.ready, total.rejected, total.failed
            )))
        }
        Some("reject") => {
            let Some(id) = args.get(1).and_then(|id| id.parse::<i64>().ok()) else {
                return Ok(Some(usage.to_owned()));
            };
            if ctx
                .db
                .reject_triviaqa(id, triviaqa::GENERATION_VERSION, "rejected by admin")
                .await?
            {
                Ok(Some(format!("🗑️ TriviaQA #{id} will not be asked.")))
            } else {
                Ok(Some(format!("🔍 TriviaQA #{id} not found.")))
            }
        }
        Some(_) => Ok(Some(usage.to_owned())),
    }
}

// ── !prefetch ─────────────────────────────────────────────────────────────────

async fn cmd_prefetch(ctx: &BotContext) -> Result<Option<Text>> {
    let cached_before = ctx.state.read(|s| s.cached_questions.len());
    match fetcher::prefetch(ctx).await {
        Ok(n) => {
            let total = ctx.state.read(|s| s.cached_questions.len());
            Ok(Some(bot_text(format!(
                "✅ Fetched {n} questions from OpenTDB.\n🗃️ Cache: {cached_before} → {total}."
            ))))
        }
        Err(e) => Ok(Some(
            Text::new()
                .markup("❌ Prefetch failed: ")
                .push(e.to_string()),
        )),
    }
}

// ── !resetstats ───────────────────────────────────────────────────────────────

async fn cmd_resetstats(ctx: &BotContext, rest: &str) -> Result<Option<String>> {
    let confirmed = rest.split_whitespace().next().unwrap_or("") == "confirm";
    if !confirmed {
        return Ok(Some(
            "⚠️ Deletes ALL history: rounds, questions, answers, scores.\n\
             Confirm: !resetstats confirm"
                .to_owned(),
        ));
    }

    match ctx.db.reset_stats().await {
        Ok(()) => Ok(Some(
            "✅ Stats reset · leaderboard and history wiped.".to_owned(),
        )),
        Err(e) => {
            error!("reset_stats failed: {e}");
            Ok(Some("❌ Reset failed. Check the logs.".to_owned()))
        }
    }
}

// ── !scores / !leaderboard ────────────────────────────────────────────────────

async fn cmd_scores(ctx: &BotContext) -> Result<Option<String>> {
    let board = match ctx.db.leaderboard().await {
        Ok(b) => b,
        Err(e) => {
            error!("DB leaderboard error: {e}");
            return Ok(Some(
                "❌ Could not read leaderboard from database.".to_owned(),
            ));
        }
    };
    if board.is_empty() {
        return Ok(Some("🤷 No scores yet.".to_owned()));
    }
    let question_count = ctx.db.question_count().await.unwrap_or(0);
    Ok(Some(crate::leaderboard::leaderboard_text(
        "All-time",
        question_count,
        &board,
    )))
}

// ── !mystats ──────────────────────────────────────────────────────────────────

async fn cmd_mystats(ctx: &BotContext, sender: &OwnedUserId) -> Result<Option<String>> {
    let user = sender.as_str();

    let stats = match ctx.db.user_stats(user).await {
        Err(e) => {
            error!("DB user_stats error: {e}");
            return Ok(Some("❌ Could not read stats from database.".to_owned()));
        }
        Ok(None) => {
            return Ok(Some(
                "🤷 You haven't answered any quiz questions yet.".to_owned(),
            ))
        }
        Ok(Some(s)) => s,
    };

    let pct = if stats.total_questions > 0 {
        stats.total_correct * 100 / stats.total_questions
    } else {
        0
    };

    // Leaderboard rank + Wilson score.
    let board = ctx.db.leaderboard().await.unwrap_or_default();
    let me = board.iter().find(|e| e.user_id == user);
    let wilson = me.map(|e| e.wilson_score).unwrap_or(0.0);
    let ranks = crate::leaderboard::shared_ranks(&board, crate::leaderboard::entries_tied);
    let rank_str = board
        .iter()
        .position(|x| x.user_id == user)
        .map(|i| {
            let rank = ranks[i];
            let tied = ranks.iter().filter(|&&r| r == rank).count() > 1;
            format!(
                " · rank #{rank}{} of {}",
                if tied { " (tied)" } else { "" },
                board.len()
            )
        })
        .unwrap_or_default();

    // Header line.
    let mut lines = vec![format!("📊 **Your Stats**{rank_str}",)];
    lines.push(format!(
        "{}/{} ({}%) · ⭐{:.0}% · {} rounds",
        stats.total_correct,
        stats.total_questions,
        pct,
        wilson * 100.0,
        stats.rounds_played,
    ));

    // Speed.
    let speed_board = ctx.db.speed_leaderboard().await.unwrap_or_default();
    if let Ok(Some((avg_secs, _))) = ctx.db.user_speed(user).await {
        let speed_rank = speed_board
            .iter()
            .position(|e| e.user_id == user)
            .map(|i| i + 1);
        let rank_part = speed_rank
            .map(|r| format!(" · rank #{r} of {}", speed_board.len()))
            .unwrap_or_default();
        lines.push(format!("⚡ avg speed: {avg_secs:.1}s{rank_part}"));
    }

    // Per-category breakdown with colour dots (≥ 2 answers per category).
    let cat_stats = ctx.db.user_category_stats(user).await.unwrap_or_default();
    if !cat_stats.is_empty() {
        lines.push(String::new());
        lines.push("📚 Categories:".to_owned());
        for c in &cat_stats {
            let cat_pct = c.correct * 100 / c.answered;
            let dot = if cat_pct >= 70 {
                "🟢"
            } else if cat_pct >= 50 {
                "🟡"
            } else {
                "🔴"
            };
            lines.push(format!(
                "{dot} {} · {}/{} ({}%)",
                c.category, c.correct, c.answered, cat_pct
            ));
        }
    }

    Ok(Some(lines.join("\n")))
}

// ── !categories ───────────────────────────────────────────────────────────────

async fn cmd_categories(ctx: &BotContext) -> Result<Option<String>> {
    let stats = match ctx.db.category_stats().await {
        Ok(s) => s,
        Err(e) => {
            error!("category_stats: {e}");
            return Ok(Some(
                "❌ Could not read category stats from database.".to_owned(),
            ));
        }
    };
    if stats.is_empty() {
        return Ok(Some("🤷 No questions asked yet.".to_owned()));
    }

    let total_q: i64 = stats.iter().map(|s| s.questions_asked).sum();
    let max_asked = stats.iter().map(|s| s.questions_asked).max().unwrap_or(1);

    let mut lines = vec![
        format!("📊 **Category Groups** · {} Qs asked", total_q),
        String::new(),
    ];

    const BAR_W: usize = 10;
    for s in &stats {
        let filled = (s.questions_asked * BAR_W as i64 / max_asked) as usize;
        let bar = format!("{}{}", "█".repeat(filled), "░".repeat(BAR_W - filled));
        let pct = if s.total_answers > 0 {
            s.correct_answers * 100 / s.total_answers
        } else {
            0
        };
        lines.push(format!(
            "{bar}  {:>2}q  {:>3}% ✓  {}",
            s.questions_asked, pct, s.category,
        ));
    }

    Ok(Some(lines.join("\n")))
}

// ── !catconfig ────────────────────────────────────────────────────────────────

async fn cmd_catconfig(ctx: &BotContext) -> Result<Option<String>> {
    let excluded = &ctx.config.trivia.excluded_categories;
    let excluded_norm: Vec<String> = excluded.iter().map(|s| fetcher::normalise(s)).collect();

    let all_groups = fetcher::CATEGORY_GROUPS;
    let all_excluded = excluded_norm.len() == all_groups.len(); // fallback guard

    let mut lines = vec!["📚 **Categories**".to_owned(), String::new()];

    for (name, _) in all_groups {
        let is_excluded = !all_excluded && excluded_norm.contains(&fetcher::normalise(name));
        if is_excluded {
            lines.push(format!("✗ ~~{name}~~"));
        } else {
            lines.push(format!("✓ {name}"));
        }
    }

    if !excluded.is_empty() {
        if all_excluded {
            lines.push(String::new());
            lines.push("⚠️ All groups excluded · using all categories.".to_owned());
        } else {
            let active_count = all_groups.len()
                - excluded_norm
                    .iter()
                    .filter(|e| all_groups.iter().any(|(n, _)| &fetcher::normalise(n) == *e))
                    .count();
            lines.push(String::new());
            lines.push(format!("{active_count}/{} active.", all_groups.len()));
        }
    } else {
        lines.push(String::new());
        lines.push(format!(
            "✅ All {}/{} active.",
            all_groups.len(),
            all_groups.len()
        ));
    }

    Ok(Some(lines.join("\n")))
}

// ── !gameinfo ─────────────────────────────────────────────────────────────────

async fn cmd_gameinfo(ctx: &BotContext) -> Result<Option<String>> {
    let s = &ctx.config.schedule;

    let times_str = if s.quiz_times.is_empty() {
        "not scheduled".to_owned()
    } else {
        s.quiz_times
            .iter()
            .map(|t| t.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };

    let mut lines = vec![
        "🧠 **Quiz Bot**".to_owned(),
        String::new(),
        format!("🕐 Daily at {} · {}", times_str, ctx.zone),
    ];

    if !s.reminder_before_secs.is_empty() {
        let parts: Vec<String> = s
            .reminder_before_secs
            .iter()
            .map(|&secs| format_duration(secs))
            .collect();
        lines.push(format!("⏰ Reminders: {} before", parts.join(", ")));
    }

    lines.push(format!(
        "❓ {} questions · {} each",
        s.questions_per_round,
        format_duration(s.answer_timeout_secs),
    ));

    let settings = ctx.settings.get();
    lines.push(match settings.question_source {
        QuestionSource::Opentdb => "📚 Questions: Open Trivia DB".to_owned(),
        QuestionSource::Triviaqa => "📚 Questions: TriviaQA (AI-prepared answers)".to_owned(),
        QuestionSource::Mixed => format!(
            "📚 Questions: Open Trivia DB + {:.0}% TriviaQA (AI-prepared answers)",
            settings.triviaqa_share * 100.0
        ),
    });

    match ctx.config.trivia.category {
        Some(id) => lines.push(format!("🗂️ Fixed category (OpenTDB id {id})")),
        None => {
            let excluded = &ctx.config.trivia.excluded_categories;
            if excluded.is_empty() {
                lines.push("🗂️ All categories · balanced".to_owned());
            } else {
                lines.push(format!("🗂️ Balanced · excluding: {}", excluded.join(", ")));
            }
            lines.push(format!(
                "🔀 Avoiding the last {} category groups",
                ctx.config.trivia.recent_category_window
            ));
        }
    }

    if let Some(d) = &ctx.config.trivia.difficulty {
        lines.push(format!("🎯 Difficulty: {d}"));
    }

    lines.push(String::new());
    lines.push("👆 Answer: 🇦 🇧 🇨 🇩 or type !a !b !c !d".to_owned());
    lines.push("🔄 You can change it until the timer ends.".to_owned());

    Ok(Some(lines.join("\n")))
}

/// Human-readable duration (e.g. "1h 30m", "45m", "30s").
fn format_duration(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    match (h, m, s) {
        (h, 0, 0) if h > 0 => format!("{h}h"),
        (0, m, 0) if m > 0 => format!("{m}m"),
        (0, 0, s) => format!("{s}s"),
        (h, m, 0) => format!("{h}h {m}m"),
        (0, m, s) => format!("{m}m {s}s"),
        (h, m, s) => format!("{h}h {m}m {s}s"),
    }
}

// ── !fastest ──────────────────────────────────────────────────────────────────

async fn cmd_fastest(ctx: &BotContext) -> Result<Option<String>> {
    let board = match ctx.db.speed_leaderboard().await {
        Ok(b) => b,
        Err(e) => {
            error!("speed_leaderboard: {e}");
            return Ok(Some(
                "❌ Could not read speed stats from database.".to_owned(),
            ));
        }
    };

    let near = ctx.db.speed_near_threshold().await.unwrap_or_default();

    if board.is_empty() && near.is_empty() {
        return Ok(Some(
            "⏳ Not enough data yet.\nEach player needs 3 correct answers.".to_owned(),
        ));
    }

    let mut lines = vec![
        "⚡ **Speed** · correct answers · min. 3 samples".to_owned(),
        String::new(),
    ];

    if board.is_empty() {
        lines.push("🤷 No one has 3 correct answers yet.".to_owned());
    } else {
        for (i, e) in board.iter().enumerate() {
            let medal = match i {
                0 => "🥇",
                1 => "🥈",
                2 => "🥉",
                _ => "  ",
            };
            lines.push(format!(
                "{medal} {} · {:.1}s avg · {} correct",
                e.user_id, e.avg_secs, e.sample_count,
            ));
        }
    }

    if !near.is_empty() {
        lines.push(String::new());
        lines.push("🔜 Almost there:".to_owned());
        for e in &near {
            let needed = 3 - e.correct_count;
            lines.push(format!(
                "  {} · {} more correct answer{} needed",
                e.user_id,
                needed,
                if needed == 1 { "" } else { "s" },
            ));
        }
    }

    Ok(Some(lines.join("\n")))
}

// ── !schedulequiz ─────────────────────────────────────────────────────────────

async fn cmd_schedulequiz(ctx: &BotContext, rest: &str) -> Result<Option<String>> {
    // All tokens after the command name, stripping any surrounding quotes.
    let time_arg = rest.trim_matches(|c| c == '"' || c == '\'');

    if time_arg.is_empty() {
        // Show pending one-time quizzes.
        let entries = ctx.state.read(|s| s.scheduled_once.clone());
        if entries.is_empty() {
            return Ok(Some(
                "No quizzes scheduled.\n\
                 Usage: !schedulequiz HH:MM"
                    .to_owned(),
            ));
        }
        let mut lines = vec!["📅 Pending quizzes:".to_owned()];
        for e in &entries {
            lines.push(format!("• {} on {}", e.quiz_time, e.date));
        }
        return Ok(Some(lines.join("\n")));
    }

    let (qh, qm) = match ScheduleConfig::parse_quiz_time(time_arg) {
        Some(t) => t,
        None => return Ok(Some(format!("❌ Invalid: \"{time_arg}\" · use HH:MM"))),
    };

    let tz: Tz = ctx.zone.tz();
    let local_now = chrono::Utc::now().with_timezone(&tz);
    let offset = ctx
        .config
        .schedule
        .reminder_before_secs
        .iter()
        .copied()
        .max()
        .unwrap_or(0) as i64;

    let quiz_secs = (qh * 3600 + qm * 60) as i64;
    let fire_secs = (quiz_secs - offset).rem_euclid(86400);
    let now_secs = (local_now.hour() * 3600 + local_now.minute() * 60 + local_now.second()) as i64;

    // If the fire moment has already passed today, schedule for tomorrow.
    let date = if now_secs >= fire_secs {
        local_now.date_naive() + chrono::Duration::days(1)
    } else {
        local_now.date_naive()
    };

    let quiz_time = format!("{qh:02}:{qm:02}");
    let entry = ScheduledOnce {
        quiz_time: quiz_time.clone(),
        date,
    };

    let added = ctx
        .state
        .change(|state| {
            if state
                .scheduled_once
                .iter()
                .any(|e| e.quiz_time == quiz_time && e.date == date)
            {
                return false;
            }
            state.scheduled_once.push(entry);
            true
        })
        .await?;
    if !added {
        return Ok(Some(format!(
            "⚠️ A quiz at {quiz_time} on {date} is already scheduled."
        )));
    }

    let day_str = if date == local_now.date_naive() {
        "today".to_owned()
    } else {
        "tomorrow".to_owned()
    };
    let fire_hour = (fire_secs / 3600) as u32;
    let fire_min = ((fire_secs % 3600) / 60) as u32;

    if offset > 0 {
        Ok(Some(format!(
            "✅ Quiz {day_str} at {quiz_time} · reminder {fire_hour:02}:{fire_min:02}\n\
             Cancel: !cancelquiz {quiz_time}"
        )))
    } else {
        Ok(Some(format!(
            "✅ Quiz {day_str} at {quiz_time}\n\
             Cancel: !cancelquiz {quiz_time}"
        )))
    }
}

// ── !cancelquiz ───────────────────────────────────────────────────────────────

async fn cmd_cancelquiz(ctx: &BotContext, rest: &str) -> Result<Option<String>> {
    let time_arg = rest.trim_matches(|c| c == '"' || c == '\'');

    if time_arg.is_empty() {
        return Ok(Some(
            "Usage: !cancelquiz HH:MM\n\
             Pending: !schedulequiz"
                .to_owned(),
        ));
    }

    let (qh, qm) = match ScheduleConfig::parse_quiz_time(time_arg) {
        Some(t) => t,
        None => return Ok(Some(format!("❌ Invalid: \"{time_arg}\" · use HH:MM"))),
    };

    let quiz_time = format!("{qh:02}:{qm:02}");

    let removed = ctx
        .state
        .change(|state| {
            let before = state.scheduled_once.len();
            state.scheduled_once.retain(|e| e.quiz_time != quiz_time);
            before - state.scheduled_once.len()
        })
        .await?;

    if removed == 0 {
        Ok(Some(format!("⚠️ No quiz scheduled for {quiz_time}.")))
    } else {
        Ok(Some(format!("✅ Cancelled quiz at {quiz_time}.")))
    }
}

// ── !help ─────────────────────────────────────────────────────────────────────

fn help_text() -> String {
    "🧠 **Quiz Bot**

🏆 !scores · ranking
📊 !mystats · your stats and rank
🗓️ !gameinfo · schedule and format
📚 !categories · category groups
🗂️ !catconfig · active groups
⚡ !fastest · speed ranking
❔ !help · this message

🛠️ **Admin**
▶️ !startquiz [triviaqa|opentdb|mixed]
🤖 !triviaqa · status, sample, classify, reject
🔀 !admin set question_source …
⏰ !schedulequiz HH:MM · schedule once
📅 !schedulequiz · list pending
🚫 !cancelquiz HH:MM · cancel
📥 !prefetch · fetch questions ahead
🧹 !resetstats confirm · wipe history

👆 Answer: 🇦 🇧 🇨 🇩 or type !a !b !c !d
🔄 You can change it until the timer ends."
        .to_owned()
}
