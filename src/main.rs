use std::{collections::HashSet, sync::Arc, time::Duration};
// for the tests (`use super::*`)
#[cfg(test)]
use std::path::PathBuf;

use anyhow::Result;
use mxbot_common::{
    dispatch::{Call, Command, Event, InboundBuilder, Lanes, Origin, Reaction, Rooms},
    format::Message,
    matrix_sdk::{
        ruma::{OwnedRoomId, OwnedUserId},
        Client,
    },
    persist::{IfDamaged, JsonFile},
    send::{self, SendKey},
    settings::Settings,
    supervise::supervise_ticking,
    Bot,
};
use tokio::sync::Mutex;
use tracing::{error, info};

mod commands;
mod config;
mod db;
mod explainer;
mod fetcher;
mod format;
mod groq;
mod interrupted;
mod leaderboard;
mod outgoing;
mod quiz;
mod scheduler;
mod state;
mod triviaqa;

#[cfg(test)]
mod inbound_tests;
#[cfg(test)]
mod scheduler_tests;
#[cfg(test)]
mod stored_db_tests;

use config::Config;
use state::State;

#[derive(Clone)]
pub struct BotContext {
    /// `store/state.json`; a file that does not parse stops the start.
    pub state: JsonFile<State>,
    pub config: Arc<Config>,
    pub admin_users: HashSet<OwnedUserId>,
    pub room_id: OwnedRoomId,
    pub active_quiz: Arc<Mutex<Option<quiz::ActiveQuiz>>>,
    pub quiz_run_lock: Arc<Mutex<()>>,
    /// The zone of the quiz times and the monthly board: `[schedule] timezone`, else `TZ`, else
    /// Europe/Berlin (`Zone::or_env`).
    pub zone: mxbot_common::clock::Zone,
    pub client: Client,
    pub db: Arc<db::Db>,
    /// Admin-switchable knobs (`!admin set question_source triviaqa`).
    pub settings: Settings<config::QuizSettings>,
}

/// Run one `!command` and build the reply, or `None` when there is nothing
/// to say. Command replies (leaderboards, speed stats, …) embed raw mxids
/// for any player they mention: resolve them to display names via the same
/// mention pipeline the round score uses.
async fn command_reply(
    ctx: &BotContext,
    sender: &OwnedUserId,
    name: &str,
    rest: &str,
) -> Option<Message> {
    match commands::handle(ctx, sender, name, rest).await {
        Ok(Some(reply)) => {
            let names = ctx.db.player_display_names().await.unwrap_or_default();
            // Name pills, but no notifications: someone asking for `!scores`
            // should not ping everyone on the board.
            Some(outgoing::command_reply(reply, &names))
        }
        Ok(None) => None,
        Err(e) => {
            error!("Command error: {e}");
            None
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    mxbot_common::health::check_if_asked();
    mxbot_common::logging::init("quiz_bot");

    let config: Config =
        mxbot_common::config::load_toml(&mxbot_common::config::config_path_from_args())?;
    let zone = mxbot_common::clock::Zone::or_env(config.schedule.timezone)?;
    info!("Quiz times in {zone}");
    let config = Arc::new(config);

    let store_path = mxbot_common::config::store_path_from_env();
    tokio::fs::create_dir_all(&store_path).await?;

    // ── Database (SQLite, lives in store dir) ────────────────────────────────
    let db = db::open(&store_path.join("quiz.db")).await?;
    let db = Arc::new(db);

    // ── State (operational, non-analytics data) ───────────────────────────────
    let state: JsonFile<State> =
        JsonFile::open(store_path.join("state.json"), IfDamaged::Fail).await?;
    let now = chrono::Utc::now();
    state
        .change(|st| {
            st.created_at.get_or_insert(now);
        })
        .await?;

    let room_id =
        mxbot_common::rooms::parse_room_id("[schedule] room_id", &config.schedule.room_id)?;

    let settings = Settings::load(
        store_path.join("settings.json"),
        config::QuizSettings::from_config(&config),
    )
    .await?;

    let bot = Bot::builder("quiz-bot", env!("CARGO_PKG_VERSION"))
        .store_path(&store_path)
        .settings(settings.store().clone())
        .admin_help(
            "🧠 !startquiz · !triviaqa · !schedulequiz\n\
             🚫 !cancelquiz · 📥 !prefetch · 🧹 !resetstats · 🗂️ !catconfig\n\
             \n\
             ⚙️ Settings:\n\
             question_source: mixed, opentdb or triviaqa\n\
             triviaqa_share: 0.0 to 1.0",
        )
        .start(&config.matrix, &config.security)
        .await?;
    let client = bot.client.clone();

    let ctx = BotContext {
        state,
        config: Arc::clone(&config),
        admin_users: bot.admins().clone(),
        room_id: room_id.clone(),
        active_quiz: Arc::new(Mutex::new(None)),
        quiz_run_lock: Arc::new(Mutex::new(())),
        zone,
        client: client.clone(),
        db,
        settings,
    };

    inbound(&bot, &ctx).start().await?;

    // ── Initial sync ──────────────────────────────────────────────────────────
    bot.initial_sync().await;
    info!("Initial sync complete");
    // before the scheduler: a round a restart cut off is ended first
    interrupted::close_interrupted_rounds(&ctx, &client).await;

    // Rounds up to 10 minutes apart, each a few LLM calls with retries (or
    // the one-time dataset download).
    supervise_ticking("question stock", Duration::from_secs(60 * 60), |alive| {
        triviaqa::keep_stocked(ctx.clone(), alive)
    });
    // A round every 20 seconds; the monthly leaderboard post retries for a
    // few minutes at most.
    supervise_ticking("quiz scheduler", Duration::from_secs(10 * 60), |alive| {
        scheduler::run(ctx, client.clone(), alive)
    });

    bot.run().await
}

/// What the bot receives (the admin console runs in the pipeline): commands
/// ([`commands::COMMANDS`]) and `!a`–`!d` answers in the quiz room, an admin's commands in their direct chat, and 🇦–🇩 on the
/// active question. Taps on the active question the sync left out (a gap) are read back from
/// the server; the evaluation still compares with the server's reactions (`reconcile_reactions`).
fn inbound(bot: &Bot, ctx: &BotContext) -> InboundBuilder {
    let (on_commands, reactions, tracked) = (ctx.clone(), ctx.clone(), ctx.clone());
    bot.inbound()
        .rooms(Rooms::only([ctx.room_id.clone()]))
        // from an admin's direct chat only their commands: a tap there answers nothing
        .console_commands_only()
        // a player's events in order; players do not wait for each other's answers from the
        // homeserver (a slow reply to one player's command, an admin's `!prefetch`)
        .lanes(Lanes::by(|event| {
            format!("{} {}", event.room.room_id(), event.sender)
        }))
        .recover_reactions(move |room: OwnedRoomId| {
            let ctx = tracked.clone();
            async move {
                if room != ctx.room_id {
                    return Vec::new();
                }
                let active = ctx.active_quiz.lock().await;
                active.iter().map(|quiz| quiz.event_id.clone()).collect()
            }
        })
        .commands(commands::COMMANDS)
        .on_command(move |event: Event, command: Command| {
            let ctx = on_commands.clone();
            async move { on_command(&ctx, &event, &command).await }
        })
        .on_reaction(move |event: Event, reaction: Reaction| {
            let ctx = reactions.clone();
            async move { on_reaction(&ctx, &event, &reaction).await }
        })
}

/// A command of [`commands::COMMANDS`]: an answer to the open question (`!a`–`!d`, nothing
/// after it), or a reply in the command's thread; an admin's in their direct chat privately.
async fn on_command(ctx: &BotContext, event: &Event, command: &Command) {
    let (name, rest) = match &command.call {
        Call::Run { spec, rest, .. } => (spec.name, rest.as_str()),
        Call::Refused(_) => ("", ""),
        Call::Unknown(_) => return,
    };
    let reply = match (&command.call, name) {
        (Call::Refused(_), _) => Some(outgoing::not_admin()),
        // the quiz answer shorthand, in the quiz room
        (_, "a" | "b" | "c" | "d") => {
            if event.console || !rest.is_empty() {
                return;
            }
            let choice_index = name.as_bytes()[0] - b'a';
            let user = event.sender.as_str().to_owned();
            let mut aq = ctx.active_quiz.lock().await;
            if let Some(quiz) = aq.as_mut().filter(|q| q.is_choice(choice_index)) {
                quiz.record_answer(user, choice_index, "text");
            }
            return;
        }
        _ => command_reply(ctx, &event.sender, name, rest).await,
    };
    let Some(reply) = reply else {
        return;
    };
    if event.console {
        // Admin commands sent privately are answered privately.
        send::post(&event.room, &reply, &SendKey::fresh())
            .await
            .ok();
    } else if let Some(ev) = event.message_event() {
        send::post(&event.room, &reply.answer_in_thread(&ev), &SendKey::fresh())
            .await
            .ok();
    }
}

async fn on_reaction(ctx: &BotContext, event: &Event, reaction: &Reaction) {
    let key = reaction.key.as_str();
    let choice_index = match key {
        "🇦" => 0u8,
        "🇧" => 1,
        "🇨" => 2,
        "🇩" => 3,
        // Not an answer reaction (e.g. 👍 on some other message). This is the
        // overwhelming majority of room reactions, so stays silent.
        _ => return,
    };

    let reacted_to = reaction.target.clone();
    let sender = event.sender.as_str().to_owned();
    let received_at = event.sent_at.get();

    // From here on, a real answer-shaped reaction was received. Every outcome
    // is logged so a lost answer can be traced.
    let mut aq = ctx.active_quiz.lock().await;
    let result = quiz::apply_reaction(&mut aq, &reacted_to, sender.clone(), choice_index);
    if event.origin == Origin::Recovered && matches!(result, quiz::ReactionResult::Accepted(_)) {
        // Read back after a gap: as the evaluation's comparison with the server records it,
        // at the time the server has, not when it was read back.
        if let Some(answer) = aq.as_mut().and_then(|quiz| quiz.answers.get_mut(&sender)) {
            answer.source = "reconciled";
            if let Some(at) =
                chrono::DateTime::from_timestamp_millis(i64::from(event.sent_at.get()))
            {
                answer.submitted_at = at;
            }
        }
    }
    let reaction_event_id = &event.event_id;
    match result {
        quiz::ReactionResult::Accepted(quiz::AnswerOutcome::New) => info!(
            %reaction_event_id,
            %reacted_to,
            %sender,
            key,
            %received_at,
            "Reaction accepted"
        ),
        quiz::ReactionResult::Accepted(quiz::AnswerOutcome::Replaced { previous }) => info!(
            %reaction_event_id,
            %reacted_to,
            %sender,
            key,
            %received_at,
            previous_choice = previous,
            "Reaction accepted: replaced previous answer"
        ),
        quiz::ReactionResult::Accepted(quiz::AnswerOutcome::Unchanged) => info!(
            %reaction_event_id,
            %reacted_to,
            %sender,
            key,
            "Reaction ignored: duplicate of the sender's existing answer"
        ),
        quiz::ReactionResult::WrongQuestion => info!(
            %reaction_event_id,
            %reacted_to,
            %sender,
            key,
            "Reaction ignored: targets a different (stale) question"
        ),
        quiz::ReactionResult::NoActiveQuestion => info!(
            %reaction_event_id,
            %reacted_to,
            %sender,
            key,
            "Reaction ignored: no quiz question is currently active"
        ),
        quiz::ReactionResult::NotAChoice => info!(
            %reaction_event_id,
            %reacted_to,
            %sender,
            key,
            "Reaction ignored: the question has no such answer"
        ),
    }
}
