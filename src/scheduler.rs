//! When the quizzes start and the monthly leaderboard goes out, on `mxbot_common::schedule`:
//! a job per daily quiz time, whose slot is the first reminder (the largest
//! `reminder_before_secs` before the quiz), recorded in `state.json`'s `last_quiz_dates`
//! ("HH:MM" of the quiz → date of the first reminder) before the round starts; the one-time
//! quizzes of `!schedulequiz` (`scheduled_once`) as a book; and the leaderboard of the month
//! before, from 01:00 on the first (quizzes crossing midnight end first), recorded in the
//! database's claim. A quiz may start up to five minutes late (a restart); a daily one that
//! finds a quiz running waits within that time, a one-time one is dropped.

use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use chrono::{DateTime, NaiveTime, TimeDelta, Utc};
use matrix_sdk::Client;
use mxbot_common::{
    clock::Tz,
    config::TimeOfDay,
    matrix_sdk,
    schedule::{self, Book, Delivery, Job, Ledger, Once, Outcome, Rounds, Rule, Runner, Slot},
    supervise::Alive,
};
use tracing::{error, info, warn};

use crate::{config::ScheduleConfig, state::ScheduledOnce, BotContext};

/// A round every 20 seconds at least: a quiz `!schedulequiz` adds for the next minutes is seen
/// in time.
const ROUND: Duration = Duration::from_secs(20);

/// How late a quiz may still start (a restart): five minutes, the end not included.
const CATCH_UP: Duration = Duration::from_nanos(5 * 60 * 1_000_000_000 - 1);

/// How long the month's leaderboard is caught up: until the next month's.
const MONTH: Duration = Duration::from_secs(31 * 24 * 60 * 60);

/// A round the scheduler starts.
pub(crate) enum Game {
    /// The daily quiz of this slot ("HH:MM").
    Slot(String),
    /// A one-time quiz (`!schedulequiz`).
    Once,
}

/// How the scheduler starts a round: [`Spawn`] in the bot, a recorder in tests.
pub(crate) trait Start {
    fn start(&mut self, game: Game) -> impl Future<Output = ()>;
}

/// Starts the round as a task of its own.
pub(crate) struct Spawn {
    pub(crate) ctx: BotContext,
    pub(crate) client: Client,
}

impl Start for Spawn {
    async fn start(&mut self, game: Game) {
        let (ctx, client) = (self.ctx.clone(), self.client.clone());
        match game {
            Game::Slot(slot) => tokio::spawn(async move {
                if let Err(e) = crate::quiz::start_quiz(ctx, client, false, Some(slot), None).await
                {
                    error!("Quiz error: {e}");
                }
            }),
            // skip_reminder = false → full reminder flow; slot_key = None → no last_quiz_dates entry.
            Game::Once => tokio::spawn(async move {
                if let Err(e) = crate::quiz::start_quiz(ctx, client, false, None, None).await {
                    error!("One-time quiz error: {e}");
                }
            }),
        };
    }
}

/// The scheduler of the daily and the one-time quizzes and the monthly leaderboard.
pub(crate) struct Scheduler<S> {
    ctx: BotContext,
    client: Client,
    start: S,
    /// Per daily quiz: its "HH:MM", the seconds its first reminder is after the minute of its
    /// slot (a reminder of whole minutes: none), and its runner.
    daily: Vec<(String, u64, Runner)>,
    once: Once,
    monthly: Runner,
    /// A round was started in this round of the scheduler: a second waits or is dropped.
    started: Arc<AtomicBool>,
    alive: Option<Alive>,
}

impl<S: Start> Scheduler<S> {
    #[cfg(test)]
    pub(crate) fn new(ctx: BotContext, client: Client, start: S) -> Self {
        Self::build(ctx, client, start, None)
    }

    /// [`Self::new`] reporting to `alive`, as [`run`] builds it.
    #[cfg(test)]
    pub(crate) fn reporting(ctx: BotContext, client: Client, start: S, alive: Alive) -> Self {
        Self::build(ctx, client, start, Some(alive))
    }

    fn build(ctx: BotContext, client: Client, start: S, alive: Option<Alive>) -> Self {
        let started = Arc::new(AtomicBool::new(false));
        let zone = ctx.zone;
        let reminder = max_reminder(&ctx);
        let daily = ctx
            .config
            .schedule
            .quiz_times
            .iter()
            .map(|quiz| {
                let (fire, seconds) = first_reminder(*quiz, reminder);
                let job = Job::new(
                    format!("quiz {quiz}"),
                    zone,
                    Delivery::AtMostOnce,
                    CATCH_UP,
                    move || Some(Rule::daily(fire)),
                )
                .entry(quiz.to_string())
                .wait_while(busy(&ctx, &started), ROUND)
                .max_sleep(ROUND);
                let runner = Runner::new(job);
                let runner = match &alive {
                    Some(alive) => runner.report_to(alive.clone()),
                    None => runner,
                };
                (quiz.to_string(), seconds, runner)
            })
            .collect();
        let once = Once::new("one-time quizzes", CATCH_UP);
        let once = match &alive {
            Some(alive) => once.report_to(alive.clone()),
            None => once,
        };
        // A failed post is only logged, as before: it does not count against the quizzes.
        let monthly = Runner::new(
            Job::new(
                "monthly leaderboard",
                zone,
                Delivery::AtLeastOnce,
                MONTH,
                || {
                    Some(Rule::Monthly {
                        day: 1,
                        at: TimeOfDay::new(1, 0),
                    })
                },
            )
            .max_sleep(ROUND),
        );
        Self {
            ctx,
            client,
            start,
            daily,
            once,
            monthly,
            started,
            alive,
        }
    }
}

impl<S: Start> Rounds for Scheduler<S> {
    async fn round(&mut self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.started.store(false, Ordering::SeqCst);
        let ledger = Fired(self.ctx.clone());
        let mut wakes = Vec::new();
        for (quiz, seconds, runner) in &mut self.daily {
            let started = &self.started;
            let mut due = None;
            let mut work = |_slot: Slot| {
                info!("Scheduled quiz firing for slot {quiz}");
                started.store(true, Ordering::SeqCst);
                due = Some(Game::Slot(quiz.clone()));
                async { Outcome::Done }
            };
            wakes.push(runner.round(&ledger, now, &mut work).await);
            // Recorded before it starts (the ledger, in the round): a restart never runs it twice.
            if let Some(game) = due {
                if *seconds > 0 {
                    // a reminder that is not whole minutes: its second, as before
                    tokio::time::sleep(Duration::from_secs(*seconds)).await;
                }
                self.start.start(game).await;
            }
        }

        let book = OneTime {
            ctx: self.ctx.clone(),
        };
        let is_busy = busy(&self.ctx, &self.started);
        let started = &self.started;
        let mut due = Vec::new();
        let mut work = |entry: ScheduledOnce| {
            let go = !is_busy();
            if go {
                info!("One-time quiz firing for {}", entry.quiz_time);
                started.store(true, Ordering::SeqCst);
                due.push(Game::Once);
            } else {
                warn!(
                    "One-time quiz at {} would fire now but a quiz is already running: dropped",
                    entry.quiz_time,
                );
            }
            async move {
                if go {
                    Outcome::Done
                } else {
                    Outcome::Skipped
                }
            }
        };
        wakes.push(self.once.round(&book, now, &mut work).await);
        // Taken off the book before it starts: a restart never runs it twice.
        for game in due {
            self.start.start(game).await;
        }

        let boards = Boards(self.ctx.clone());
        let (ctx, client) = (&self.ctx, &self.client);
        let mut work = |slot: Slot| post_previous_month(ctx, client, slot);
        wakes.push(self.monthly.round(&boards, now, &mut work).await);

        if let Some(alive) = &self.alive {
            let due = schedule::earliest(self.daily.iter().map(|(_, _, r)| r.due()));
            alive.next_due(due.map(std::time::SystemTime::from));
        }
        schedule::earliest(wakes)
    }
}

/// Whether a quiz runs or was started in this round.
fn busy(ctx: &BotContext, started: &Arc<AtomicBool>) -> impl Fn() -> bool + Send + Sync + 'static {
    let (running, started) = (ctx.quiz_run_lock.clone(), started.clone());
    move || started.load(Ordering::SeqCst) || running.try_lock().is_err()
}

/// The earliest reminder before a quiz, in seconds: when a slot fires.
fn max_reminder(ctx: &BotContext) -> u64 {
    ctx.config
        .schedule
        .reminder_before_secs
        .iter()
        .copied()
        .max()
        .unwrap_or(0)
}

/// The first reminder of a quiz at `quiz`, `reminder` seconds before it: its minute (the slot,
/// the evening before for a quiz just after midnight) and the seconds after that minute.
fn first_reminder(quiz: TimeOfDay, reminder: u64) -> (TimeOfDay, u64) {
    let secs = (i64::from(quiz.hour * 3600 + quiz.minute * 60) - reminder as i64).rem_euclid(86400);
    (
        TimeOfDay::new((secs / 3600) as u32, (secs % 3600 / 60) as u32),
        (secs % 60) as u64,
    )
}

/// The daily quizzes' ledger: `last_quiz_dates` in `state.json`, "HH:MM" of the quiz → the date
/// of its first reminder.
struct Fired(BotContext);

impl Ledger for Fired {
    async fn is_done(&self, entry: &str, slot: &Slot) -> anyhow::Result<bool> {
        Ok(self
            .0
            .state
            .read(|state| state.last_quiz_dates.get(entry) == Some(&slot.local.date())))
    }

    async fn mark_done(&self, entry: &str, slot: &Slot) -> anyhow::Result<()> {
        // As before: the round starts also when the file could not be written.
        if let Err(e) = self
            .0
            .state
            .change(|state| {
                state
                    .last_quiz_dates
                    .insert(entry.to_owned(), slot.local.date());
            })
            .await
        {
            error!("Failed to persist last_quiz_dates: {e}");
        }
        Ok(())
    }
}

/// The one-time quizzes: `scheduled_once` in `state.json`, each due on its date at its quiz
/// time minus the first reminder.
struct OneTime {
    ctx: BotContext,
}

impl Book for OneTime {
    type Entry = ScheduledOnce;

    async fn entries(&self) -> Vec<ScheduledOnce> {
        self.ctx.state.read(|state| state.scheduled_once.clone())
    }

    fn at(&self, entry: &ScheduledOnce) -> Option<DateTime<Utc>> {
        let (hour, minute) = ScheduleConfig::parse_quiz_time(&entry.quiz_time)?;
        let fire = (i64::from(hour * 3600 + minute * 60) - max_reminder(&self.ctx) as i64)
            .rem_euclid(86400);
        let local = entry.date.and_time(NaiveTime::MIN) + TimeDelta::seconds(fire);
        Some(self.ctx.zone.at(local))
    }

    async fn take(&self, entry: &ScheduledOnce, _now: DateTime<Utc>) -> anyhow::Result<()> {
        if let Err(e) = self
            .ctx
            .state
            .change(|state| state.scheduled_once.retain(|e| e != entry))
            .await
        {
            error!("Failed to persist scheduled_once: {e}");
        }
        Ok(())
    }
}

/// The monthly leaderboards' ledger: the database's posts (a month's board is handled once
/// it is posted).
struct Boards(BotContext);

impl Ledger for Boards {
    async fn is_done(&self, _entry: &str, slot: &Slot) -> anyhow::Result<bool> {
        let month = crate::leaderboard::YearMonth::previous(slot.local.date());
        self.0.db.monthly_post_done(&month.period()).await
    }

    async fn mark_done(&self, _entry: &str, _slot: &Slot) -> anyhow::Result<()> {
        // the post recorded itself (complete_monthly_post)
        Ok(())
    }
}

/// The scheduler for the rest of the bot's life: a round at each slot and at least every 20
/// seconds.
pub async fn run(ctx: BotContext, client: Client, alive: Alive) {
    info!("Quiz scheduler started");
    let spawn = Spawn {
        ctx: ctx.clone(),
        client: client.clone(),
    };
    let scheduler = Scheduler::build(ctx, client, spawn, Some(alive.clone()));
    schedule::drive(scheduler, Some(alive), ROUND, None).await
}

/// The leaderboard of the month before `slot`'s (posted once, under the database's claim).
async fn post_previous_month(ctx: &BotContext, client: &Client, slot: Slot) -> Outcome {
    let tz: Tz = ctx.zone.tz();
    let month = crate::leaderboard::YearMonth::previous(slot.local.date());
    let period = month.period();
    let transaction_id = format!("quiz-monthly-leaderboard-{period}");

    match ctx
        .db
        .try_claim_monthly_post(&period, &transaction_id)
        .await
    {
        Ok(true) => {}
        // claimed by a try in the last ten minutes (cut off by a restart): looked at again
        Ok(false) => return Outcome::NothingYet(ROUND),
        Err(error) => {
            warn!("Monthly leaderboard {period} failed; will retry: {error}");
            return Outcome::RetryIn(ROUND);
        }
    }

    let result = async {
        let (start, end) = month.utc_bounds(tz)?;
        let entries = ctx.db.monthly_leaderboard(start, end).await?;
        let question_count = ctx.db.question_count_between(start, end).await?;
        let room = client
            .get_room(&ctx.room_id)
            .ok_or_else(|| anyhow::anyhow!("bot is not in leaderboard room"))?;
        // the claimed transaction ID, as it is: a repeat posts no second board
        let key = mxbot_common::send::SendKey::stored(transaction_id.clone());
        let board = crate::leaderboard::monthly_content(month, question_count, &entries);
        let event_id = mxbot_common::send::post(&room, &board, &key).await?;
        ctx.db
            .complete_monthly_post(&period, event_id.as_str())
            .await?;
        info!(
            period,
            participants = entries.len(),
            "Posted monthly leaderboard"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;

    let Err(error) = result else {
        return Outcome::Done;
    };
    if let Err(release_error) = ctx.db.release_monthly_post(&period).await {
        error!(
            "Monthly leaderboard {period} failed: {error}; \
             additionally failed to release claim: {release_error}"
        );
    } else {
        warn!("Monthly leaderboard {period} failed; will retry: {error}");
    }
    Outcome::RetryIn(ROUND)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_reminder_is_the_slot_with_the_seconds_after_its_minute() {
        let t = TimeOfDay::new;
        assert_eq!(first_reminder(t(20, 0), 300), (t(19, 55), 0));
        assert_eq!(first_reminder(t(12, 0), 0), (t(12, 0), 0));
        assert_eq!(first_reminder(t(20, 0), 90), (t(19, 58), 30));
        // A window crossing midnight belongs to the day before.
        assert_eq!(first_reminder(t(0, 0), 120), (t(23, 58), 0));
    }
}
