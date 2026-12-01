//! When the scheduler starts which quiz and posts the monthly leaderboard, with the state file
//! and the database as the bot leaves them: the deployed config (12:00 and 20:00 in Berlin,
//! reminders five and one minute before: the rounds start at 11:55 and 19:55, 10:55 and 18:55
//! UTC in winter), over restarts and times the bot was down.

use std::sync::{Arc, Mutex as StdMutex};

use chrono::{DateTime, Utc};
use mxbot_common::schedule::Rounds;
use serde_json::{json, Value};

use crate::{
    inbound_tests::{quiz_bot_with, Quiz},
    scheduler::{Game, Scheduler, Start},
    state::State,
};

const DEPLOYED: &str = include_str!("../tests/deployed.config.toml");

/// The quizzes started, as "slot 12:00" or "once".
#[derive(Clone, Default)]
struct Started(Arc<StdMutex<Vec<String>>>);

impl Started {
    fn games(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl Start for Started {
    async fn start(&mut self, game: Game) {
        let line = match game {
            Game::Slot(slot) => format!("slot {slot}"),
            Game::Once => "once".to_owned(),
        };
        self.0.lock().unwrap().push(line);
    }
}

fn utc(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

/// The bot (deployed config) with `file` as its state.json, read as `main` reads it.
async fn with_state(file: Value) -> Quiz {
    let quiz = quiz_bot_with(DEPLOYED).await;
    std::fs::create_dir_all(&quiz.store).unwrap();
    std::fs::write(quiz.ctx.state.path(), file.to_string()).unwrap();
    restart(&quiz).await;
    quiz
}

/// A restart: the state as the file has it.
async fn restart(quiz: &Quiz) {
    quiz.ctx.state.reload().await.unwrap();
}

fn scheduler_of(quiz: &Quiz, started: &Started) -> Scheduler<Started> {
    Scheduler::new(quiz.ctx.clone(), quiz.bot.client.clone(), started.clone())
}

/// The state file as JSON.
fn file(quiz: &Quiz) -> Value {
    serde_json::from_str(&std::fs::read_to_string(quiz.ctx.state.path()).unwrap()).unwrap()
}

/// The monthly leaderboards the bot posted: their first lines.
async fn boards(quiz: &Quiz) -> Vec<String> {
    quiz.server
        .sent()
        .await
        .into_iter()
        .map(|sent| sent.first_line().to_owned())
        .filter(|line| line.contains("🏆"))
        .collect()
}

/// A month whose leaderboard is posted, as the database has it.
async fn posted(quiz: &Quiz, period: &str) {
    let txn = format!("quiz-monthly-leaderboard-{period}");
    assert!(quiz
        .ctx
        .db
        .try_claim_monthly_post(period, &txn)
        .await
        .unwrap());
    quiz.ctx
        .db
        .complete_monthly_post(period, "$board")
        .await
        .unwrap();
}

#[tokio::test]
async fn the_daily_quizzes_start_at_their_first_reminder_once_also_across_a_restart() {
    let quiz = with_state(json!({
        "last_quiz_dates": {"12:00": "2026-11-30", "20:00": "2026-11-30"},
        "scheduled_once": [],
        "opentdb_token": "token"
    }))
    .await;
    posted(&quiz, "2026-11").await;
    let started = Started::default();
    let mut scheduler = scheduler_of(&quiz, &started);
    scheduler.round(utc("2026-12-01T10:54:59Z")).await;
    assert!(started.games().is_empty());
    scheduler.round(utc("2026-12-01T10:55:00Z")).await;
    assert_eq!(started.games(), ["slot 12:00"]);
    // Recorded before the round runs, in the file's own shape.
    let saved = file(&quiz);
    assert_eq!(
        saved["last_quiz_dates"],
        json!({"12:00": "2026-12-01", "20:00": "2026-11-30"})
    );
    assert_eq!(saved["opentdb_token"], "token");
    scheduler.round(utc("2026-12-01T10:55:20Z")).await;
    // A restart in the middle of the day starts nothing again.
    restart(&quiz).await;
    let mut restarted = scheduler_of(&quiz, &started);
    restarted.round(utc("2026-12-01T10:56:00Z")).await;
    restarted.round(utc("2026-12-01T15:00:00Z")).await;
    assert_eq!(started.games(), ["slot 12:00"]);
    restarted.round(utc("2026-12-01T18:55:00Z")).await;
    assert_eq!(started.games(), ["slot 12:00", "slot 20:00"]);
    assert!(
        boards(&quiz).await.is_empty(),
        "November's is posted already"
    );
}

#[tokio::test]
async fn a_quiz_missed_while_down_starts_within_five_minutes_and_not_later() {
    let state = json!({"last_quiz_dates": {"12:00": "2026-11-30"}});
    let quiz = with_state(state.clone()).await;
    posted(&quiz, "2026-11").await;
    let started = Started::default();
    scheduler_of(&quiz, &started)
        .round(utc("2026-12-01T10:59:59Z"))
        .await;
    assert_eq!(started.games(), ["slot 12:00"]);
    // Five minutes after it: not that day, nothing recorded for it.
    let quiz = with_state(state).await;
    posted(&quiz, "2026-11").await;
    let started = Started::default();
    let mut late = scheduler_of(&quiz, &started);
    late.round(utc("2026-12-01T11:00:00Z")).await;
    late.round(utc("2026-12-01T12:00:00Z")).await;
    assert!(started.games().is_empty());
    assert_eq!(
        quiz.ctx
            .state
            .read(|s| s.last_quiz_dates["12:00"].to_string()),
        "2026-11-30"
    );
}

#[tokio::test]
async fn a_quiz_due_while_one_runs_waits_and_starts_once_it_ended() {
    let quiz = with_state(json!({})).await;
    posted(&quiz, "2026-11").await;
    let running = quiz.ctx.quiz_run_lock.clone().lock_owned().await;
    let started = Started::default();
    let mut scheduler = scheduler_of(&quiz, &started);
    scheduler.round(utc("2026-12-01T10:55:00Z")).await;
    assert!(started.games().is_empty());
    assert!(quiz.ctx.state.read(|s| s.last_quiz_dates.is_empty()));
    drop(running);
    scheduler.round(utc("2026-12-01T10:57:00Z")).await;
    assert_eq!(started.games(), ["slot 12:00"]);
}

#[tokio::test]
async fn a_one_time_quiz_starts_once_and_one_missed_or_crowded_out_is_dropped() {
    let quiz = with_state(json!({
        "last_quiz_dates": {"12:00": "2026-12-01", "20:00": "2026-12-01"},
        "scheduled_once": [
            {"quiz_time": "15:00", "date": "2026-12-01"},
            {"quiz_time": "09:00", "date": "2026-11-30"},
            {"quiz_time": "17:00", "date": "2026-12-01"}
        ]
    }))
    .await;
    posted(&quiz, "2026-11").await;
    let started = Started::default();
    let mut scheduler = scheduler_of(&quiz, &started);
    let times = |quiz: &Quiz| {
        file(quiz)["scheduled_once"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                format!(
                    "{} {}",
                    e["date"].as_str().unwrap(),
                    e["quiz_time"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>()
    };
    // Yesterday's is gone; 15:00 starts at 14:55 (13:55 UTC), once, off the list.
    scheduler.round(utc("2026-12-01T13:54:59Z")).await;
    assert!(started.games().is_empty());
    assert_eq!(times(&quiz), ["2026-12-01 15:00", "2026-12-01 17:00"]);
    scheduler.round(utc("2026-12-01T13:55:00Z")).await;
    scheduler.round(utc("2026-12-01T13:56:00Z")).await;
    assert_eq!(started.games(), ["once"]);
    assert_eq!(times(&quiz), ["2026-12-01 17:00"]);
    // 17:00 while a quiz runs: off the list and dropped.
    let running = quiz.ctx.quiz_run_lock.clone().lock_owned().await;
    scheduler.round(utc("2026-12-01T15:55:00Z")).await;
    drop(running);
    scheduler.round(utc("2026-12-01T15:56:00Z")).await;
    assert_eq!(started.games(), ["once"]);
    assert!(times(&quiz).is_empty());
}

#[tokio::test]
async fn the_monthly_leaderboard_goes_out_from_one_on_the_first_once_and_is_caught_up() {
    let quiz = with_state(json!({
        "last_quiz_dates": {"12:00": "2026-12-01", "20:00": "2026-12-01"}
    }))
    .await;
    posted(&quiz, "2026-10").await;
    let started = Started::default();
    let mut scheduler = scheduler_of(&quiz, &started);
    // 00:59 on the first in Berlin: quizzes of the last evening may still run.
    scheduler.round(utc("2026-11-30T23:59:00Z")).await;
    assert!(boards(&quiz).await.is_empty());
    scheduler.round(utc("2026-12-01T00:00:00Z")).await;
    assert_eq!(boards(&quiz).await, ["🏆 November · 0 Qs:"]);
    scheduler.round(utc("2026-12-01T00:00:20Z")).await;
    // A restart later that day posts no second one.
    restart(&quiz).await;
    scheduler_of(&quiz, &started)
        .round(utc("2026-12-01T09:00:00Z"))
        .await;
    assert_eq!(boards(&quiz).await.len(), 1);

    // Down over the whole first: posted when it is back, any day of the month.
    let quiz = with_state(json!({
        "last_quiz_dates": {"12:00": "2026-12-15", "20:00": "2026-12-15"}
    }))
    .await;
    scheduler_of(&quiz, &started)
        .round(utc("2026-12-15T09:00:00Z"))
        .await;
    assert_eq!(boards(&quiz).await, ["🏆 November · 0 Qs:"]);
}

#[tokio::test]
async fn a_one_time_quiz_whose_first_reminder_falls_in_the_spring_gap_starts_at_three() {
    // 2027-03-28: 02:00 CET jumps to 03:00 CEST; a quiz at 03:00 starts five minutes before,
    // at 02:55, which does not exist: at 03:00 CEST (01:00 UTC).
    let quiz = with_state(json!({
        "last_quiz_dates": {"12:00": "2027-03-28", "20:00": "2027-03-28"},
        "scheduled_once": [{"quiz_time": "03:00", "date": "2027-03-28"}]
    }))
    .await;
    posted(&quiz, "2027-02").await;
    let started = Started::default();
    let mut scheduler = scheduler_of(&quiz, &started);
    scheduler.round(utc("2027-03-28T00:59:00Z")).await;
    assert!(started.games().is_empty());
    scheduler.round(utc("2027-03-28T01:00:00Z")).await;
    scheduler.round(utc("2027-03-28T01:01:00Z")).await;
    assert_eq!(started.games(), ["once"]);
}

/// `state.json` as the image before this one leaves it, every field set (written by its
/// `State::save`): a question waiting in the cache, the OpenTDB token, today's noon quiz
/// started, a one-time quiz at 15:00 today.
fn every_field() -> Value {
    json!({
        "cached_questions": [{
            "category": "Science: Computers",
            "difficulty": "easy",
            "question": "What does CPU stand for?",
            "correct_answer": "Central Processing Unit",
            "incorrect_answers": ["Computer Personal Unit", "Central Process Unit", "Central Processor Unit"]
        }],
        "opentdb_token": "token-before",
        "created_at": "2026-05-01T08:00:00Z",
        "last_quiz_dates": {"12:00": "2026-12-01", "20:00": "2026-11-30"},
        "scheduled_once": [{"quiz_time": "15:00", "date": "2026-12-01"}]
    })
}

#[tokio::test]
async fn a_state_file_with_every_field_the_image_before_wrote_is_carried_on() {
    let before = every_field();
    // every field is one the image before knows
    let parsed: State = serde_json::from_value(before.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed).unwrap(), before);

    let quiz = with_state(before.clone()).await;
    posted(&quiz, "2026-11").await;
    let started = Started::default();
    let mut scheduler = scheduler_of(&quiz, &started);
    // noon's quiz ran already; the one-time quiz starts at 14:55 (its first reminder), once
    scheduler.round(utc("2026-12-01T11:00:00Z")).await;
    assert!(started.games().is_empty());
    scheduler.round(utc("2026-12-01T13:55:00Z")).await;
    assert_eq!(started.games(), ["once"]);
    restart(&quiz).await;
    let mut restarted = scheduler_of(&quiz, &started);
    restarted.round(utc("2026-12-01T13:56:00Z")).await;
    restarted.round(utc("2026-12-01T18:55:00Z")).await;
    assert_eq!(started.games(), ["once", "slot 20:00"]);

    // what was not used stays
    let saved = file(&quiz);
    assert_eq!(saved["scheduled_once"], json!([]));
    assert_eq!(
        saved["last_quiz_dates"],
        json!({"12:00": "2026-12-01", "20:00": "2026-12-01"})
    );
    assert_eq!(saved["cached_questions"], before["cached_questions"]);
    assert_eq!(saved["opentdb_token"], "token-before");
    assert_eq!(saved["created_at"], "2026-05-01T08:00:00Z");
}

/// With two quiz times (as deployed) the status file shows the earliest first reminder still to
/// come, whichever of the two is listed last.
#[tokio::test]
async fn with_two_quiz_times_the_status_shows_the_earliest_to_come() {
    for times in [r#"["12:00", "20:00"]"#, r#"["20:00", "12:00"]"#] {
        let config = DEPLOYED.replace(r#"["12:00", "20:00"]"#, times);
        let quiz = quiz_bot_with(&config).await;
        let name = format!("quizzes under test: {times}");
        let alive = mxbot_common::supervise::report(name.clone());
        let mut scheduler = Scheduler::reporting(
            quiz.ctx.clone(),
            quiz.bot.client.clone(),
            Started::default(),
            alive,
        );
        let next_due = || {
            mxbot_common::supervise::snapshot()
                .into_iter()
                .find(|task| task.name == name)
                .and_then(|task| task.next_due)
                .map(DateTime::<Utc>::from)
        };
        // first reminders five minutes before, Berlin in winter: 10:55 and 18:55 UTC
        scheduler.round(utc("2026-12-01T09:00:00Z")).await;
        assert_eq!(next_due(), Some(utc("2026-12-01T10:55:00Z")), "{times}");
        scheduler.round(utc("2026-12-01T10:55:00Z")).await;
        scheduler.round(utc("2026-12-01T11:00:00Z")).await;
        assert_eq!(next_due(), Some(utc("2026-12-01T18:55:00Z")), "{times}");
    }
}
