//! A round the bot was stopped in (a restart, an update) is closed at the next start.
//!
//! The round loop lives in memory: a stopped bot cannot go on with it. What the database has
//! is enough to end it properly: the question that was running is evaluated from the
//! reactions on it and gets its result, then the round ends early with the standings so far,
//! and it counts as far as it got (as a round that ended early for a lost connection does).
//! The questions not asked yet are lost; the day's slot stays recorded, so no second round
//! starts that day.

use std::collections::HashMap;

use matrix_sdk::{ruma::OwnedEventId, Client, Room, RoomState};
use mxbot_common::matrix_sdk;
use tracing::{error, info, warn};

use crate::{
    db::UnfinishedRound,
    quiz::{evaluate_question, post_round_summary, Asked},
    BotContext,
};

/// A round whose last question (or, without one, its start) is older than this is closed
/// without a word: a result or an end nobody waits for any more would only confuse.
pub const SILENT_AFTER: chrono::Duration = chrono::Duration::hours(1);

/// Close every round of the quiz room begun and not finished.
pub async fn close_interrupted_rounds(ctx: &BotContext, client: &Client) {
    let rounds = match ctx.db.unfinished_rounds(ctx.room_id.as_str()).await {
        Ok(rounds) => rounds,
        Err(e) => {
            error!("Could not look for rounds a restart interrupted: {e:#}");
            return;
        }
    };
    let room = client
        .get_room(&ctx.room_id)
        .filter(|room| room.state() == RoomState::Joined);
    for round in rounds {
        if let Err(e) = close(ctx, client, room.as_ref(), &round).await {
            error!(
                round_id = round.id,
                "Could not close an interrupted round: {e:#}"
            );
        }
    }
}

async fn close(
    ctx: &BotContext,
    client: &Client,
    room: Option<&Room>,
    round: &UnfinishedRound,
) -> anyhow::Result<()> {
    let running = ctx.db.running_question(round.id).await?;
    let mut asked = ctx.db.evaluated_questions(round.id).await?;
    let mut scores = ctx.db.round_scores_so_far(round.id).await?;
    let last = running
        .as_ref()
        .map_or(round.started_at, |question| question.asked_at);
    let room = room.filter(|_| chrono::Utc::now() - last <= SILENT_AFTER);

    if let (Some(question), Some(room)) = (&running, room) {
        let event_id = OwnedEventId::try_from(question.matrix_event_id.as_str())?;
        let asked_question = Asked {
            round_id: round.id,
            question_id: Some(question.id),
            event_id,
            choices: question.choices.clone(),
            correct_index: question.correct_index,
            question_text: question.question_text.clone(),
            correct_answer: question.correct_answer_text.clone(),
        };
        // What the bot had collected was in memory; the reactions on the question are not.
        let mut answers = HashMap::new();
        evaluate_question(
            ctx,
            client,
            room,
            &asked_question,
            &mut answers,
            &mut scores,
            None,
        )
        .await;
        asked += 1;
    }

    // As at a round's normal end: everyone played every question asked.
    for entry in scores.values_mut() {
        entry.1 = asked;
    }
    ctx.db
        .finish_round_with_scores(round.id, asked as i32, &scores)
        .await?;

    match room {
        Some(room) if asked > 0 => {
            post_round_summary(
                ctx,
                room,
                &scores,
                format!("🔄 The bot was restarted.\n🏁 Round ended early · {asked} Qs"),
                asked,
            )
            .await;
            info!(
                round_id = round.id,
                asked, "Closed a round a restart interrupted"
            );
        }
        _ => {
            warn!(
                round_id = round.id,
                asked, "Closed a round a restart interrupted, without a word (too old, nothing asked, or not in the room)"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        sync::Arc,
    };

    use matrix_sdk::ruma::{event_id, room_id};
    use mxbot_common::testing::{
        wiremock::{
            matchers::{method, path_regex},
            Mock, ResponseTemplate,
        },
        MatrixMockServer,
    };
    use serde_json::{json, Value};
    use tokio::sync::Mutex;

    use super::*;
    use crate::{config::Config, db, state::State};

    const CONFIG: &str = r#"
        [matrix]
        homeserver   = "http://localhost"
        user_id      = "@bot:example.org"
        access_token = "test-token"
        device_id    = "TESTDEV"

        [schedule]
        room_id    = "!room:example.org"
        quiz_times = ["12:00"]
    "#;
    const ALICE: &str = "@alice:example.org";
    const BOB: &str = "@bob:example.org";

    /// The bot in the quiz room on a mock homeserver, with an empty database.
    async fn bot() -> (MatrixMockServer, BotContext, Client) {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        server.mock_room_state_encryption().plain().mount().await;
        server
            .sync_joined_room(&client, room_id!("!room:example.org"))
            .await;
        server
            .mock_room_send()
            .ok(event_id!("$sent:example.org"))
            .mount()
            .await;
        Mock::given(method("GET"))
            .and(path_regex(r"/rooms/.*/members$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"chunk": []})))
            .mount(server.server())
            .await;
        let db = Arc::new(
            db::Db::open(std::path::Path::new(":memory:"))
                .await
                .unwrap(),
        );
        db.migrate().await.unwrap();
        let config: Config = toml::from_str(CONFIG).unwrap();
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "quiz-interrupted-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let settings = mxbot_common::settings::Settings::load(
            dir.join("settings.json"),
            crate::config::QuizSettings::from_config(&config),
        )
        .await
        .unwrap();
        let ctx = BotContext {
            state: Arc::new(Mutex::new(State::default())),
            state_path: dir.join("state.json"),
            config: Arc::new(config),
            admin_users: HashSet::new(),
            room_id: room_id!("!room:example.org").to_owned(),
            active_quiz: Arc::new(Mutex::new(None)),
            quiz_run_lock: Arc::new(Mutex::new(())),
            client: client.clone(),
            db,
            settings,
        };
        (server, ctx, client)
    }

    async fn new_round(ctx: &BotContext) -> i64 {
        ctx.db
            .create_round(&db::RoundParams {
                room_id: "!room:example.org",
                n_questions_planned: 5,
                triggered_by: "scheduler:12:00",
                config_answer_timeout: 60,
                config_questions_per_round: 5,
                config_timezone: "Europe/Berlin",
                config_category_id: None,
                config_difficulty: None,
            })
            .await
            .unwrap()
    }

    /// Question `num` of `round`, posted as `event` with the right answer 🇧.
    async fn ask(ctx: &BotContext, round: i64, num: i32, event: &str) -> i64 {
        let choices = ["Paris", "Lyon", "Nice", "Lille"].map(str::to_owned);
        ctx.db
            .insert_question(&db::QuestionParams {
                round_id: round,
                question_num: num,
                matrix_event_id: Some(event),
                category: "Geography",
                category_group: "Geography",
                difficulty: "easy",
                question_text: &format!("Question {num}?"),
                choices: &choices,
                correct_index: 1,
                correct_answer_text: "Lyon",
                answer_timeout_secs: 60,
            })
            .await
            .unwrap()
    }

    /// Question `num`, asked and evaluated: Alice was right, Bob wrong.
    async fn asked_and_evaluated(ctx: &BotContext, round: i64, num: i32) {
        let id = ask(ctx, round, num, &format!("$q{num}:example.org")).await;
        let answer = |choice| db::AnswerRecord {
            choice,
            source: "reaction",
            submitted_at: chrono::Utc::now(),
            changed_answer: false,
        };
        let answers = HashMap::from([(ALICE.to_owned(), answer(1)), (BOB.to_owned(), answer(0))]);
        ctx.db.insert_answers(id, round, &answers, 1).await.unwrap();
        ctx.db.update_question_stats(id, 2, 1, 1).await.unwrap();
    }

    /// The reactions on `event`: Alice 🇧 (right), Bob 🇧 (right).
    async fn reactions_on(server: &MatrixMockServer, event: &str) {
        let reaction = |sender: &str, key: &str, id: &str| {
            json!({
                "type": "m.reaction", "sender": sender, "event_id": id,
                "room_id": "!room:example.org", "origin_server_ts": 1,
                "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": event, "key": key}},
            })
        };
        Mock::given(method("GET"))
            .and(path_regex(r"/relations/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "chunk": [reaction(ALICE, "🇧", "$r1:example.org"), reaction(BOB, "🇧", "$r2:example.org")],
            })))
            .mount(server.server())
            .await;
    }

    /// The bodies of the messages the bot sent.
    async fn sent(server: &MatrixMockServer) -> Vec<String> {
        server
            .server()
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|r| r.url.path().contains("/send/m.room.message/"))
            .map(|r| {
                r.body_json::<Value>().unwrap()["body"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect()
    }

    async fn relations_asked(server: &MatrixMockServer) -> usize {
        server
            .server()
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|r| r.url.path().contains("/relations/"))
            .count()
    }

    #[tokio::test]
    async fn a_round_stopped_during_a_question_is_closed_with_that_question_evaluated() {
        let (server, ctx, client) = bot().await;
        let round = new_round(&ctx).await;
        asked_and_evaluated(&ctx, round, 1).await;
        ask(&ctx, round, 2, "$q2:example.org").await;
        reactions_on(&server, "$q2:example.org").await;

        close_interrupted_rounds(&ctx, &client).await;

        let messages = sent(&server).await;
        assert_eq!(messages.len(), 2, "{messages:?}");
        assert!(
            messages[0].starts_with("✅ 🇧 Lyon\n🎉 alice, bob"),
            "the result of Q2, both right: {}",
            messages[0]
        );
        assert!(!messages[0].contains("Next in"), "{}", messages[0]);
        assert!(
            messages[1].contains("Round ended early · 2 Qs"),
            "the end: {}",
            messages[1]
        );
        assert!(messages[1].contains("restarted"), "{}", messages[1]);
        assert!(ctx
            .db
            .unfinished_rounds("!room:example.org")
            .await
            .unwrap()
            .is_empty());
        // Q1 and Q2 count: Alice 2 of 2, Bob 1 of 2
        let scores = ctx.db.round_scores_so_far(round).await.unwrap();
        assert_eq!(scores[ALICE], (2, 2));
        assert_eq!(scores[BOB], (1, 2));

        // a second start: nothing left to close, nothing posted
        close_interrupted_rounds(&ctx, &client).await;
        assert_eq!(sent(&server).await.len(), 2);
    }

    #[tokio::test]
    async fn a_round_stopped_between_two_questions_is_closed_without_evaluating() {
        let (server, ctx, client) = bot().await;
        let round = new_round(&ctx).await;
        asked_and_evaluated(&ctx, round, 1).await;

        close_interrupted_rounds(&ctx, &client).await;

        let messages = sent(&server).await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert!(
            messages[0].contains("Round ended early · 1 Qs"),
            "{}",
            messages[0]
        );
        assert_eq!(relations_asked(&server).await, 0);
        assert!(ctx
            .db
            .unfinished_rounds("!room:example.org")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_finished_round_is_left_alone() {
        let (server, ctx, client) = bot().await;
        let round = new_round(&ctx).await;
        asked_and_evaluated(&ctx, round, 1).await;
        let scores = ctx.db.round_scores_so_far(round).await.unwrap();
        ctx.db
            .finish_round_with_scores(round, 1, &scores)
            .await
            .unwrap();

        close_interrupted_rounds(&ctx, &client).await;
        assert!(sent(&server).await.is_empty());
        assert_eq!(relations_asked(&server).await, 0);
    }

    #[tokio::test]
    async fn a_round_stopped_long_ago_is_closed_without_a_word() {
        let (server, ctx, client) = bot().await;
        let round = new_round(&ctx).await;
        asked_and_evaluated(&ctx, round, 1).await;
        ask(&ctx, round, 2, "$q2:example.org").await;
        ctx.db
            .backdate_round(round, chrono::Duration::hours(3))
            .await
            .unwrap();

        close_interrupted_rounds(&ctx, &client).await;
        assert!(sent(&server).await.is_empty());
        assert!(ctx
            .db
            .unfinished_rounds("!room:example.org")
            .await
            .unwrap()
            .is_empty());
        // what was earned stays
        assert_eq!(
            ctx.db.round_scores_so_far(round).await.unwrap()[ALICE],
            (1, 1)
        );
    }
}
