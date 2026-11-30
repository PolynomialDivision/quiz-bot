//! What quiz-bot sends, built in one place.

use std::collections::HashMap;

use mxbot_common::{
    format::{Message, Text},
    matrix_sdk::ruma::{
        events::room::message::RoomMessageEventContent, OwnedEventId, OwnedUserId, UserId,
    },
};

/// A countdown reminder before a round: `@room`.
pub fn reminder(time_str: &str, n_questions: u32, qs: &str) -> Message {
    let plain = format!("🧠 Quiz starting in {time_str}! @room\n{n_questions} {qs} incoming.");
    let html = format!(
        "🧠 <strong>Quiz starting in {time_str}!</strong> @room<br>{n_questions} {qs} incoming."
    );
    Message::html(plain, html).mention_room()
}

/// A notice of the bot's own, as plain text.
pub fn notice(text: &str) -> Message {
    Message::plain(text)
}

/// A question (plain text: the source's words are never markup); the first of a round says
/// `@room`.
pub fn question(text: &str, first: bool) -> Message {
    if first {
        Message::plain(format!("@room\n{text}")).mention_room()
    } else {
        Message::plain(text)
    }
}

/// The question `event_id` with its countdown moved on: an edit that notifies nobody (what
/// `quiz::count_down` has `live` send).
#[cfg(test)]
pub fn countdown(event_id: OwnedEventId, text: &str) -> Message {
    Message::plain(text).edit(&event_id, mxbot_common::format::Notify::Nobody)
}

/// A player as a pill that notifies them, labelled with `names` (else the localpart).
fn player(text: Text, uid: &str, names: &HashMap<String, String>) -> Text {
    match <&UserId>::try_from(uid) {
        Ok(user) => {
            let label = names
                .get(uid)
                .cloned()
                .unwrap_or_else(|| user.localpart().to_owned());
            text.mention(user, label)
        }
        Err(_) => text.push(uid),
    }
}

/// A question's result: the answer, who had it, who did not (and what they picked). The answer
/// is the source's text, shown as it is; the players are notified.
pub fn result(
    correct_emoji: &str,
    correct_text: &str,
    correct_users: &[&str],
    wrong_users: &[(&str, &str)],
    answered: bool,
    next_in: Option<u64>,
    names: &HashMap<String, String>,
) -> Message {
    let mut text = Text::new()
        .push(format!("✅ {correct_emoji} "))
        .bold(correct_text)
        .line();
    if !answered {
        text = text.markup("🤷 No answers.");
    } else if correct_users.is_empty() {
        text = text.markup("Nobody got it right 😅");
    } else {
        text = text.markup("🎉 ");
        for (i, uid) in correct_users.iter().enumerate() {
            if i > 0 {
                text = text.push(", ");
            }
            text = player(text, uid, names);
        }
    }
    if !wrong_users.is_empty() {
        text = text.line().markup("❌ ");
        for (i, (uid, emoji)) in wrong_users.iter().enumerate() {
            if i > 0 {
                text = text.push(", ");
            }
            text = player(text, uid, names).push(format!(" ({emoji})"));
        }
    }
    if let Some(inter_pause) = next_in {
        text = text.line().push(format!("⏭️ Next in {inter_pause}s"));
    }
    Message::text(text)
}

/// The explanation of a result, in its thread.
pub fn explanation(text: &str, result: OwnedEventId) -> Message {
    Message::plain(format!("💡 {text}")).thread_reply(&result, &result)
}

/// The explainer's image `content`, in the thread of `result`, without a fallback.
pub fn explainer_image(content: RoomMessageEventContent, result: OwnedEventId) -> Message {
    Message::content(content).thread(&result)
}

/// A round's summary: the bot's lines with raw MXIDs (labelled by `names`); this round's
/// `players` are notified, nobody else on the monthly board.
pub fn summary(text: &str, names: &HashMap<String, String>, players: &[&String]) -> Message {
    let players = players
        .iter()
        .filter_map(|u| OwnedUserId::try_from(u.as_str()).ok());
    Message::text(Text::new().trusted_markup(text).names(names)).notify_only(players)
}

/// The answer to a command: name pills, but no notifications.
pub fn command_reply(text: Text, names: &HashMap<String, String>) -> Message {
    Message::text(text.names(names)).quiet()
}

/// The refusal of an admin command.
pub fn not_admin() -> Message {
    Message::text(Text::new().markup("⛔ Only admins can do that."))
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;

    pub(crate) fn sent(message: Message) -> Value {
        message.to_json(None)
    }

    fn html(plain: &str, html: &str) -> Value {
        json!({"msgtype": "m.text", "body": plain, "format": "org.matrix.custom.html",
               "formatted_body": html})
    }

    fn event(id: &str) -> OwnedEventId {
        OwnedEventId::try_from(id).unwrap()
    }

    const ANNA: &str = r#"<a href="https://matrix.to/#/@anna:example.org">Anna</a>"#;
    const BEN: &str = r#"<a href="https://matrix.to/#/@ben:example.org">ben</a>"#;

    fn names() -> HashMap<String, String> {
        HashMap::from([("@anna:example.org".to_owned(), "Anna".to_owned())])
    }

    #[test]
    fn what_the_round_sends_before_and_during_a_question() {
        let mut reminder_json = html(
            "🧠 Quiz starting in 5 min! @room\n3 questions incoming.",
            "🧠 <strong>Quiz starting in 5 min!</strong> @room<br>3 questions incoming.",
        );
        reminder_json["m.mentions"] = json!({"room": true});
        assert_eq!(sent(reminder("5 min", 3, "questions")), reminder_json);
        assert_eq!(
            sent(notice("⚠️ no")),
            json!({"msgtype": "m.text", "body": "⚠️ no", "m.mentions": {}})
        );
        assert_eq!(
            sent(question("❓ Q1", true)),
            json!({"msgtype": "m.text", "body": "@room\n❓ Q1", "m.mentions": {"room": true}})
        );
        assert_eq!(
            sent(question("❓ Q2", false)),
            json!({"msgtype": "m.text", "body": "❓ Q2", "m.mentions": {}})
        );
        // an edit of the countdown notifies nobody again (now with an empty m.mentions)
        assert_eq!(
            sent(countdown(event("$q:example.org"), "⏳ 15s")),
            json!({"msgtype": "m.text", "body": "* ⏳ 15s", "m.mentions": {},
                   "m.new_content": {"msgtype": "m.text", "body": "⏳ 15s", "m.mentions": {}},
                   "m.relates_to": {"rel_type": "m.replace", "event_id": "$q:example.org"}})
        );
    }

    #[test]
    fn what_a_result_and_its_explanation_send() {
        let mut result_json = html(
            "✅ 🅰️ Paris\n🎉 Anna\n❌ ben (🅱️)\n⏭️ Next in 10s",
            &format!(
                "✅ 🅰️ <strong>Paris</strong><br>🎉 {ANNA}<br>❌ {BEN} (🅱️)<br>⏭️ Next in 10s"
            ),
        );
        result_json["m.mentions"] = json!({"user_ids": ["@anna:example.org", "@ben:example.org"]});
        assert_eq!(
            sent(result(
                "🅰️",
                "Paris",
                &["@anna:example.org"],
                &[("@ben:example.org", "🅱️")],
                true,
                Some(10),
                &names()
            )),
            result_json
        );
        let nobody = html(
            "✅ 🅰️ Paris\n🤷 No answers.",
            "✅ 🅰️ <strong>Paris</strong><br>🤷 No answers.",
        );
        let mut nobody = nobody;
        nobody["m.mentions"] = json!({});
        assert_eq!(
            sent(result("🅰️", "Paris", &[], &[], false, None, &names())),
            nobody
        );

        assert_eq!(
            sent(explanation("Because.", event("$r:example.org"))),
            json!({"msgtype": "m.text", "body": "💡 Because.", "m.mentions": {},
                   "m.relates_to": {"rel_type": "m.thread", "event_id": "$r:example.org",
                                    "m.in_reply_to": {"event_id": "$r:example.org"}}})
        );
        assert_eq!(
            sent(explainer_image(
                RoomMessageEventContent::text_plain("x"),
                event("$r:example.org")
            ))["m.relates_to"],
            json!({"rel_type": "m.thread", "event_id": "$r:example.org"})
        );
    }

    #[test]
    fn what_a_summary_and_a_command_answer_send() {
        let text =
            "🏁 Round · 3 Qs\n🥇 @anna:example.org · 3/3\n**🏆 July:**\n🥇 @ben:example.org · 9/9";
        let anna = "@anna:example.org".to_owned();
        let mut summary_json = html(
            "🏁 Round · 3 Qs\n🥇 Anna · 3/3\n🏆 July:\n🥇 ben · 9/9",
            &format!(
                "🏁 Round · 3 Qs<br>🥇 {ANNA} · 3/3<br><strong>🏆 July:</strong><br>🥇 {BEN} · 9/9"
            ),
        );
        summary_json["m.mentions"] = json!({"user_ids": ["@anna:example.org"]});
        assert_eq!(sent(summary(text, &names(), &[&anna])), summary_json);

        let mut reply = html("🥇 Anna · 3/3", &format!("🥇 {ANNA} · 3/3"));
        reply["m.mentions"] = json!({});
        assert_eq!(
            sent(command_reply(
                Text::new().trusted_markup("🥇 @anna:example.org · 3/3"),
                &names()
            )),
            reply
        );
        assert_eq!(
            sent(not_admin()),
            json!({"msgtype": "m.text", "body": "⛔ Only admins can do that.", "m.mentions": {}})
        );
    }

    const NASTY: &str = "@eve:example.org **now** [click](https://evil.example)";

    #[test]
    fn a_question_and_its_answers_are_shown_as_they_are_and_mention_nobody() {
        let q = sent(question(&format!("❓ {NASTY}\n🅰️ {NASTY}"), false));
        assert_eq!(q["body"], format!("❓ {NASTY}\n🅰️ {NASTY}"));
        assert!(q.get("formatted_body").is_none(), "{q}");
        assert_eq!(q["m.mentions"], json!({}), "{q}");
        // the answer in the result
        let r = sent(result("🅰️", NASTY, &[], &[], false, None, &names()));
        let html = r["formatted_body"].as_str().unwrap();
        assert_eq!(
            html,
            "✅ 🅰️ <strong>@eve:example.org **now** [click](https://evil.example)</strong><br>🤷 No answers."
        );
        assert_eq!(r["m.mentions"], json!({}), "{r}");
    }

    #[test]
    fn a_display_name_is_shown_as_it_is() {
        let names = HashMap::from([("@anna:example.org".to_owned(), NASTY.to_owned())]);
        let r = sent(result(
            "🅰️",
            "Paris",
            &["@anna:example.org"],
            &[],
            true,
            None,
            &names,
        ));
        assert_eq!(r["body"], format!("✅ 🅰️ Paris\n🎉 {NASTY}"));
        let html = r["formatted_body"].as_str().unwrap();
        assert!(
            html.ends_with(&format!(
                r#"🎉 <a href="https://matrix.to/#/@anna:example.org">{NASTY}</a>"#
            )),
            "{html}"
        );
        // only the player is notified, not who the name says
        assert_eq!(r["m.mentions"], json!({"user_ids": ["@anna:example.org"]}));
    }
}
