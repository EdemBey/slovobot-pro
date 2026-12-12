use rand::RngExt;

use crate::db::rep::{ChatRepTriggers, RatingEntry, RepChangeOutcome, TriggerEditOp};
use crate::features::text::{escape_html, format_ru_duration_accusative, plural_ru};

/// Match a reply message text against an explicit `N/10` rating (`1 <= |N| <= 10`, capped by
/// `max_delta`) or configured +/- words & emojis. A bare integer is ordinary chat text.
pub fn match_rep_trigger(
    text: &str,
    triggers: &ChatRepTriggers,
    max_delta: i32,
) -> Option<(i32, String)> {
    match_rep_trigger_with(text, triggers, max_delta, || {
        rand::rng().random_range(0..2) == 0
    })
}

fn match_rep_trigger_with(
    text: &str,
    triggers: &ChatRepTriggers,
    max_delta: i32,
    choose_positive: impl FnOnce() -> bool,
) -> Option<(i32, String)> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }

    // `1/10` and `-1/10` count as an ordinary `+` and `-`, so they stay free for the giver.
    let explicit = trimmed.strip_suffix("/10").and_then(|points| {
        points
            .parse::<i32>()
            .ok()
            .filter(|n| (1..=10).contains(&n.unsigned_abs()))
    });
    if let Some(value) = explicit.filter(|n| n.unsigned_abs() <= max_delta.unsigned_abs()) {
        return Some((value, trimmed.to_owned()));
    }

    let norm = normalize_trigger_word(trimmed);
    let positive = find_trigger(trimmed, &norm, &triggers.pos_emojis, &triggers.pos_words);
    let negative = find_trigger(trimmed, &norm, &triggers.neg_emojis, &triggers.neg_words);
    match (positive, negative) {
        (Some(pos), Some(neg)) => {
            let (delta, trigger) = if choose_positive() {
                (1, pos)
            } else {
                (-1, neg)
            };
            Some((delta, trigger.to_owned()))
        }
        (Some(pos), None) => Some((1, pos.to_owned())),
        (None, Some(neg)) => Some((-1, neg.to_owned())),
        (None, None) => None,
    }
}

/// Match a native Telegram reaction against this chat’s configured emoji only.
pub fn match_rep_emoji<'a>(emoji: &str, triggers: &'a ChatRepTriggers) -> Option<(i32, &'a str)> {
    let find = |items: &'a [String]| {
        items
            .iter()
            .find(|item| {
                item.chars()
                    .filter(|&ch| ch != '\u{FE0F}')
                    .eq(emoji.chars().filter(|&ch| ch != '\u{FE0F}'))
            })
            .map(String::as_str)
    };
    match (find(&triggers.pos_emojis), find(&triggers.neg_emojis)) {
        (Some(pos), Some(neg)) => Some(if rand::rng().random_range(0..2) == 0 {
            (1, pos)
        } else {
            (-1, neg)
        }),
        (Some(pos), None) => Some((1, pos)),
        (None, Some(neg)) => Some((-1, neg)),
        (None, None) => None,
    }
}

fn find_trigger<'a>(
    text: &str,
    normalized: &str,
    emojis: &'a [String],
    words: &'a [String],
) -> Option<&'a str> {
    emojis
        .iter()
        .find(|emoji| emoji.as_str() == text)
        .or_else(|| {
            words
                .iter()
                .find(|word| !normalized.is_empty() && normalize_trigger_word(word) == normalized)
        })
        .map(String::as_str)
}

fn normalize_trigger_word(s: &str) -> String {
    let trimmed = s.trim();
    if trimmed == "+" || trimmed == "-" {
        return trimmed.to_owned();
    }
    trimmed
        .trim_end_matches(['.', '!', '?', ',', ';'])
        .trim()
        .to_lowercase()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RatingCommandsAction {
    Show,
    Edit {
        is_emoji: bool,
        delta: i32,
        op: TriggerEditOp,
        items: Vec<String>,
    },
    Reset {
        delta: Option<i32>,
    },
    InvalidUsage,
}

/// Parse `/rating_commands` arguments matching @Slov0bot syntax:
/// - `/rating_commands`
/// - `/rating_commands +|- set|add|remove слово, другое слово`
/// - `/rating_commands add|set|remove +|- слово, другое слово` (also accepted for convenience!)
/// - `/rating_commands emoji +|- set|add|remove 👍, 🔥`
/// - `/rating_commands reset [+|-]`
pub fn parse_rating_commands_args(args: &str) -> RatingCommandsAction {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return RatingCommandsAction::Show;
    }

    let mut tokens = trimmed.split_whitespace();
    let Some(first) = tokens.next() else {
        return RatingCommandsAction::Show;
    };

    if first.eq_ignore_ascii_case("reset") {
        let delta = match tokens.next() {
            None => None,
            Some("+") => Some(1),
            Some("-" | "−") => Some(-1),
            Some(_) => return RatingCommandsAction::InvalidUsage,
        };
        return RatingCommandsAction::Reset { delta };
    }

    let (is_emoji, rest_first) = if first.eq_ignore_ascii_case("emoji") {
        let Some(next) = tokens.next() else {
            return RatingCommandsAction::InvalidUsage;
        };
        (true, next)
    } else {
        (false, first)
    };

    let Some(second) = tokens.next() else {
        return RatingCommandsAction::InvalidUsage;
    };

    // Support both `<+|-> <set|add|remove>` and `<set|add|remove> <+|->`
    let (delta, op) = if let (Some(d), Some(o)) = (parse_sign(rest_first), parse_op(second)) {
        (d, o)
    } else if let (Some(o), Some(d)) = (parse_op(rest_first), parse_sign(second)) {
        (d, o)
    } else {
        return RatingCommandsAction::InvalidUsage;
    };

    let remaining: String = tokens.collect::<Vec<_>>().join(" ");
    let items: Vec<String> = remaining
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    if items.is_empty() {
        return RatingCommandsAction::InvalidUsage;
    }

    RatingCommandsAction::Edit {
        is_emoji,
        delta,
        op,
        items,
    }
}

fn parse_sign(s: &str) -> Option<i32> {
    match s {
        "+" => Some(1),
        "-" | "−" => Some(-1),
        _ => None,
    }
}

fn parse_op(s: &str) -> Option<TriggerEditOp> {
    match s.to_lowercase().as_str() {
        "set" => Some(TriggerEditOp::Set),
        "add" => Some(TriggerEditOp::Add),
        "remove" | "del" | "rm" => Some(TriggerEditOp::Remove),
        _ => None,
    }
}

pub fn format_triggers_message(triggers: &ChatRepTriggers, updated_banner: bool) -> String {
    let display = |items: &[String]| {
        if items.is_empty() {
            "нет".to_owned()
        } else {
            items
                .iter()
                .map(|s| escape_html(s))
                .collect::<Vec<_>>()
                .join(", ")
        }
    };
    let prefix = if updated_banner {
        "Настройки рейтинга обновлены.\n\n"
    } else {
        ""
    };
    format!(
        "{prefix}<b>Слова и эмодзи рейтинга</b>\n\n\
         <b>За плюс (+)</b>\n\
         Слова: {}\n\
         Эмодзи: {}\n\n\
         <b>За минус (-)</b>\n\
         Слова: {}\n\
         Эмодзи: {}\n\n\
         <b>Управление (админ)</b>\n\
         Добавить: <code>/rating_commands + add база, топ</code>\n\
         Убрать: <code>/rating_commands - remove кринж</code>\n\
         Заменить список: <code>/rating_commands + set спасибо</code>\n\
         Для эмодзи добавьте <code>emoji</code>: <code>/rating_commands emoji + add 🔥</code>\n\
         Сбросить: <code>/rating_commands reset</code> (или <code>reset +</code> / <code>reset -</code>)",
        display(&triggers.pos_words),
        display(&triggers.pos_emojis),
        display(&triggers.neg_words),
        display(&triggers.neg_emojis),
    )
}

pub fn format_rep_outcome(
    giver_label: &str,
    target_label: &str,
    outcome: &RepChangeOutcome,
) -> Option<String> {
    match outcome {
        RepChangeOutcome::Ignored | RepChangeOutcome::TargetBelowZero => None,
        RepChangeOutcome::Applied {
            giver_balance,
            target_balance,
            delta,
            self_cost,
            ..
        } => {
            let giver = escape_html(giver_label);
            let target = escape_html(target_label);
            if *delta == 1 {
                return Some(format!(
                    "{giver} ({giver_balance}) повысил репутацию {target} ({target_balance})"
                ));
            }
            let points = i64::from(delta.unsigned_abs());
            let unit = plural_ru(points, "очко", "очка", "очков");
            let mut reply = if *delta > 0 {
                format!(
                    "{giver} ({giver_balance}) повысил репутацию «{target}» ({target_balance}) на {points} {unit}."
                )
            } else {
                format!(
                    "{giver} ({giver_balance}) снял {points} {unit} у «{target}» ({target_balance})."
                )
            };
            if *self_cost > 0 {
                let unit = plural_ru(i64::from(*self_cost), "очко", "очка", "очков");
                reply.push_str(&format!(
                    " С баланса отправителя списал {self_cost} {unit}."
                ));
            }
            Some(reply)
        }
        RepChangeOutcome::Cooldown { remaining_secs } => Some(format!(
            "Следующая оценка через {}.",
            format_ru_duration_accusative(*remaining_secs)
        )),
        RepChangeOutcome::InsufficientSelfBalance {
            giver_balance,
            required,
        } => {
            let unit = plural_ru(i64::from(*required), "очко", "очка", "очков");
            Some(format!(
                "На эту оценку нужно {required} {unit}. У вас {giver_balance}."
            ))
        }
    }
}

pub fn format_leaderboard(chat_title: &str, entries: &[RatingEntry]) -> String {
    if entries.is_empty() {
        return "Рейтинг пока пуст. Ответьте «+» или оценкой вроде <code>3/10</code> на любое сообщение в чате.".to_owned();
    }
    let mut out = format!("<b>Рейтинг {}</b>\n\n", escape_html(chat_title));
    for (idx, e) in entries.iter().enumerate() {
        out.push_str(&format!(
            "{}. {} — {}\n",
            idx + 1,
            escape_html(&e.display_name()),
            e.balance
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_triggers() -> ChatRepTriggers {
        ChatRepTriggers {
            pos_words: vec!["+".into(), "база".into(), "мое почтение".into()],
            neg_words: vec!["-".into(), "кринж".into(), "баян".into()],
            pos_emojis: vec!["👍".into(), "🔥".into()],
            neg_emojis: vec!["👎".into(), "🤮".into()],
        }
    }

    #[test]
    fn matches_numbers_words_and_emojis() {
        let t = sample_triggers();
        assert_eq!(match_rep_trigger("+", &t, 10).map(|x| x.0), Some(1));
        assert_eq!(match_rep_trigger("-", &t, 10).map(|x| x.0), Some(-1));
        assert_eq!(match_rep_trigger("5/10", &t, 10).map(|x| x.0), Some(5));
        assert_eq!(match_rep_trigger("+3/10", &t, 10).map(|x| x.0), Some(3));
        assert_eq!(match_rep_trigger("-10/10", &t, 10).map(|x| x.0), Some(-10));
        assert_eq!(match_rep_trigger("1/10", &t, 10).map(|x| x.0), Some(1));
        assert_eq!(match_rep_trigger("-1/10", &t, 10).map(|x| x.0), Some(-1));
        for ignored in ["5", "-10", "+2", "1", "0", "0/10", "11/10", "3/5", "3/10!"] {
            assert_eq!(match_rep_trigger(ignored, &t, 10), None, "{ignored}");
        }
        assert_eq!(match_rep_trigger("6/10", &t, 5), None);
        assert_eq!(match_rep_trigger("База!", &t, 10).map(|x| x.0), Some(1));
        assert_eq!(match_rep_trigger("Кринж.", &t, 10).map(|x| x.0), Some(-1));
        assert_eq!(match_rep_trigger("👍", &t, 10).map(|x| x.0), Some(1));
        assert_eq!(match_rep_trigger("🤮", &t, 10).map(|x| x.0), Some(-1));
    }

    #[test]
    fn matches_either_sign_when_both_are_configured() {
        let mut triggers = sample_triggers();
        triggers.neg_words.push("база".into());
        triggers.neg_emojis.push("👍".into());
        for (text, trigger) in [("База!", "база"), ("👍", "👍")] {
            assert_eq!(
                match_rep_trigger_with(text, &triggers, 10, || true),
                Some((1, trigger.into()))
            );
            assert_eq!(
                match_rep_trigger_with(text, &triggers, 10, || false),
                Some((-1, trigger.into()))
            );
        }
    }

    #[test]
    fn parses_rating_commands_both_orders() {
        assert_eq!(
            parse_rating_commands_args("+ add кайф, годно"),
            RatingCommandsAction::Edit {
                is_emoji: false,
                delta: 1,
                op: TriggerEditOp::Add,
                items: vec!["кайф".into(), "годно".into()],
            }
        );
        assert_eq!(
            parse_rating_commands_args("add - душнила"),
            RatingCommandsAction::Edit {
                is_emoji: false,
                delta: -1,
                op: TriggerEditOp::Add,
                items: vec!["душнила".into()],
            }
        );
        assert_eq!(
            parse_rating_commands_args("emoji + set 👍, 🔥"),
            RatingCommandsAction::Edit {
                is_emoji: true,
                delta: 1,
                op: TriggerEditOp::Set,
                items: vec!["👍".into(), "🔥".into()],
            }
        );
        assert_eq!(
            parse_rating_commands_args("reset -"),
            RatingCommandsAction::Reset { delta: Some(-1) }
        );
    }

    #[test]
    fn formats_triggers_message_with_escaped_html() {
        let mut t = sample_triggers();
        t.pos_words.push("<ток> & ок".into());
        t.neg_emojis.clear();
        let html = format_triggers_message(&t, true);
        assert!(html.starts_with("Настройки рейтинга обновлены."));
        assert!(html.contains("&lt;ток&gt; &amp; ок"));
        assert!(html.contains("Эмодзи: нет"));
        assert!(html.contains("<code>/rating_commands + add база, топ</code>"));
    }
}
