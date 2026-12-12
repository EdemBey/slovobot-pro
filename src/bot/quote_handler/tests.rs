use super::pack_helpers::{
    build_default_pack_title, extract_emoji_list, is_caption_empty_or_emoji_only, make_pack_name,
    parse_pack_name_arg, parse_rename_args, sanitize_custom_pack_title,
};
use super::pack_import::sanitize_import_pack_title;
use super::qtop::{StickerTopFilter, format_ru_uses, parse_qtop_filter};

#[test]
fn builds_valid_telegram_sticker_pack_names() {
    let name = make_pack_name(-1001234567890, 1, "slovobot_pro_bot");
    assert!(name.len() <= 64);
    assert!(name.starts_with("g1001234567890_p1_by_"));
    assert!(!name.contains('-'));
    assert!(!name.contains("__"));
}

#[test]
fn default_pack_title_never_exceeds_64_chars() {
    let title = build_default_pack_title(
        "Очень длинное название группы с разными словами и цифрами 2026 года",
        12,
        "super_long_slovobot_pro_bot",
    );
    assert!(!title.is_empty());
    assert!(title.chars().count() <= 64);
}

#[test]
fn extracts_valid_emoji_list_and_rejects_plain_text() {
    let list = extract_emoji_list("🔥 тест 😂👨‍👩‍👧‍👦 🇷🇺 🔥", Some("👍🏽"), "💜");
    assert_eq!(list, vec!["🔥", "😂", "👨‍👩‍👧‍👦", "🇷🇺", "👍🏽"]);

    let fallback = extract_emoji_list("просто текст без эмодзи", None, "🗿");
    assert_eq!(fallback, vec!["🗿"]);

    // Cap at 20 emojis
    let many = "😀😁😂🤣😃😄😅😆😉😊😋😎😍😘🥰😗😙😚☺🙂🤗🤩🤔🤨😐";
    assert_eq!(extract_emoji_list(many, None, "💜").len(), 20);
}

#[test]
fn parses_rename_args_and_validates_title_length() {
    assert_eq!(
        parse_rename_args("#2 Лучшие перлы"),
        (Some(2), "Лучшие перлы")
    );
    assert_eq!(
        parse_rename_args("2026 цитаты чата"),
        (None, "2026 цитаты чата")
    );
    assert!(sanitize_custom_pack_title("   ").is_err());
    assert!(sanitize_custom_pack_title(&"А".repeat(65)).is_err());
    assert_eq!(
        sanitize_custom_pack_title("  Перлы\nчата  ").unwrap(),
        "Перлы чата"
    );
}

#[test]
fn detects_emoji_only_captions() {
    assert!(is_caption_empty_or_emoji_only(None));
    assert!(is_caption_empty_or_emoji_only(Some("   ")));
    assert!(is_caption_empty_or_emoji_only(Some("😂🔥")));
    assert!(!is_caption_empty_or_emoji_only(Some("😂 смешно")));
}

#[test]
fn parses_sticker_pack_links_and_short_names() {
    assert_eq!(
        parse_pack_name_arg("https://t.me/addstickers/MyPack_by_slovobot"),
        Some("MyPack_by_slovobot".to_owned())
    );
    assert_eq!(
        parse_pack_name_arg("t.me/addstickers/QuotLy_123?start=1"),
        Some("QuotLy_123".to_owned())
    );
    assert_eq!(
        parse_pack_name_arg("g100123_p1_by_testbot"),
        Some("g100123_p1_by_testbot".to_owned())
    );
    assert_eq!(parse_pack_name_arg("https://t.me/addemoji/CustomSet"), None);
    assert_eq!(parse_pack_name_arg("123invalid"), None);
    assert_eq!(parse_pack_name_arg(""), None);
}

#[test]
fn parses_qtop_filters_and_formats_russian_usage_counts() {
    assert_eq!(parse_qtop_filter(""), StickerTopFilter::All);
    assert_eq!(parse_qtop_filter("7d"), StickerTopFilter::Days7);
    assert_eq!(parse_qtop_filter("неделя"), StickerTopFilter::Days7);
    assert_eq!(parse_qtop_filter("30d"), StickerTopFilter::Days30);
    assert_eq!(parse_qtop_filter("pack"), StickerTopFilter::ChatPacks);
    assert_eq!(parse_qtop_filter("packs"), StickerTopFilter::Packs);

    assert_eq!(format_ru_uses(1), "1 раз");
    assert_eq!(format_ru_uses(2), "2 раза");
    assert_eq!(format_ru_uses(4), "4 раза");
    assert_eq!(format_ru_uses(5), "5 раз");
    assert_eq!(format_ru_uses(12), "12 раз");
    assert_eq!(format_ru_uses(23), "23 раза");
}

#[test]
fn sanitizes_imported_pack_titles() {
    let t = sanitize_import_pack_title("  Перлы\nиз QuotLy  ", "Чат", 2, "mybot");
    assert_eq!(t, "Перлы из QuotLy");
    let long = sanitize_import_pack_title(&"Б".repeat(80), "Чат", 1, "mybot");
    assert_eq!(long.chars().count(), 64);
    let fallback = sanitize_import_pack_title("   ", "Чат", 1, "mybot");
    assert!(fallback.contains("Чат"));
}

#[test]
fn image_document_card_does_not_duplicate_rendered_media() {
    use super::render::document_card_duplicates_media;
    use crate::render::QuoteSpecialCard;

    let doc = |name: &str, mime: Option<&str>, thumbnail: Option<&str>| {
        Some(QuoteSpecialCard::Document {
            file_name: name.to_owned(),
            size_bytes: 204_800,
            mime: mime.map(str::to_owned),
            thumbnail_file_id: thumbnail.map(str::to_owned),
        })
    };

    // A picture sent as a file renders as media whether it came from the Telegram
    // thumbnail (the usual case) or from the file itself; the card would repeat it.
    for card in [
        doc("photo.jpg", Some("image/jpeg"), Some("thumb_123")),
        doc("photo.jpg", Some("image/jpeg"), None),
        doc("IMG_0042.HEIC", Some("image/heic"), Some("thumb_124")),
        doc(
            "scan.png",
            Some("application/octet-stream"),
            Some("thumb_125"),
        ),
        doc("scan.webp", None, None),
    ] {
        assert!(
            document_card_duplicates_media(true, card.as_ref()),
            "{card:?}"
        );
    }
    // Other files keep the card next to their thumbnail: it names the file and type.
    for card in [
        doc("report.pdf", Some("application/pdf"), Some("thumb_126")),
        doc("clip.mp4", Some("video/mp4"), Some("thumb_127")),
        doc("photo.jpg.zip", Some("application/zip"), Some("thumb_128")),
    ] {
        assert!(
            !document_card_duplicates_media(true, card.as_ref()),
            "{card:?}"
        );
    }
    // Without rendered media the card is the file's only representation.
    assert!(!document_card_duplicates_media(
        false,
        doc("photo.jpg", Some("image/jpeg"), Some("thumb_123")).as_ref()
    ));
    // Other special cards are never suppressed by rendered media.
    let voice = Some(QuoteSpecialCard::Voice {
        duration_secs: 5,
        seed: 1,
    });
    assert!(!document_card_duplicates_media(true, voice.as_ref()));
    assert!(!document_card_duplicates_media(true, None));
}
