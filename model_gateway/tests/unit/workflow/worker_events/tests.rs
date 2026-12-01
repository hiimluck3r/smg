use super::imported_chat_template;

#[tokio::test]
async fn an_import_uses_a_shared_card_template_then_the_receiving_gateways_override() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("owner.jinja");
    let owner = file.to_str().unwrap();
    let local = Some("receiver.jinja");
    assert_eq!(
        imported_chat_template(Some(owner), local).await.as_deref(),
        local
    );
    assert_eq!(
        imported_chat_template(Some(owner), None).await.as_deref(),
        Some(owner)
    );
    std::fs::write(&file, "shared template").unwrap();
    assert_eq!(
        imported_chat_template(Some(owner), local).await.as_deref(),
        Some(owner)
    );
    assert_eq!(imported_chat_template(None, local).await.as_deref(), local);
}
