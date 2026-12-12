//! `synck ls`, `cat`: reading a served repository without a clone.

use std::sync::Arc;

use axum::http::Method;
use serde_json::json;
use synck_server::tokens::{self, Access};
use synck_server::{Server, router};
use synck_sync::{Capabilities, ProposalRecord, SubmitResult, decode};
use synck_vcs::object::Object;
use synck_vcs::types::{EventContent, EventProposal, ItemId, ObjectId};

use super::clients::{json, ok, start};
use super::common::{pack, send, submit_result, upload_as, wire};

#[tokio::test]
async fn remote_cat_renders_a_chat_with_an_ai_message() {
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_server::init(&state).unwrap();
    let origin = parent.path().join("origin");
    let repo_id = synck_local::init(&origin, "owner").await.unwrap();
    std::fs::write(origin.join("brief.txt"), "first draft\n").unwrap();
    ok(&origin, "", &["commit", "-m", "Add the brief"]);
    let token = tokens::add(&state, "agent", Access::Write, &[repo_id.clone()]).unwrap();

    // An assistant commits a chat holding its own message.
    let chat = ItemId::new();
    let body = "Here is the summary.";
    let body_object = Object::new(body.as_bytes()).unwrap();
    let events: Vec<EventProposal> = [
        json!({"item_id": chat, "event_type": "CHAT::CREATE",
               "create_item": {"item_type": "CHAT"}, "set_metadata": {"title": "Brief review"}}),
        json!({"item_id": chat, "event_type": "CHAT::SET_PROFILE",
               "set_metadata": {"chat_kind": "ROOM"}}),
        json!({"item_id": chat, "event_type": "CHAT::MESSAGE::CREATE",
               "set_metadata": {"meta": {"assistant_id": "a1", "ai_run_id": "run-1"}},
               "set_content": EventContent::body(body_object.id(), body_object.payload().len() as u64)}),
    ]
    .into_iter()
    .map(|fields| EventProposal::from_fields(fields).unwrap())
    .collect();
    let mut objects: Vec<(ObjectId, Vec<u8>)> =
        vec![(body_object.id(), body_object.payload().to_vec())];
    for event in &events {
        let metadata = event.set_metadata.as_ref().unwrap().payload().unwrap();
        objects.push((metadata.id(), metadata.payload().to_vec()));
    }
    {
        let router = router(Arc::new(Server::open(&state, &[origin.clone()]).unwrap()));
        let sync = format!("/v2/repositories/{}/sync", repo_id.as_str());
        let (_, body) = send(
            &router,
            Method::GET,
            &format!("{sync}/capabilities"),
            &token,
            vec![],
        )
        .await;
        let capabilities: Capabilities = decode(&body).unwrap();
        let objects: Vec<(ObjectId, &[u8])> = objects
            .iter()
            .map(|(id, bytes)| (id.clone(), &bytes[..]))
            .collect();
        let (status, _) = send(
            &router,
            Method::PUT,
            &format!("{sync}/objects"),
            &token,
            pack(&objects),
        )
        .await;
        assert!(status.is_success());
        let records = events.into_iter().map(ProposalRecord::Item).collect();
        let (pages, request) = upload_as(
            &capabilities.latest.repository,
            "chat",
            records,
            "assistant:a1",
        );
        for page in &pages {
            let uri = format!("{sync}/uploads/chat/pages/{}", page.offset);
            send(&router, Method::PUT, &uri, &token, wire(page)).await;
        }
        let (_, body) = send(
            &router,
            Method::POST,
            &format!("{sync}/proposals"),
            &token,
            wire(&request),
        )
        .await;
        assert!(matches!(
            submit_result(&body),
            SubmitResult::Accepted { .. }
        ));
    }

    let (_running, address) = start(&state, &[origin.clone()], "127.0.0.1:0".parse().unwrap());
    let url = format!("http://{address}/v2/repositories/{}", repo_id.as_str());
    let here = parent.path();
    let listing = json(here, &token, &["ls", &url]);
    let paths: Vec<&str> = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, [".synckignore", "brief.txt", chat.as_str()]);
    assert_eq!(
        ok(here, &token, &["cat", &format!("{url}/brief.txt")]),
        "first draft\n"
    );

    let shown: serde_json::Value =
        serde_json::from_str(&ok(here, &token, &["cat", &format!("{url}/{chat}")])).unwrap();
    let message = &shown["item"]["subitems"][0];
    assert_eq!(message["body"], body);
    assert_eq!(message["sender_id"], "assistant:a1");
}
