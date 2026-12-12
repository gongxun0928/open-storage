use super::{MountServiceClient, config, create, start};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};

async fn expect(req: RequestBuilder, status: u16) -> Value {
    let resp = req.send().await.unwrap();
    let actual = resp.status();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(actual, status, "{body}");
    if status >= 400 {
        assert!(body["error"]["code"].is_string(), "{body}");
        assert!(body["error"]["message"].is_string(), "{body}");
    }
    body
}

#[tokio::test]
async fn admission_and_management() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.http_addr = Some("127.0.0.1:0".parse().unwrap());
    cfg.http_token.0 = "jobs".into();
    cfg.http_mounts = vec!["ds".into(), "absent".into()];
    cfg.metastore_addrs.clear(); // keep jobs active until explicitly cancelled
    let h = start(cfg.clone()).await.unwrap();
    let base = format!("http://{}/api/v1", h.http_addr().unwrap());
    let client = Client::builder().no_proxy().build().unwrap();
    let get = |suffix: &str| client.get(format!("{base}/{suffix}")).bearer_auth("jobs");
    let post = |suffix: &str| client.post(format!("{base}/{suffix}")).bearer_auth("jobs");
    let submit = |path: &str| {
        post("load")
            .json(&json!({"path":path}))
            .header("idempotency-key", "one")
    };
    let mut mounts = MountServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    mounts.create_mount(create("ds")).await.unwrap();

    assert_eq!(
        expect(client.get(format!("{base}/jobs")), 401).await["error"]["code"],
        "UNAUTHENTICATED"
    );
    expect(client.post(format!("{base}/load")).bearer_auth("test"), 401).await;
    for p in [
        "/", "ds/train", "/ds/../", "/ds/./x", "//ds", "/ds//x", "/ds/\0",
    ] {
        expect(submit(p), 400).await;
    }
    expect(post("load").body("bad JSON"), 415).await;
    expect(
        post("load")
            .header("content-type", "application/json")
            .body("{"),
        400,
    )
    .await;
    expect(
        post("free").json(&json!({"path":"/ds", "recursive":null})),
        400,
    )
    .await;
    expect(post("load").json(&json!({"path":"a".repeat(65536)})), 413).await;
    expect(post("load").json(&json!({"path":"/ds", "replicas":0})), 400).await;
    expect(post("load").json(&json!({"path":"/ds", "replicas":2})), 400).await;
    expect(post("free").json(&json!({"path":"/ds", "replicas":1})), 400).await;
    expect(
        post("load").json(&json!({"path":"/ds", "max_bytes":1})),
        400,
    )
    .await;
    expect(submit("/other/data"), 403).await;
    assert_eq!(
        expect(submit("/absent"), 404).await["error"]["code"],
        "MOUNT_NOT_FOUND"
    );
    assert_eq!(
        expect(get("jobs/123"), 404).await["error"]["code"],
        "JOB_NOT_FOUND"
    );
    expect(get("jobs/bad"), 400).await;
    expect(get("jobs?state=bad"), 400).await;
    expect(get("jobs?limit=0"), 400).await;
    expect(get("load"), 405).await;
    expect(get("missing"), 404).await;

    let (a, b) = tokio::join!(
        expect(submit("/ds/train/"), 202),
        expect(submit("/ds/train"), 202)
    );
    for j in [a, b] {
        assert_eq!(j["job_id"], "1");
        assert_eq!(j["path"], "/ds/train");
        assert_eq!(j["recursive"], true);
        assert_eq!(j["stats"], json!({"completed_bytes":0}));
        assert_eq!(j["replicas"], 1);
        assert_eq!(j["status_url"], "/api/v1/jobs/1");
    }
    assert_eq!(
        expect(submit("/ds/other"), 409).await["error"]["code"],
        "IDEMPOTENCY_KEY_CONFLICT"
    );
    let free = |path: &str| post("free").json(&json!({"path":path}));
    assert_eq!(
        expect(free("/ds/train/sub"), 409).await["error"]["code"],
        "JOB_CONFLICT"
    );
    expect(free("/ds"), 409).await;
    assert_eq!(expect(free("/ds/train2"), 202).await["job_id"], "2");
    for _ in 0..2 {
        assert_eq!(
            expect(post("jobs/1/cancel"), 200).await["state"],
            "CANCELLED"
        );
    }
    assert_eq!(expect(free("/ds/train"), 202).await["job_id"], "3");
    let page = expect(get("jobs?kind=FREE&limit=1"), 200).await;
    assert_eq!(page["jobs"][0]["job_id"], "3");
    assert_eq!(page["next_before"], "3");
    let page = expect(get("jobs?kind=FREE&limit=1&before=3"), 200).await;
    assert_eq!(page["jobs"][0]["job_id"], "2");
    assert_eq!(page["next_before"], Value::Null);
    let page = expect(get("jobs?kind=LOAD&state=CANCELLED"), 200).await;
    assert_eq!(page["jobs"], json!([expect(get("jobs/1"), 200).await]));
    h.shutdown().await.unwrap();

    let h = start(cfg.clone()).await.unwrap();
    let url = format!("http://{}/api/v1/load", h.http_addr().unwrap());
    let saved = expect(
        client
            .post(url)
            .bearer_auth("jobs")
            .header("idempotency-key", "one")
            .json(&json!({"path":"/ds/train"})),
        202,
    )
    .await;
    assert_eq!(saved["job_id"], "1");
    assert_eq!(saved["state"], "CANCELLED");
    h.shutdown().await.unwrap();

    cfg.http_mounts = vec!["other".into()];
    let h = start(cfg).await.unwrap();
    let url = format!("http://{}/api/v1/jobs", h.http_addr().unwrap());
    assert_eq!(
        expect(client.get(&url).bearer_auth("jobs"), 200).await["jobs"],
        json!([])
    );
    expect(client.get(format!("{url}/1")).bearer_auth("jobs"), 403).await;
    expect(
        client.post(format!("{url}/2/cancel")).bearer_auth("jobs"),
        403,
    )
    .await;
    h.shutdown().await.unwrap();
}

#[tokio::test]
async fn external_listener_requires_a_token() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.http_addr = Some("0.0.0.0:0".parse().unwrap());
    assert!(matches!(
        start(cfg).await,
        Err(open_common::Error::InvalidArgument(_))
    ));
}

#[test]
fn old_snapshot_preserves_jobs_without_inventing_bytes() {
    use crate::state::Placement;
    use std::collections::{BTreeMap, BTreeSet};
    let mut record =
        open_job::JobRecord::pending(open_job::JobKind::Load, 1, "train".into(), true, 1, 0);
    record.job_id = 7;
    record.state = open_job::JobState::Succeeded;
    let legacy = (
        3u8,
        None::<open_common::SlotTable>,
        BTreeMap::from([(7u64, record.clone())]),
        BTreeMap::<String, u64>::new(),
        BTreeSet::<u64>::new(),
    );
    let mut bytes = bincode::serialize(&legacy).unwrap();
    for _ in 0..2 {
        let placement: Placement = bincode::deserialize(&bytes).unwrap();
        assert_eq!(placement.jobs[&7].record, record);
        assert_eq!(placement.jobs[&7].completed_bytes, None);
        bytes = bincode::serialize(&placement).unwrap();
    }
}
