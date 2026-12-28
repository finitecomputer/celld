use super::*;
use object_store::memory::InMemory;

const KEY: [u8; 32] = [1; 32];

/// The bucket, the counter's bucket, and a store over them.
struct World {
    bucket: Arc<InMemory>,
    counter: Arc<InMemory>,
}

impl World {
    fn new() -> World {
        // A commit's leader runs on a task of the process's runtime.
        crate::container::tests::rt();
        World { bucket: Arc::new(InMemory::new()), counter: Arc::new(InMemory::new()) }
    }

    /// A process's store: a fresh one reads the bucket from its counter.
    fn store(&self) -> SealedStore {
        SealedStore::new(
            self.bucket.clone(),
            self.bucket.clone(),
            self.counter.clone(),
            Path::from("homes/test"),
            root_of("fleet/"),
            MasterKey::new(KEY),
        )
    }

    async fn raw(&self, name: &str) -> Bytes {
        self.bucket.get(&Path::from(name)).await.unwrap().bytes().await.unwrap()
    }

    async fn every_object(&self) -> Vec<(Path, Bytes)> {
        let metas: Vec<ObjectMeta> = self.bucket.list(None).try_collect().await.unwrap();
        let mut all = Vec::new();
        for meta in metas {
            all.push((meta.location.clone(), self.bucket.get(&meta.location).await.unwrap().bytes().await.unwrap()));
        }
        all
    }
}

fn sealed(error: &Error) -> Option<&SealError> {
    match error {
        Error::Generic { source, .. } => source.downcast_ref::<SealError>(),
        _ => None,
    }
}

fn p(name: &str) -> Path {
    Path::from(name)
}

async fn read(store: &SealedStore, name: &str) -> object_store::Result<Bytes> {
    store.get(&p(name)).await?.bytes().await
}

async fn counter_seq(world: &World) -> u64 {
    let store = world.store();
    store.read_counter().await.unwrap().map_or(0, |(record, _)| record.seq)
}

#[tokio::test]
async fn every_call_round_trips_and_the_bucket_holds_only_ciphertext() {
    let world = World::new();
    let store = world.store();
    let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::ContentType, "text/plain".into());
    attributes.insert(Attribute::Metadata("celld-r2".into()), "{\"secret\":\"custom metadata\"}".into());
    store
        .put_opts(&p("fleet/r2/b/notes.txt"), PutPayload::from_static(b"a private note"), PutOptions { attributes: attributes.clone(), ..PutOptions::default() })
        .await
        .unwrap();
    store.put(&p("fleet/cells/a/ltx/1"), Bytes::from(big.clone()).into()).await.unwrap();
    store.put(&p("fleet/cells/a/ltx/e1/2"), PutPayload::from_static(b"")).await.unwrap();

    assert_eq!(read(&store, "fleet/r2/b/notes.txt").await.unwrap(), "a private note");
    let got = store.get(&p("fleet/r2/b/notes.txt")).await.unwrap();
    assert_eq!(got.attributes, attributes);
    assert_eq!(read(&store, "fleet/cells/a/ltx/1").await.unwrap(), big);
    assert_eq!(read(&store, "fleet/cells/a/ltx/e1/2").await.unwrap(), "");
    let range = store.get_range(&p("fleet/cells/a/ltx/1"), 65_530..131_080).await.unwrap();
    assert_eq!(range, big[65_530..131_080]);
    let suffix = store.get_opts(&p("fleet/cells/a/ltx/1"), GetOptions { range: Some(GetRange::Suffix(10)), ..GetOptions::default() }).await.unwrap();
    assert_eq!(suffix.range, 199_990..200_000);
    assert_eq!(suffix.bytes().await.unwrap(), big[199_990..]);
    let head = store.head(&p("fleet/cells/a/ltx/1")).await.unwrap();
    assert_eq!(head.size, 200_000);

    let listed: Vec<ObjectMeta> = store.list(Some(&p("fleet/cells/a/ltx"))).try_collect().await.unwrap();
    assert_eq!(listed.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(), ["fleet/cells/a/ltx/1", "fleet/cells/a/ltx/e1/2"]);
    let delimited = store.list_with_delimiter(Some(&p("fleet/cells/a/ltx"))).await.unwrap();
    assert_eq!(delimited.objects.len(), 1);
    assert_eq!(delimited.common_prefixes, [p("fleet/cells/a/ltx/e1")]);
    let page = store
        .list_paginated(Some("fleet/"), PaginatedListOptions { max_keys: Some(2), ..PaginatedListOptions::default() })
        .await
        .unwrap();
    assert_eq!(page.result.objects.len(), 2);
    let rest = store
        .list_paginated(Some("fleet/"), PaginatedListOptions { max_keys: Some(2), page_token: page.page_token, ..PaginatedListOptions::default() })
        .await
        .unwrap();
    assert_eq!(rest.result.objects.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(), ["fleet/r2/b/notes.txt"]);
    assert_eq!(rest.page_token, None);

    store.copy(&p("fleet/r2/b/notes.txt"), &p("fleet/r2/b/copy.txt")).await.unwrap();
    assert_eq!(read(&store, "fleet/r2/b/copy.txt").await.unwrap(), "a private note");
    assert!(matches!(store.copy_if_not_exists(&p("fleet/r2/b/notes.txt"), &p("fleet/r2/b/copy.txt")).await, Err(Error::AlreadyExists { .. })));
    store.delete(&p("fleet/r2/b/copy.txt")).await.unwrap();
    assert!(matches!(store.get(&p("fleet/r2/b/copy.txt")).await, Err(Error::NotFound { .. })));
    store.delete(&p("fleet/r2/b/never")).await.unwrap();

    let mut upload = store.put_multipart(&p("fleet/r2/b/big")).await.unwrap();
    let parts: Vec<Vec<u8>> = (0..3).map(|i| vec![i as u8; 6 << 20]).collect();
    for part in &parts {
        upload.put_part(part.clone().into()).await.unwrap();
    }
    upload.complete().await.unwrap();
    assert_eq!(read(&store, "fleet/r2/b/big").await.unwrap(), parts.concat());

    // Nothing the store was given is in the bucket in the clear.
    for (path, bytes) in world.every_object().await {
        for needle in [b"a private note".as_slice(), b"custom metadata", b"text/plain"] {
            assert!(!bytes.windows(needle.len()).any(|w| w == needle), "{path} holds plaintext");
        }
        let meta = world.bucket.get(&path).await.unwrap();
        assert!(meta.attributes.is_empty(), "{path} carries attributes in the clear");
    }
}

#[tokio::test]
async fn a_restart_reads_the_last_commit_from_the_counter() {
    let world = World::new();
    {
        let store = world.store();
        for i in 0..10 {
            store.put(&p(&format!("fleet/cells/c{i}/own.json")), Bytes::from(format!("owner {i}")).into()).await.unwrap();
        }
        store.delete(&p("fleet/cells/c3/own.json")).await.unwrap();
    }
    let store = world.store();
    let listed: Vec<ObjectMeta> = store.list(Some(&p("fleet/cells"))).try_collect().await.unwrap();
    assert_eq!(listed.len(), 9);
    assert_eq!(read(&store, "fleet/cells/c7/own.json").await.unwrap(), "owner 7");
    assert!(matches!(store.get(&p("fleet/cells/c3/own.json")).await, Err(Error::NotFound { .. })));
    store.put(&p("fleet/cells/c3/own.json"), PutPayload::from_static(b"again")).await.unwrap();
    assert_eq!(read(&world.store(), "fleet/cells/c3/own.json").await.unwrap(), "again");
}

#[tokio::test]
async fn conditional_writes_keep_their_meaning() {
    let world = World::new();
    let store = world.store();
    let name = p("fleet/cells/a/own.json");
    let first = store.put_opts(&name, PutPayload::from_static(b"1"), PutMode::Create.into()).await.unwrap();
    assert!(matches!(store.put_opts(&name, PutPayload::from_static(b"2"), PutMode::Create.into()).await, Err(Error::AlreadyExists { .. })));
    let stale = UpdateVersion { e_tag: Some("not it".into()), version: None };
    assert!(matches!(store.put_opts(&name, PutPayload::from_static(b"2"), PutMode::Update(stale).into()).await, Err(Error::Precondition { .. })));
    let current = UpdateVersion { e_tag: first.e_tag.clone(), version: first.version.clone() };
    let second = store.put_opts(&name, PutPayload::from_static(b"2"), PutMode::Update(current.clone()).into()).await.unwrap();
    assert_ne!(second.e_tag, first.e_tag);
    assert!(matches!(store.put_opts(&name, PutPayload::from_static(b"3"), PutMode::Update(current).into()).await, Err(Error::Precondition { .. })));
    let unmet = GetOptions { if_match: first.e_tag.clone(), ..GetOptions::default() };
    assert!(matches!(store.get_opts(&name, unmet).await, Err(Error::Precondition { .. })));
    assert_eq!(read(&store, "fleet/cells/a/own.json").await.unwrap(), "2");
}

// Goal: an older version of this home's own put back in the bucket is
// believed, logged: it opens under the home's key, which a cut-short write
// of the home's own does too, and strict anti-rollback is a team question
// (FIN-622). The index then names it, committed.
#[tokio::test]
async fn an_older_version_put_back_is_believed_as_the_homes_own() {
    let world = World::new();
    let store = world.store();
    let name = "fleet/cells/a/own.json";
    store.put(&p(name), PutPayload::from_static(b"epoch 1")).await.unwrap();
    let older = world.raw(name).await;
    store.put(&p(name), PutPayload::from_static(b"epoch 2")).await.unwrap();
    // Whoever holds the bucket puts the older object back.
    world.bucket.put(&p(name), older.into()).await.unwrap();
    assert_eq!(read(&store, name).await.unwrap(), "epoch 1");
    assert_eq!(read(&world.store(), name).await.unwrap(), "epoch 1", "a restart reads what was adopted");
}

#[tokio::test]
async fn a_changed_byte_is_refused() {
    let world = World::new();
    let store = world.store();
    let name = "fleet/r2/b/k";
    store.put(&p(name), PutPayload::from_static(b"some bytes")).await.unwrap();
    let mut bytes = world.raw(name).await.to_vec();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    world.bucket.put(&p(name), bytes.into()).await.unwrap();
    // A fresh process, whose index is the counter's (its ETag is the old one).
    let fresh = world.store();
    let refused = read(&fresh, name).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Tampered { .. })), "{refused}");
}

#[tokio::test]
async fn a_hidden_commit_refuses_the_start() {
    let world = World::new();
    let store = world.store();
    for i in 0..4 {
        store.put(&p(&format!("fleet/k{i}")), PutPayload::from_static(b"x")).await.unwrap();
    }
    assert_eq!(counter_seq(&world).await, 4);
    world.bucket.delete(&store.journal_path(2)).await.unwrap();
    let refused = world.store().head(&p("fleet/k0")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::History(_))), "{refused}");
}

#[tokio::test]
async fn a_bucket_rolled_back_whole_is_refused() {
    let world = World::new();
    let store = world.store();
    store.put(&p("fleet/k"), PutPayload::from_static(b"1")).await.unwrap();
    let then = world.every_object().await;
    store.put(&p("fleet/k"), PutPayload::from_static(b"2")).await.unwrap();
    store.put(&p("fleet/j"), PutPayload::from_static(b"3")).await.unwrap();
    // The whole bucket as it was, every object of it, and nothing newer.
    let now: Vec<ObjectMeta> = world.bucket.list(None).try_collect().await.unwrap();
    for meta in now {
        world.bucket.delete(&meta.location).await.unwrap();
    }
    for (path, bytes) in then {
        world.bucket.put(&path, bytes.into()).await.unwrap();
    }
    let refused = world.store().head(&p("fleet/k")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::History(_))), "{refused}");
}

#[tokio::test]
async fn a_second_writer_never_wins() {
    let world = World::new();
    world.store().put(&p("fleet/base"), PutPayload::from_static(b"0")).await.unwrap();
    let a = world.store();
    let b = world.store();
    // Both have read the bucket at the same commit.
    a.head(&p("fleet/base")).await.unwrap();
    b.head(&p("fleet/base")).await.unwrap();
    a.put(&p("fleet/a"), PutPayload::from_static(b"a")).await.unwrap();
    let fenced = b.put(&p("fleet/b"), PutPayload::from_static(b"b")).await.unwrap_err();
    assert!(matches!(sealed(&fenced), Some(SealError::Fenced(_))), "{fenced}");
    // Fenced for good: not even a read, which would be stale.
    assert!(matches!(sealed(&b.head(&p("fleet/a")).await.unwrap_err()), Some(SealError::Fenced(_))));
    // The first writer goes on, and a fresh process sees its writes alone.
    a.put(&p("fleet/a2"), PutPayload::from_static(b"a2")).await.unwrap();
    let fresh = world.store();
    assert_eq!(read(&fresh, "fleet/a").await.unwrap(), "a");
    assert!(matches!(fresh.get(&p("fleet/b")).await, Err(Error::NotFound { .. })));

    // A second writer to the same object is stopped: the bucket refuses its
    // write, the other's version opens under the key (a process of the same
    // home), and its commit adopting it finds the counter moved.
    let c = world.store();
    c.head(&p("fleet/a")).await.unwrap();
    fresh.put(&p("fleet/a"), PutPayload::from_static(b"fresh")).await.unwrap();
    let refused = c.put(&p("fleet/a"), PutPayload::from_static(b"c")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Fenced(_))), "{refused}");
    assert_eq!(read(&world.store(), "fleet/a").await.unwrap(), "fresh");
}

#[tokio::test]
async fn a_bucket_with_history_and_no_counter_is_refused() {
    let world = World::new();
    world.store().put(&p("fleet/k"), PutPayload::from_static(b"1")).await.unwrap();
    world.counter.delete(&p("homes/test")).await.unwrap();
    let refused = world.store().head(&p("fleet/k")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::History(_))), "{refused}");
}

#[tokio::test]
async fn another_key_opens_nothing() {
    let world = World::new();
    world.store().put(&p("fleet/k"), PutPayload::from_static(b"1")).await.unwrap();
    let other = SealedStore::new(world.bucket.clone(), world.bucket.clone(), world.counter.clone(), Path::from("homes/test"), root_of("fleet/"), MasterKey::new([2; 32]));
    let refused = other.head(&p("fleet/k")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::History(_))), "{refused}");
}

#[tokio::test]
async fn snapshots_bound_a_start_and_drop_the_old_journal() {
    let world = World::new();
    let store = world.store();
    let commits = SNAPSHOT_EVERY * 2 + 5;
    for i in 0..commits {
        store.put(&p(&format!("fleet/k{}", i % 7)), Bytes::from(format!("v{i}")).into()).await.unwrap();
    }
    let snapshots: Vec<ObjectMeta> = world.bucket.list(Some(&root_of("fleet/").child("snapshot"))).try_collect().await.unwrap();
    assert_eq!(snapshots.len(), 2);
    let journal: Vec<ObjectMeta> = world.bucket.list(Some(&root_of("fleet/").child("journal"))).try_collect().await.unwrap();
    assert!(journal.len() as u64 <= SNAPSHOT_EVERY + 5, "{} journal records left", journal.len());
    let fresh = world.store();
    for k in 0..7 {
        let last = (0..commits).rfind(|i| i % 7 == k).unwrap();
        assert_eq!(read(&fresh, &format!("fleet/k{k}")).await.unwrap(), format!("v{last}"));
    }
}

#[tokio::test]
async fn concurrent_writes_share_commits() {
    let world = World::new();
    let store = world.store();
    store.head(&p("fleet/none")).await.unwrap_err();
    let writes = (0..64).map(|i| {
        let store = store.clone();
        async move { store.put(&p(&format!("fleet/w{i}")), Bytes::from(format!("{i}")).into()).await }
    });
    for result in futures_util::future::join_all(writes).await {
        result.unwrap();
    }
    let seq = counter_seq(&world).await;
    assert!(seq <= 64, "{seq} commits");
    let fresh = world.store();
    for i in 0..64 {
        assert_eq!(read(&fresh, &format!("fleet/w{i}")).await.unwrap(), format!("{i}"));
    }
}

#[tokio::test]
async fn its_own_names_are_not_celld_s() {
    let world = World::new();
    let store = world.store();
    let refused = store.put(&p("fleet/sealed-bucket/journal/0000000000000001"), PutPayload::from_static(b"x")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Refused(_))), "{refused}");
}

#[test]
fn a_configuration_is_checked_whole() {
    let good = br#"{"key":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE","counter":{"bucket":"s3://c","name":"homes/h","region":"r","access_key_id":"a","secret_access_key":"s"}}"#;
    let config = Config::parse(good).unwrap();
    assert_eq!(config.counter.name, "homes/h");
    assert!(!format!("{:?}", config.counter).contains("\"s\""), "a secret in Debug");
    let short = br#"{"key":"AQE","counter":{"bucket":"s3://c","name":"h","region":"r","access_key_id":"a","secret_access_key":"s"}}"#;
    assert!(Config::parse(short).is_err());
    let not_s3 = br#"{"key":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE","counter":{"bucket":"gs://c","name":"h","region":"r","access_key_id":"a","secret_access_key":"s"}}"#;
    assert!(Config::parse(not_s3).is_err());
    let extra = br#"{"key":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE","more":1,"counter":{"bucket":"s3://c","name":"h","region":"r","access_key_id":"a","secret_access_key":"s"}}"#;
    assert!(Config::parse(extra).is_err());
}

/// The bucket, its journal records' writes held while `hold` says so: a
/// commit's leader then waits there, past its counter's write.
#[derive(Debug)]
struct Gated {
    inner: Arc<InMemory>,
    hold: tokio::sync::watch::Receiver<bool>,
}

impl fmt::Display for Gated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Gated({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Gated {
    async fn put_opts(&self, location: &Path, payload: PutPayload, options: PutOptions) -> object_store::Result<PutResult> {
        if location.as_ref().contains("/journal/") {
            let mut hold = self.hold.clone();
            while *hold.borrow_and_update() {
                if hold.changed().await.is_err() {
                    break;
                }
            }
        }
        self.inner.put_opts(location, payload, options).await
    }
    async fn put_multipart_opts(&self, location: &Path, options: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

// Goal: a commit whose caller goes away while its journal record is on its
// way (the counter written, the record's write not answered) leaves no hole
// in the journal: the next start reads every commit. A process that went on
// past such a hole made a bucket every later start refused (a test home,
// 2026-11-22: "the journal's commit 30711 is gone"). Method: the bucket
// holds journal writes; a put's caller gives up while its record's write is
// held; the hold lifts, another put commits; a fresh store reads all three.
#[tokio::test]
async fn a_commit_whose_caller_goes_away_leaves_no_hole_in_the_journal() {
    let world = World::new();
    let (hold, held) = tokio::sync::watch::channel(false);
    let bucket: Arc<dyn ObjectStore> = Arc::new(Gated { inner: world.bucket.clone(), hold: held });
    let store = SealedStore::new(bucket.clone(), bucket, world.counter.clone(), Path::from("homes/test"), root_of("fleet/"), MasterKey::new(KEY));
    store.put(&p("fleet/one"), PutPayload::from_static(b"one")).await.unwrap();
    hold.send_replace(true);
    let gave_up = crate::asyncrt::timeout(std::time::Duration::from_millis(300), store.put(&p("fleet/two"), PutPayload::from_static(b"two"))).await;
    assert!(gave_up.is_err(), "its caller gave up first");
    assert_eq!(counter_seq(&world).await, 2, "its commit reached the counter");
    hold.send_replace(false);
    store.put(&p("fleet/three"), PutPayload::from_static(b"three")).await.unwrap();
    let fresh = world.store();
    for (name, body) in [("fleet/one", "one"), ("fleet/two", "two"), ("fleet/three", "three")] {
        assert_eq!(read(&fresh, name).await.unwrap(), body, "{name}");
    }
}

/// An object of `plain` sealed under `key` as `name` would be, put straight
/// into the bucket: a write whose PUT landed and whose commit did not.
async fn plant(world: &World, name: &str, plain: &[u8], key: [u8; 32]) {
    let mut salt = [0u8; SALT_BYTES];
    getrandom::fill(&mut salt).unwrap();
    let sealed = seal::seal_object(&MasterKey::new(key).object(name, &salt), &salt, plain);
    world.bucket.put(&p(name), sealed.into()).await.unwrap();
}

// Goal: the home's own write or delete cut short between the bucket and the
// index (a stop past its bound, a kill: test2's nodes/home.json, 2026-11-22)
// never leaves it unable to start. At its next read, the version the bucket
// holds, if it opens under the home's key, becomes the index's, committed, so
// a later start reads it with nothing left to adopt; a delete likewise. A
// write over such a version adopts it, then writes. A version that does not
// open under the key, or is no sealed object, is still refused.
#[tokio::test]
async fn a_write_or_delete_cut_short_is_adopted_not_refused() {
    let world = World::new();
    let store = world.store();
    let home = "fleet/nodes/home.json";
    store.put(&p(home), PutPayload::from_static(b"v1")).await.unwrap();
    store.put(&p("fleet/gone"), PutPayload::from_static(b"soon gone")).await.unwrap();
    plant(&world, home, b"v2", KEY).await;
    world.bucket.delete(&p("fleet/gone")).await.unwrap();
    let seq = counter_seq(&world).await;

    let fresh = world.store();
    assert_eq!(read(&fresh, home).await.unwrap(), "v2");
    assert!(matches!(read(&fresh, "fleet/gone").await, Err(Error::NotFound { .. })));
    assert_eq!(counter_seq(&world).await, seq + 2, "each adoption committed");
    let again = world.store();
    assert_eq!(read(&again, home).await.unwrap(), "v2");
    let listed: Vec<String> = again.list(Some(&p("fleet"))).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
    assert_eq!(listed, [home]);
    assert_eq!(counter_seq(&world).await, seq + 2, "nothing left to adopt");

    plant(&world, home, b"v3, its commit cut short", KEY).await;
    let writer = world.store();
    writer.put(&p(home), PutPayload::from_static(b"v4")).await.unwrap();
    assert_eq!(read(&world.store(), home).await.unwrap(), "v4");

    plant(&world, home, b"forged", [2; 32]).await;
    let refused = read(&world.store(), home).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Tampered { .. })), "{refused}");
    world.bucket.put(&p(home), PutPayload::from_static(b"no sealed object at all")).await.unwrap();
    let refused = read(&world.store(), home).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Tampered { .. })), "{refused}");
}

// Goal: a name the bucket holds escaped (`{` is `%7B` in its key) is adopted
// under that key, never another: its write cut short becomes the index's
// version, not a delete of an object the bucket still holds.
#[tokio::test]
async fn an_escaped_name_cut_short_is_adopted_as_itself() {
    let world = World::new();
    let store = world.store();
    let location = p("fleet/a{b}");
    let name = location.to_string();
    assert_ne!(name, "fleet/a{b}", "the key is escaped");
    store.put(&location, PutPayload::from_static(b"v1")).await.unwrap();
    let mut salt = [0u8; SALT_BYTES];
    getrandom::fill(&mut salt).unwrap();
    let sealed = seal::seal_object(&MasterKey::new(KEY).object(&name, &salt), &salt, b"v2");
    world.bucket.put(&location, sealed.into()).await.unwrap();
    let got = world.store().get(&location).await.unwrap().bytes().await.unwrap();
    assert_eq!(got, "v2");
}

#[tokio::test]
async fn a_stale_process_removes_nothing_another_wrote() {
    let world = World::new();
    let stale = world.store();
    stale.put(&p("known"), "stale's".into()).await.unwrap();
    // The live process starts after the stale one's last commit, and writes
    // past it: an object the stale one never saw, and one it did.
    let live = world.store();
    live.put(&p("known"), "live's".into()).await.unwrap();
    live.put(&p("new"), "live's new".into()).await.unwrap();
    // A name the stale index does not hold is none of its: nothing goes.
    stale.delete(&p("new")).await.unwrap();
    assert_eq!(read(&live, "new").await.unwrap(), "live's new");
    // One it holds goes through the counter first, which refuses it.
    let refused = stale.delete(&p("known")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Fenced(_))), "{refused}");
    assert_eq!(read(&live, "known").await.unwrap(), "live's");
    // A process's own delete still deletes, in the index and the bucket.
    live.delete(&p("known")).await.unwrap();
    assert!(matches!(read(&live, "known").await, Err(Error::NotFound { .. })));
    assert!(matches!(world.bucket.head(&p("known")).await, Err(Error::NotFound { .. })));
    assert!(matches!(read(&world.store(), "known").await, Err(Error::NotFound { .. })));
}

/// A bucket that fences as GCS does: each version has a generation, an
/// update names the generation it expects and never an ETag, and an ETag
/// of its own rides beside it (object_store's GCS client sends
/// `x-goog-if-generation-match`). Over memory, whose ETag is the generation.
#[derive(Debug)]
struct Generations(InMemory);

impl fmt::Display for Generations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Generations")
    }
}

fn etag_of(generation: &Option<String>) -> Option<String> {
    generation.as_ref().map(|g| format!("\"md5-{g}\""))
}

fn as_gcs(meta: ObjectMeta) -> ObjectMeta {
    ObjectMeta { e_tag: etag_of(&meta.e_tag), version: meta.e_tag, ..meta }
}

#[async_trait]
impl ObjectStore for Generations {
    async fn put_opts(&self, location: &Path, payload: PutPayload, mut options: PutOptions) -> object_store::Result<PutResult> {
        if let PutMode::Update(version) = &options.mode {
            let generation = version.version.clone().ok_or_else(|| Error::Generic { store: "generations", source: "an update names its generation".into() })?;
            options.mode = PutMode::Update(UpdateVersion { e_tag: Some(generation), version: None });
        }
        let result = self.0.put_opts(location, payload, options).await?;
        Ok(PutResult { e_tag: etag_of(&result.e_tag), version: result.e_tag })
    }

    async fn put_multipart_opts(&self, location: &Path, options: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> object_store::Result<GetResult> {
        let by_etag = options.if_match.take().map(|e| e.trim_matches('"').trim_start_matches("md5-").to_string());
        let by_generation = options.version.take();
        if let (Some(a), Some(b)) = (&by_etag, &by_generation) {
            if a != b {
                return Err(Error::Precondition { path: location.to_string(), source: "another generation".into() });
            }
        }
        options.if_match = by_generation.or(by_etag);
        let mut result = self.0.get_opts(location, options).await?;
        result.meta = as_gcs(result.meta);
        Ok(result)
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.0.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix).map_ok(as_gcs).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let listed = self.0.list_with_delimiter(prefix).await?;
        Ok(ListResult { objects: listed.objects.into_iter().map(as_gcs).collect(), ..listed })
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.0.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.0.copy_if_not_exists(from, to).await
    }
}

#[tokio::test]
async fn updates_hold_by_a_generation_as_by_an_etag() {
    use crate::bucket::StorageBackend;
    crate::container::tests::rt();
    let (bucket, counter) = (Arc::new(Generations(InMemory::new())), Arc::new(InMemory::new()));
    let store = || SealedStore::new(bucket.clone(), bucket.clone(), counter.clone(), Path::from("homes/test"), root_of("fleet/"), MasterKey::new(KEY));
    let first = store();
    let one = first.put(&p("cas"), "one".into()).await.unwrap();
    let token = StorageBackend::Gcs.token(one.e_tag, one.version).unwrap();
    // celld's conditional update on GCS names the generation alone.
    let update = |token: &str| PutOptions::from(PutMode::Update(StorageBackend::Gcs.update(token)));
    let two = first.put_opts(&p("cas"), "two".into(), update(&token)).await.unwrap();
    assert_eq!(read(&first, "cas").await.unwrap(), "two");
    let held = StorageBackend::Gcs.token(two.e_tag, two.version).unwrap();
    // The old generation names nothing now, and neither does no token.
    assert!(matches!(first.put_opts(&p("cas"), "three".into(), update(&token)).await, Err(Error::Precondition { .. })));
    let neither = PutOptions::from(PutMode::Update(UpdateVersion { e_tag: None, version: None }));
    assert!(matches!(first.put_opts(&p("cas"), "three".into(), neither).await, Err(Error::Precondition { .. })));
    // A read answers the token the write did, and a restart fences by it.
    let meta = first.head(&p("cas")).await.unwrap();
    assert_eq!(StorageBackend::Gcs.token(meta.e_tag, meta.version).unwrap(), held);
    let restarted = store();
    restarted.put_opts(&p("cas"), "four".into(), update(&held)).await.unwrap();
    assert_eq!(read(&restarted, "cas").await.unwrap(), "four");
}

/// A fake HTTP server on loopback: each request's head, then `answer`.
fn listener(answer: &'static str) -> (u16, Arc<Mutex<Vec<String>>>) {
    use std::io::{Read as _, Write as _};
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = socket.local_addr().unwrap().port();
    let heads = Arc::new(Mutex::new(Vec::new()));
    let seen = heads.clone();
    std::thread::spawn(move || {
        for stream in socket.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 64 * 1024 && stream.read(&mut byte).is_ok_and(|n| n == 1) {
                head.push(byte[0]);
            }
            seen.lock().unwrap().push(String::from_utf8_lossy(&head).into_owned());
            let _ = stream.write_all(answer.as_bytes());
        }
    });
    (port, heads)
}

/// The counter's client is made from its configuration alone. A fleet's
/// `AWS_ENDPOINT_URL` would send it to the fleet's provider, and the
/// fleet's `AWS_SESSION_TOKEN` would sign it as the fleet's session: the
/// counter exists so that no holder of the fleet bucket's credentials can
/// roll both back. Run in a child process, so the fleet's variables reach
/// no other test.
#[test]
fn the_counter_takes_nothing_from_the_environment() {
    const CHILD: &str = "CELLD_TEST_COUNTER_CHILD";
    if let Ok(endpoint) = std::env::var(CHILD) {
        let counter = CounterConfig {
            bucket: "s3://counter-bucket".into(),
            name: "homes/test".into(),
            region: "counter-region".into(),
            endpoint: Some(endpoint).filter(|e| !e.is_empty()),
            access_key_id: "COUNTERKEY".into(),
            secret_access_key: "counter-secret".into(),
        };
        let bucket = open_counter(&counter).unwrap();
        let path = bucket.path_of(&counter.name);
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // Its answer is not the test: whom it asked, and how, is.
        let _ = runtime.block_on(bucket.cas_store().get(&path));
        return;
    }
    const NOT_FOUND: &str = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (fleet, fleet_heads) = listener(NOT_FOUND);
    let (counter, counter_heads) = listener(NOT_FOUND);
    let (proxy, proxy_heads) = listener("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let child = |endpoint: String| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "sealed_bucket::tests::the_counter_takes_nothing_from_the_environment", "--nocapture", "--test-threads=1"])
            .env_clear()
            .env(CHILD, endpoint)
            .env("AWS_ENDPOINT_URL", format!("http://127.0.0.1:{fleet}"))
            .env("AWS_ACCESS_KEY_ID", "FLEETKEY")
            .env("AWS_SECRET_ACCESS_KEY", "fleet-secret")
            .env("AWS_SESSION_TOKEN", "fleet-session")
            .env("AWS_DEFAULT_REGION", "fleet-region")
            // AWS itself is https: this proxy sees where an omitted
            // endpoint goes, and answers no tunnel.
            .env("HTTPS_PROXY", format!("http://127.0.0.1:{proxy}"))
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&output.stdout).into_owned();
        // libtest's own count: the child ran this test, and only it.
        assert!(output.status.success() && out.contains("test result: ok. 1 passed"), "the child: {out}{}", String::from_utf8_lossy(&output.stderr));
    };

    // Its own endpoint, signed with its own key and nothing else.
    child(format!("http://127.0.0.1:{counter}"));
    let heads = counter_heads.lock().unwrap().clone();
    assert!(!heads.is_empty(), "the counter's endpoint was asked nothing");
    for head in &heads {
        let lower = head.to_ascii_lowercase();
        assert!(lower.contains("credential=counterkey/"), "signed with another key: {head}");
        assert!(!lower.contains("x-amz-security-token"), "signed with the fleet's session: {head}");
    }

    // No endpoint is AWS's, for its own region: never the fleet's.
    child(String::new());
    let tunnels = proxy_heads.lock().unwrap().clone();
    assert!(tunnels.first().is_some_and(|h| h.starts_with("CONNECT counter-bucket.s3.counter-region.amazonaws.com:443 ")), "{tunnels:?}");
    assert!(fleet_heads.lock().unwrap().is_empty(), "the fleet's endpoint was asked: {:?}", fleet_heads.lock().unwrap());
}

/// Memory that fails on cue: its next `deletes` DELETEs, and its next
/// `journals` PUTs of a journal record.
#[derive(Debug, Default)]
struct Flaky {
    inner: InMemory,
    deletes: AtomicU64,
    journals: AtomicU64,
}

impl fmt::Display for Flaky {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Flaky")
    }
}

fn spend(left: &AtomicU64) -> bool {
    left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok()
}

fn flaked(location: &Path) -> Error {
    Error::Generic { store: "flaky", source: format!("{location}: the bucket did not answer").into() }
}

#[async_trait]
impl ObjectStore for Flaky {
    async fn put_opts(&self, location: &Path, payload: PutPayload, options: PutOptions) -> object_store::Result<PutResult> {
        if location.as_ref().contains("/journal/") && spend(&self.journals) {
            return Err(flaked(location));
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(&self, location: &Path, options: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        if spend(&self.deletes) {
            return Err(flaked(location));
        }
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn flaky_world() -> (Arc<Flaky>, impl Fn() -> SealedStore) {
    crate::container::tests::rt();
    let (bucket, counter) = (Arc::new(Flaky::default()), Arc::new(InMemory::new()));
    let made = bucket.clone();
    (bucket, move || SealedStore::new(made.clone(), made.clone(), counter.clone(), Path::from("homes/test"), root_of("fleet/"), MasterKey::new(KEY)))
}

#[tokio::test]
async fn a_delete_whose_bucket_delete_fails_leaves_nothing_to_come_back() {
    let (bucket, store) = flaky_world();
    let store = store();
    store.put(&p("x"), "old".into()).await.unwrap();
    bucket.deletes.store(1, Ordering::SeqCst);
    if store.delete(&p("x")).await.is_err() {
        // Not deleted: still there, whole, and a retry deletes it.
        assert_eq!(read(&store, "x").await.unwrap(), "old");
        store.delete(&p("x")).await.unwrap();
    }
    // Deleted: gone, and a create of the name makes it new.
    assert!(matches!(read(&store, "x").await, Err(Error::NotFound { .. })));
    store.put_opts(&p("x"), "new".into(), PutMode::Create.into()).await.unwrap();
    assert_eq!(read(&store, "x").await.unwrap(), "new");
}

#[tokio::test]
async fn a_retried_delete_is_ok_only_once_committed() {
    let (bucket, store) = flaky_world();
    let first = store();
    first.put(&p("x"), "kept?".into()).await.unwrap();
    // The next commit's journal record fails after it (deferred), and again
    // as the delete's commit writes it first: that commit fails.
    bucket.journals.store(2, Ordering::SeqCst);
    first.put(&p("y"), "beside it".into()).await.unwrap();
    assert!(first.delete(&p("x")).await.is_err());
    // The retry answers Ok only once the delete is the counter's: a fresh
    // process's index (its listing, which adopts nothing) holds no x.
    first.delete(&p("x")).await.unwrap();
    let restarted = store();
    let listed: Vec<String> = restarted.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
    assert_eq!(listed, vec!["y".to_string()]);
    assert!(matches!(read(&restarted, "x").await, Err(Error::NotFound { .. })));
    assert_eq!(read(&restarted, "y").await.unwrap(), "beside it");
}

#[tokio::test]
async fn a_stale_process_deletes_nothing_even_of_a_version_it_knows() {
    let world = World::new();
    world.store().put(&p("x"), "both know it".into()).await.unwrap();
    // Two processes at one commit; the live one moves the counter on.
    let (stale, live) = (world.store(), world.store());
    assert_eq!(read(&stale, "x").await.unwrap(), "both know it");
    live.put(&p("y"), "the live one's".into()).await.unwrap();
    // x is as the stale index names it, but the stale one is fenced first.
    let refused = stale.delete(&p("x")).await.unwrap_err();
    assert!(matches!(sealed(&refused), Some(SealError::Fenced(_))), "{refused}");
    assert_eq!(read(&live, "x").await.unwrap(), "both know it");
    assert_eq!(read(&world.store(), "x").await.unwrap(), "both know it");
}
