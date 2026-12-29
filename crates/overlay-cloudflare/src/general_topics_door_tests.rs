//! The general topics' own tokens at the gated door: for each of `tm_ship`,
//! `tm_slap`, `tm_uhrp`, `tm_agent` and `tm_dm_delegation`, the transactions
//! an honest author makes with the token (create it; spend it before the
//! creation has a block; renew it again where the topic has a renewal) are
//! walked to their end by the door's script walk under the Worker's budget
//! (`WORKER_WALK_BUDGET`), and each is charged under a QUARTER of every limb.
//! Every token is one the topic's own manager admits. The twin, for the
//! general topics, of the engine's
//! `door_low_shapes_sit_under_a_quarter_of_the_work_budget`.
//!
//! SHIP and SLAP tokens are written by the crate's `WalletAdvertiser`. The
//! other three have no production writer in this workspace: their tokens are
//! built as their managers' own tests build them, with the SDK's `PushDrop`
//! template and the wallet's signature.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bsv_rs::primitives::ec::PrivateKey;
use bsv_rs::primitives::to_var_int;
use bsv_rs::script::template::SignOutputs;
use bsv_rs::script::templates::{PushDrop, P2PKH};
use bsv_rs::script::{LockingScript, Script, ScriptTemplate, UnlockingScript};
use bsv_rs::transaction::{
    MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::{
    Counterparty, CreateSignatureArgs, KeyDeriver, ProtoWallet, Protocol, SecurityLevel,
};
use overlay_discovery::advertiser::WalletAdvertiser;
use overlay_engine::types::{SubmitMode, TopicAdmittanceContext};

/// Every limb's charge stays under the limb divided by this.
const MARGIN: u64 = 4;
const TOKEN_SATS: u64 = 1;
const FUNDING_SATS: u64 = 10_000;
const FEE_SATS: u64 = 50;

/// The author's root key: a fixed test key.
fn author() -> PrivateKey {
    PrivateKey::from_hex(&"11".repeat(32)).unwrap()
}

fn wallet_protocol(name: &str) -> Protocol {
    Protocol::new(SecurityLevel::Counterparty, name)
}

/// The key a signed token is locked to: the author's child for the topic's
/// protocol, key id `1`, counterparty `anyone`.
fn token_key(protocol: &str) -> PrivateKey {
    KeyDeriver::new(Some(author()))
        .derive_private_key(&wallet_protocol(protocol), "1", &Counterparty::Anyone)
        .unwrap()
}

/// `fields` and the author's signature over them, locked to [`token_key`].
fn signed_token(protocol: &str, mut fields: Vec<Vec<u8>>) -> LockingScript {
    let signature = ProtoWallet::new(Some(author()))
        .create_signature(CreateSignatureArgs {
            data: Some(fields.concat()),
            hash_to_directly_sign: None,
            protocol_id: wallet_protocol(protocol),
            key_id: "1".to_string(),
            counterparty: Some(Counterparty::Anyone),
        })
        .unwrap()
        .signature;
    fields.push(signature);
    PushDrop::new(token_key(protocol).public_key(), fields).lock()
}

fn p2pkh_lock() -> LockingScript {
    P2PKH::new().lock(&author().public_key().hash160()).unwrap()
}

/// An ordinary P2PKH coin whose transaction is proven by a one-leaf path.
fn proven_coin() -> Transaction {
    let mut tx = Transaction::new();
    tx.inputs.push(TransactionInput {
        source_txid: Some("aa".repeat(32)),
        source_output_index: 0,
        unlocking_script: Some(UnlockingScript::from_script(Script::new())),
        ..Default::default()
    });
    tx.outputs
        .push(TransactionOutput::new(FUNDING_SATS, p2pkh_lock()));
    let leaf = MerklePathLeaf::new_txid(0, tx.id());
    tx.merkle_path = Some(MerklePath::new(800_000, vec![vec![leaf]]).unwrap());
    tx
}

/// The author's next transaction: it spends `prev`'s first outputs, one token
/// for each of `keys`, with the token's own unlock (a signature by that key),
/// and `prev`'s last output, its P2PKH coin or change; it creates `locks`, one
/// token each, then the change.
async fn act(prev: &Transaction, keys: &[PrivateKey], locks: &[LockingScript]) -> Transaction {
    let mut tx = Transaction::new();
    for (vout, key) in keys.iter().enumerate() {
        let unlock = PushDrop::unlock(key, SignOutputs::All, false);
        tx.add_input_from_tx(prev.clone(), vout as u32, unlock)
            .unwrap();
    }
    let change = prev.outputs.len() - 1;
    let unlock = P2PKH::unlock(&author(), SignOutputs::All, false);
    tx.add_input_from_tx(prev.clone(), change as u32, unlock)
        .unwrap();
    for lock in locks {
        tx.outputs
            .push(TransactionOutput::new(TOKEN_SATS, lock.clone()));
    }
    let left = prev.outputs[change].satoshis.unwrap() - FEE_SATS - TOKEN_SATS * locks.len() as u64;
    tx.outputs.push(TransactionOutput::new(left, p2pkh_lock()));
    tx.sign().await.unwrap();
    tx
}

/// What an act is held to: the outputs its topic's manager admits, and the
/// unproven transactions and the inputs of its BEEF, all of them run.
struct Holds {
    admits: Vec<u32>,
    unproven_txs: usize,
    inputs: usize,
}

/// `tx` under `topic`: its manager admits exactly `holds.admits`; the door
/// walks its BEEF to the end under the Worker's budget; every limb's charge
/// is under a quarter of the limb.
async fn hold(topic: &str, what: &str, tx: &Transaction, holds: Holds) {
    let admitted = crate::topic_manager_named(topic)
        .unwrap()
        .identify_admissible_outputs(
            tx,
            &[],
            None,
            SubmitMode::HistoricalTxNoSpv,
            &TopicAdmittanceContext::DRY_RUN,
        )
        .await
        .unwrap()
        .outputs_to_admit;
    assert_eq!(admitted, holds.admits, "{topic}, {what}: the admission");

    let budget = crate::WORKER_WALK_BUDGET;
    let engine = overlay_engine::builder::EngineBuilder::new(Box::new(
        overlay_engine::storage::memory::MemoryStorage::new(),
    ))
    .with_walk_budget(budget)
    .build();
    let beef = tx.to_beef(false).unwrap();
    let stats = engine
        .verify_scripts_only(&beef, &tx.id())
        .await
        .unwrap_or_else(|e| panic!("{topic}, {what}: not walked to its end: {e}"));
    assert!(stats.subject_judged, "{topic}, {what}: {stats:?}");
    assert_eq!(
        (stats.unproven_txs, stats.inputs_executed),
        (holds.unproven_txs, holds.inputs),
        "{topic}, {what}: every unproven transaction and input is run"
    );
    let item_work = engine
        .door_estimate(&beef, &tx.id())
        .expect("walked, so inside every static limb")
        .item_work;
    let read = engine
        .verify_scripts_only_with_estimate(&beef, &tx.id())
        .await
        .expect("the same walk");
    assert_eq!((read.stats, read.item_work), (stats, item_work), "{topic}");
    let proof = budget.proof_limb(&beef).expect("inside the proof limb");
    assert!(proof.read, "{topic}, {what}: the frame is read to its end");

    let limbs = [
        ("work", stats.work_bytes, budget.max_work_bytes),
        ("memory", stats.memory_bytes, budget.max_memory_bytes),
        ("item", item_work, budget.max_item_work),
        ("proof", proof.nodes, budget.max_proof_nodes),
    ];
    let shares: Vec<String> = limbs
        .iter()
        .map(|(limb, charged, max)| {
            let share = *charged as f64 * 100.0 / *max as f64;
            format!("{limb} {charged} = {share:.1} %")
        })
        .collect();
    println!(
        "door, {topic}: {what}: body {} bytes, {} unproven, {} inputs: {}",
        beef.len(),
        stats.unproven_txs,
        stats.inputs_executed,
        shares.join(", ")
    );
    for (limb, charged, max) in limbs {
        assert!(
            charged < max / MARGIN,
            "{topic}, {what}: {limb} is charged {charged} of {max}, not under 1/{MARGIN} of it"
        );
    }
}

/// Create one token and spend it with no token after it: the two acts of a
/// topic whose token is not re-issued.
async fn create_then_end(topic: &str, end: &str, lock: LockingScript, key: PrivateKey) {
    let first = act(&proven_coin(), &[], &[lock]).await;
    let holds = Holds {
        admits: vec![0],
        unproven_txs: 1,
        inputs: 1,
    };
    hold(topic, "first act, the token is created", &first, holds).await;
    let second = act(&first, &[key], &[]).await;
    let holds = Holds {
        admits: vec![],
        unproven_txs: 2,
        inputs: 3,
    };
    hold(topic, end, &second, holds).await;
}

/// Create a token, then re-issue it twice, each time spending the one before:
/// three unproven links.
async fn create_then_reissue(topic: &str, locks: [LockingScript; 3], key: PrivateKey) {
    let [first, second, third] = locks;
    let mut tip = act(&proven_coin(), &[], &[first]).await;
    let holds = Holds {
        admits: vec![0],
        unproven_txs: 1,
        inputs: 1,
    };
    hold(topic, "first act, the token is created", &tip, holds).await;
    for (what, lock, unproven_txs, inputs) in [
        ("second act, re-issued over an unproven first", second, 2, 3),
        ("third link, re-issued again", third, 3, 5),
    ] {
        tip = act(&tip, std::slice::from_ref(&key), &[lock]).await;
        let holds = Holds {
            admits: vec![0],
            unproven_txs,
            inputs,
        };
        hold(topic, what, &tip, holds).await;
    }
}

fn advertiser() -> WalletAdvertiser {
    WalletAdvertiser::new(&author(), "https://overlay.example.com").unwrap()
}

/// SHIP: an advertisement, and its revocation before a block. A SHIP token
/// is revoked, never re-issued from itself: no third link.
#[tokio::test]
async fn general_topics_ship_sits_under_a_quarter_of_every_limb() {
    let lock = advertiser()
        .build_ad_script(overlay_engine::types::Protocol::Ship, "tm_ship")
        .unwrap();
    let key = token_key("service host interconnect");
    create_then_end("tm_ship", "second act, the revocation", lock, key).await;
}

/// SLAP: as SHIP.
#[tokio::test]
async fn general_topics_slap_sits_under_a_quarter_of_every_limb() {
    let lock = advertiser()
        .build_ad_script(overlay_engine::types::Protocol::Slap, "ls_slap")
        .unwrap();
    let key = token_key("service lookup availability");
    create_then_end("tm_slap", "second act, the revocation", lock, key).await;
}

/// The advertiser puts every advertisement of a host in ONE transaction: here
/// a SHIP token for each topic manager this Worker's factory builds and a
/// SLAP token for each one's lookup service (`tm_lowfund` has none), then one
/// revocation spending them all before a block.
#[tokio::test]
async fn general_topics_a_hosts_whole_advertisement_sits_under_a_quarter_of_every_limb() {
    use overlay_engine::types::Protocol::{Ship, Slap};
    let topics = crate::WORKSPACE_TOPIC_MANAGERS;
    let services: Vec<String> = topics
        .iter()
        .filter(|topic| **topic != "tm_lowfund")
        .map(|topic| topic.replacen("tm_", "ls_", 1))
        .collect();
    let mut locks = Vec::new();
    let mut keys = Vec::new();
    for topic in topics {
        locks.push(advertiser().build_ad_script(Ship, topic).unwrap());
        keys.push(token_key("service host interconnect"));
    }
    for service in &services {
        locks.push(advertiser().build_ad_script(Slap, service).unwrap());
        keys.push(token_key("service lookup availability"));
    }
    let first = act(&proven_coin(), &[], &locks).await;
    let second = act(&first, &keys, &[]).await;
    let (ship, all) = (topics.len() as u32, locks.len() as u32);
    for (topic, admits) in [("tm_ship", 0..ship), ("tm_slap", ship..all)] {
        let holds = Holds {
            admits: admits.collect(),
            unproven_txs: 1,
            inputs: 1,
        };
        let what = format!("first act, a host's {all} tokens created");
        hold(topic, &what, &first, holds).await;
        let holds = Holds {
            admits: vec![],
            unproven_txs: 2,
            inputs: 1 + locks.len() + 1,
        };
        let what = format!("second act, a host's {all} tokens revoked");
        hold(topic, &what, &second, holds).await;
    }
}

/// UHRP: an advertisement, renewed twice before a block: a renewal spends the
/// old advertisement and creates one with a later expiry.
#[tokio::test]
async fn general_topics_uhrp_sits_under_a_quarter_of_every_limb() {
    const PROTOCOL: &str = "uhrp advertisement";
    let advert = |renewals: u64| {
        signed_token(
            PROTOCOL,
            vec![
                author().public_key().to_compressed().to_vec(),
                bsv_rs::primitives::sha256(b"the hosted file").to_vec(),
                b"https://storage.example.com/cdn/8Zq3vYt1mBxk5RwLhN2dPc".to_vec(),
                to_var_int(4_000_000_000 + renewals * 30 * 86_400),
                to_var_int(25_000_000),
            ],
        )
    };
    let locks = [advert(0), advert(1), advert(2)];
    create_then_reissue("tm_uhrp", locks, token_key(PROTOCOL)).await;
}

/// The agent registry: a registration, re-registered twice before a block: a
/// re-registration spends the old one and names the new capabilities.
#[tokio::test]
async fn general_topics_agent_sits_under_a_quarter_of_every_limb() {
    const PROTOCOL: &str = "agent registry";
    let registration = |capabilities: &str| {
        let identity = author().public_key().to_compressed().to_vec();
        signed_token(
            PROTOCOL,
            vec![
                b"AGENT".to_vec(),
                identity.clone(),
                identity, // self-signed: the certifier is the subject
                b"example-agent".to_vec(),
                capabilities.as_bytes().to_vec(),
            ],
        )
    };
    let locks = [
        registration("image-generation"),
        registration("image-generation,upscaling"),
        registration("image-generation,upscaling,transcription,translation"),
    ];
    create_then_reissue("tm_agent", locks, token_key(PROTOCOL)).await;
}

/// The delegation revocation: the token is locked to the issuer's identity
/// key, and spending it IS the revocation: no third link.
#[tokio::test]
async fn general_topics_dm_delegation_sits_under_a_quarter_of_every_limb() {
    let issuer = author();
    let envelope = serde_json::json!({
        "type": "DelegationRevocation",
        "serial_number": "delegation-aabb-1234-1700000000000",
        "subject": "02".repeat(33),
        "certifier": issuer.public_key().to_hex(),
        "purpose_hash": format!("sha256:{}", "ab".repeat(32)),
        "issued_at": "2026-04-12T17:00:00+00:00",
        "expires_at": "2026-04-12T17:10:00+00:00",
    });
    let fields = vec![
        overlay_discovery::dm_delegation::topic_manager::DM_DELEGATION_MARKER.to_vec(),
        serde_json::to_vec(&envelope).unwrap(),
        b"1700000000".to_vec(),
    ];
    let lock = PushDrop::new(issuer.public_key(), fields).lock();
    let end = "second act, the revocation";
    create_then_end("tm_dm_delegation", end, lock, issuer).await;
}
