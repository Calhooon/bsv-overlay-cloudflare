//! The door's two walks of one body, held equal.

use bsv_overlay_engine::engine::{Engine, EngineError, WalkStats};

/// `Engine::verify_scripts_only_with_estimate` of `body` answers what
/// `verdict`, `Engine::verify_scripts_only`'s, does: the same statistics beside
/// `Engine::door_estimate`'s item figure, or the same error.
pub async fn the_same_walk(
    engine: &Engine,
    body: &[u8],
    subject: &str,
    verdict: &Result<WalkStats, EngineError>,
) {
    let read = engine
        .verify_scripts_only_with_estimate(body, subject)
        .await;
    match (verdict, read) {
        (Ok(stats), Ok(read)) => {
            assert_eq!(read.stats, *stats, "{subject}");
            let estimate = engine.door_estimate(body, subject).expect("walked");
            assert_eq!(read.item_work, estimate.item_work, "{subject}");
        }
        (Err(e), Err(read)) => assert_eq!(format!("{read:?}"), format!("{e:?}"), "{subject}"),
        (verdict, read) => panic!("{subject}: {verdict:?}, and {read:?}"),
    }
}
