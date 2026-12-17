#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::LifecycleAdmissionFacts;

fn main() {
    let _ = LifecycleAdmissionFacts {
        binding: loop {},
        provider: loop {},
        provenance: loop {},
    };
}
