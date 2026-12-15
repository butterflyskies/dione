#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::{LifecycleAdmissionFacts, VerifiedActionGate};

fn facts() -> LifecycleAdmissionFacts {
    loop {}
}

fn main() {
    VerifiedActionGate::evaluate(facts(), |_| true);
}
