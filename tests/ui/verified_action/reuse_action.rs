#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::{VerifiedActionGate, VerifiedAppAction};

fn action() -> VerifiedAppAction {
    loop {}
}

fn main() {
    let action = action();
    VerifiedActionGate::evaluate(action, |_| true);
    VerifiedActionGate::evaluate(action, |_| true);
}
