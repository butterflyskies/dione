#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::{VerifiedActionGate, VerifiedAppAction};

fn resolved() -> VerifiedAppAction {
    loop {}
}

fn main() {
    VerifiedActionGate::evaluate(resolved().binding(), |_| true);
}
