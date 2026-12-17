#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::VerifiedAppAction;

fn action() -> VerifiedAppAction {
    loop {}
}

fn main() {
    let _ = action().clone();
}
