#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::VerifiedAppAction;

fn main() {
    let _ = VerifiedAppAction {
        provider: loop {},
        binding: loop {},
        state: loop {},
    };
}
