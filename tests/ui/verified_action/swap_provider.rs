#[path = "../../../src/discord/verified_action.rs"]
mod verified_action;

use verified_action::{TransportProvider, VerifiedAppAction};

fn action() -> VerifiedAppAction {
    loop {}
}

fn main() {
    let mut action = action();
    action.provider = TransportProvider::PluralKit;
}
