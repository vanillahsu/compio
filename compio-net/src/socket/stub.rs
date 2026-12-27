use compio_driver::AsSocketState;

use super::SocketWithState;

#[derive(Debug, Default)]
pub(super) struct SocketState;

impl SocketState {
    pub(super) fn new(_is_stream: bool) -> Self {
        SocketState
    }

    pub(super) fn accepted(&self) -> Self {
        SocketState
    }
}

impl AsSocketState for SocketWithState {}
